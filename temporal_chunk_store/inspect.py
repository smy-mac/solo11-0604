"""Independent-process, lock-free read-only inspection of a store directory.

The entry point is :class:`Inspector`, which opens a data directory the same
way the writer's recovery does -- validate ``CURRENT``, the named checkpoint
document, every referenced block checksum/structure and the exact published
WAL interval -- but never takes the writer's exclusive ``LOCK``, never
truncates the WAL and never replaces publication records.  The result is a
self-contained :class:`InspectView` carrying the commit sequence, retention
floor, immutable block directory and replayed pending revisions; pagination
uses :func:`temporal_chunk_store.scan.scan_snapshot`, the same engine as the
service.

An open view records a :mod:`temporal_chunk_store.pins` pin so cooperative
writers retain its blocks across checkpoint/compaction/restart.  The pin is
removed on :meth:`InspectView.close`; if the inspector is killed the kernel
releases the pin lock and the writer reaps the stale record and the
now-unprotected files on its next collection.
"""
import base64
import hashlib
import hmac
import json
import os
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path

from .errors import Rejected, accept
from .format import (
    BLOCK_LIMIT, HIGH, WAL_LIMIT, Corruption, canonical, channel,
    decode_block, integer, read_document, read_frame, reference, require,
)
from .pins import discard_pin, live_pin_count, write_pin
from .scan import scan_snapshot, validate_scan_args
from .store import operations

__all__ = ['InspectionError', 'Snapshot', 'InspectView', 'Inspector',
           'read_committed_snapshot', 'run_stdio_session']


class InspectionError(Corruption):
    """The committed state cannot be verified; inspection refuses to page."""

    def __init__(self, message, code='corruption'):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Snapshot:
    seq: int
    floor: int
    blocks: tuple
    pending: tuple
    generation: int
    state: dict


def _verify_snapshot(path):
    """Read and fully validate the complete committed state at ``CURRENT``.

    Mirrors :meth:`Store._recover`'s validation but performs no mutation:
    the WAL is only read up to the published ``end`` offset, so a torn or
    partial uncommitted tail is ignored.  Any inconsistency raises
    :class:`InspectionError`; callers must treat the directory as evidence
    and must not present a partial read as an empty page.
    """
    current = path / 'CURRENT'
    if not current.is_file():
        raise InspectionError(f'CURRENT publication record is missing in {path}')
    try:
        state = read_document(current, b'TCP1')
        require(type(state) is dict and set(state) == {
            'generation', 'checkpoint', 'base', 'wal', 'end', 'seq', 'floor'})
        require(reference(state['wal'], 'wal') and reference(state['checkpoint'], 'checkpoint'))
        require(integer(state['seq'], 0, HIGH) and integer(state['base'], 0, state['seq'])
                and integer(state['generation'], 0, HIGH) and integer(state['floor'])
                and integer(state['end'], 0, WAL_LIMIT))
        checkpoint_path = path / state['checkpoint']
        generation, base, floor, channels, blocks = read_document(checkpoint_path, b'TCK1')
        require(integer(generation, 0, HIGH) and integer(base, 0, HIGH)
                and generation == state['generation'] and base == state['base']
                and integer(floor))
        require(isinstance(channels, list) and len(channels) <= 64
                and all(map(channel, channels)))
        names = set(channels)
        require(len(names) == len(channels) and isinstance(blocks, list)
                and len(blocks) <= BLOCK_LIMIT)
        seen = set()
        for entry in blocks:
            name, offset, meta = entry
            require(reference(name, 'block') and name not in seen and integer(offset, 0, 0))
            require(isinstance(meta, list) and len(meta) == 7 and channel(meta[0])
                    and meta[0] in names)
            rows = decode_block(path / name, meta)
            require(rows[-1][1] <= base and meta[6] <= base)
            seen.add(name)
        pending = []
        seq = base
        wal_path = path / state['wal']
        if not wal_path.is_file():
            raise InspectionError(f'committed WAL {state["wal"]} is missing')
        with wal_path.open('rb') as stream:
            length = os.fstat(stream.fileno()).st_size
            require(length >= state['end'])
            while stream.tell() < state['end']:
                tx = json.loads(read_frame(stream, b'TCW1', 65536,
                                           state['end'] - stream.tell()))
                seq += 1
                require(isinstance(tx, list) and len(tx) == 3 and integer(tx[0], seq, seq))
                if tx[1] == 'retention':
                    require(integer(tx[2]) and tx[2] > floor)
                    floor = tx[2]
                else:
                    require(tx[1] == 'write')
                    try:
                        changes = operations(tx[2], floor)
                    except Rejected as exc:
                        raise InspectionError(f'invalid committed WAL operation: {exc}') from exc
                    names.update(name for name, _time in changes)
                    pending.extend((name, time, seq, value)
                                   for (name, time), value in changes.items())
                    require(len(names) <= 64 and len(pending) <= 8192)
            require(seq == state['seq'] and floor == state['floor'])
        return Snapshot(state['seq'], floor, tuple(blocks), tuple(pending),
                       state['generation'], state)
    except InspectionError:
        raise
    except (Corruption, ValueError, OSError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise InspectionError(f'cannot verify committed state in {path}: {exc}') from exc


def read_committed_snapshot(directory):
    """Public helper: verify and return the current committed snapshot."""
    return _verify_snapshot(Path(directory))


@dataclass
class InspectView:
    """A pinned, process-local read view.  Safe to page repeatedly."""
    inspector: 'Inspector'
    key: str
    seq: int
    retention: int
    blocks: tuple
    pending: tuple
    pin_path: Path
    pin_fd: int
    closed: bool = False

    def scan(self, channels=None, start=None, end=None, *, limit=256, after=None):
        if self.closed:
            raise Rejected('unavailable', 'inspector view is closed')
        rows, more, reads = scan_snapshot(
            self.inspector.path, seq=self.seq, floor=self.retention,
            blocks=self.blocks, pending=self.pending, channels=channels,
            start=start, end=end, limit=limit, after=after)
        self.inspector.block_reads += reads
        return rows, more

    def close(self):
        if self.closed:
            return
        self.closed = True
        discard_pin(self.pin_path, self.pin_fd)
        self.inspector._views.pop(self.key, None)


class Inspector:
    """Open a store directory for read-only inspection from one process."""

    def __init__(self, directory):
        self.path = Path(directory)
        if not self.path.is_dir():
            raise InspectionError(f'data directory does not exist: {directory}', 'invalid')
        self._views = {}
        self.block_reads = 0
        self._counter = 0

    def open_view(self):
        # Parse and validate the publication before reserving retention.
        snapshot = _verify_snapshot(self.path)
        # Pin the exact block set this snapshot references BEFORE the (tiny)
        # remainder of setup can race a writer collection; verification is
        # already complete above, so the pin only coordinates retention.
        block_names = [entry[0] for entry in snapshot.blocks]
        pin_path, pin_fd = write_pin(self.path, block_names,
                                     seq=snapshot.seq, floor=snapshot.floor)
        self._counter += 1
        key = f'v{self._counter}'
        view = InspectView(self, key, snapshot.seq, snapshot.floor,
                           snapshot.blocks, snapshot.pending, pin_path, pin_fd)
        self._views[key] = view
        return view

    def close_view(self, key):
        view = self._views.get(key)
        if view is not None:
            view.close()
            return True
        return False

    def close(self):
        for view in list(self._views.values()):
            view.close()

    def pin_count(self):
        return live_pin_count(self.path)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


# --- JSON-lines stdio session used by ``python -m temporal_chunk_store inspect`` ---

def _token_encode(secret, condition, last):
    body = canonical(last)
    tag = hmac.digest(secret, condition + body, hashlib.sha256)
    return base64.urlsafe_b64encode(tag + body).decode('ascii')


def _token_decode(secret, condition, token):
    accept(isinstance(token, str) and len(token) <= 256 and token.isascii(),
           'invalid continuation')
    try:
        raw = base64.b64decode(token, altchars=b'-_', validate=True)
    except ValueError:
        raise Rejected('invalid', 'invalid continuation') from None
    tag, body = raw[:32], raw[32:]
    accept(hmac.compare_digest(tag, hmac.digest(secret, condition + body, hashlib.sha256)),
           'continuation does not match scan')
    return tuple(json.loads(body))


class InspectSession:
    """One inspector process: a single auto-opened view plus optional extras."""

    def __init__(self, directory, default_limit=256):
        self.inspector = Inspector(directory)
        self.secret = secrets.token_bytes(32)
        self.default_limit = default_limit
        self.views = {}
        self.primary = self.inspector.open_view()
        self.views[self.primary.key] = self.primary

    def ready_record(self):
        return dict(ok=True, ready=True, view=self.primary.key, seq=self.primary.seq,
                    retention=self.primary.retention, blocks=len(self.primary.blocks),
                    pending=len(self.primary.pending), pid=os.getpid())

    def request(self, obj):
        accept(isinstance(obj, dict), 'request must be an object')
        op = obj.get('op')
        if op == 'status':
            view = self._resolve(obj.get('view'), default=self.primary.key)
            return dict(seq=view.seq, retention=view.retention, blocks=len(view.blocks),
                        pending=len(view.pending), block_reads=self.inspector.block_reads,
                        pins=self.inspector.pin_count())
        if op == 'open':
            view = self.inspector.open_view()
            self.views[view.key] = view
            return dict(view=view.key, seq=view.seq, retention=view.retention,
                        blocks=len(view.blocks))
        if op == 'scan':
            view = self._resolve(obj.get('view'), default=self.primary.key)
            channels, start, end = (obj.get(k) for k in ('channels', 'start', 'end'))
            channels = None if channels is None else sorted(set(channels))
            validate_scan_args(channels, start, end, obj.get('limit', self.default_limit))
            condition = canonical([view.key, channels, start, end])
            after = None
            token = obj.get('next')
            if token is not None:
                after = _token_decode(self.secret, condition, token)
            limit = obj.get('limit', self.default_limit)
            rows, more = view.scan(channels, start, end, limit=limit, after=after)
            return dict(seq=view.seq, retention=view.retention, rows=rows,
                        next=_token_encode(self.secret, condition, rows[-1][:2]) if more else None)
        if op in ('close_view', 'close'):
            key = obj.get('view', self.primary.key)
            view = self.views.get(key)
            accept(view is not None, 'unknown view')
            is_primary = key == self.primary.key
            view.close()
            self.views.pop(key, None)
            # The stdio entry is a one-inspector-process view; closing the
            # primary view ends the session after the response is written.
            if op == 'close' or is_primary:
                return dict(closed=key, exit=True)
            return {}
        raise Rejected('invalid', 'unknown operation')

    def _resolve(self, key, default=None):
        key = key if key is not None else default
        view = self.views.get(key) if key is not None else None
        accept(view is not None, 'unknown view')
        return view

    def close(self):
        self.inspector.close()


def run_stdio_session(directory, *, default_limit=256, in_stream=None, out_stream=None):
    """Serve JSON-lines requests until stdin EOF; return process exit code."""
    in_stream = in_stream or sys.stdin.buffer
    out = out_stream or sys.stdout
    try:
        session = InspectSession(directory, default_limit=default_limit)
    except (InspectionError, Corruption, OSError, ValueError) as exc:
        record = dict(ok=False, error=getattr(exc, 'code', 'corruption'), message=str(exc))
        out.write(json.dumps(record, separators=(',', ':')) + '\n')
        out.flush()
        print(f'inspect: {exc}', file=sys.stderr, flush=True)
        return 1
    out.write(json.dumps(session.ready_record(), separators=(',', ':')) + '\n')
    out.flush()
    try:
        while True:
            line = in_stream.readline(65538)
            if not line:
                break
            if len(line) > 65536:
                raise Rejected('invalid', 'request line exceeds 64 KiB')
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line.decode('utf-8'))
                response = dict(ok=True, **session.request(obj))
                should_exit = response.pop('exit', False)
            except Rejected as exc:
                response = dict(ok=False, error=exc.code, message=str(exc))
                should_exit = False
            except (InspectionError, Corruption, OSError, ValueError, KeyError,
                    TypeError, json.JSONDecodeError) as exc:
                response = dict(ok=False, error=getattr(exc, 'code', 'corruption'),
                                message=str(exc)[:512])
                should_exit = False
            out.write(json.dumps(response, separators=(',', ':')) + '\n')
            out.flush()
            if should_exit:
                break
    finally:
        session.close()
    return 0
