"""Single-owner WAL, immutable time blocks and snapshot scans."""
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import threading
import uuid

from .format import (
    BLOCK_LIMIT, HIGH, LOW, META, ROLLBACK_MAGIC, WAL_LIMIT, Corruption, canonical, channel,
    decode_block, document, encode_block, integer, read_document, read_frame, require,
)

DISK_LIMIT = 256 << 20
RESERVE = 4 << 20
PENDING_LIMIT = 8192
AUTO_CHECKPOINT = 1024
OWNED = re.compile(r'(?:block|wal|checkpoint|rollback)-[0-9a-f]{32}|publish\.tmp|CURRENT')
CURRENT_KEYS = {'generation', 'checkpoint', 'base', 'wal', 'end', 'seq', 'floor'}
# Error codes for the revocable-batch / rollback protocol.
ROLLBACK_PENDING = 'rollback_pending'
NO_ROLLBACK = 'no_rollback'


class Rejected(ValueError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def accept(condition, message, code='invalid'):
    if not condition:
        raise Rejected(code, message)


def filename(prefix):
    return prefix + '-' + uuid.uuid4().hex


def reference(name, prefix):
    return isinstance(name, str) and re.fullmatch(prefix + r'-[0-9a-f]{32}', name) is not None


def valid_rollback_record(record, seq):
    """Validate the checksummed pending-rollback document shape."""
    require(type(record) is dict and set(record) == {'batch', 'points', 'later'})
    require(integer(record['batch'], 1, seq))
    points = record['points']
    require(isinstance(points, list) and 1 <= len(points) <= 128)
    seen = set()
    for entry in points:
        require(isinstance(entry, list) and len(entry) == 3)
        name, time, pre = entry
        require(channel(name) and integer(time) and (pre is None or integer(pre)))
        key = (name, time)
        require(key not in seen)
        seen.add(key)
    later = record['later']
    require(isinstance(later, list) and len(later) <= PENDING_LIMIT)
    seen_later = set()
    for entry in later:
        require(isinstance(entry, list) and len(entry) == 2)
        key = (entry[0], entry[1])
        require(channel(key[0]) and integer(key[1]) and key not in seen_later)
        seen_later.add(key)
    return record


def operations(items, floor):
    accept(isinstance(items, list) and 1 <= len(items) <= 128, 'batch must have 1–128 items')
    latest = {}
    for item in items:
        accept(isinstance(item, dict), 'operation must be an object')
        op = item.get('op')
        name, time, value = item.get('channel'), item.get('time'), item.get('value')
        fields = {'op', 'channel', 'time'}
        if op == 'put':
            fields.add('value')
        accept(op in ('put', 'delete') and set(item) == fields and channel(name)
               and integer(time) and (op == 'delete' or integer(value)), 'invalid sample operation')
        accept(time >= floor, 'sample is below retention boundary')
        latest[name, time] = value
    return latest


@dataclass(frozen=True, eq=False)
class View:
    seq: int
    floor: int
    blocks: tuple
    pending: tuple


class Store:
    def __init__(self, directory, *, hook=None, fatal=None):
        self.path = Path(directory)
        self.path.mkdir(parents=True, exist_ok=True)
        self.owner = (self.path / 'LOCK').open('a+b')
        self.lock = threading.RLock()
        self.condition = threading.Condition(self.lock)
        self.views = set()
        self.readers = defaultdict(int)
        self.job = None
        self.last_job = None
        self.completed = {}
        self.stopping = False
        self.reserve_blocks = 0
        self.reserve_bytes = 0
        self.candidates = set()
        self.compactions = self.checkpoints = self.reclaimed = self.block_reads = 0
        self.hook = hook or (lambda point: None)
        self.fatal = fatal or (lambda: None)
        self.poisoned = False
        # Parsed pending-rollback record (dict) or None; the public
        # Store.rollback() method shares the operation name, so the cache keeps
        # a distinct attribute name.
        self.rollback_info = None
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._recover()
        except BaseException:
            self.owner.close()
            raise
        self.worker = threading.Thread(target=self._worker, name='maintenance')
        self.worker.start()

    def close(self):
        with self.condition:
            self.stopping = True
            self.condition.notify()
        self.worker.join()
        self.owner.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _sync_dir(self):
        fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _new(self, name, data):
        with (self.path / name).open('xb') as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())

    def _publish(self, state):
        self._new('publish.tmp', document(b'TCP1', state))
        os.replace(self.path / 'publish.tmp', self.path / 'CURRENT')
        self._sync_dir()

    def _files(self):
        return {p.name: p.stat().st_size for p in self.path.iterdir() if OWNED.fullmatch(p.name)}

    def _live(self):
        names = {'CURRENT', self.state['wal'], self.state['checkpoint']}
        rollback = self.state.get('rollback')
        if rollback:
            names.add(rollback)
        names.update(block[0] for block in self.blocks)
        for view in self.views | self.readers.keys():
            names.update(block[0] for block in view.blocks)
        return names

    def _collect(self):
        live = self._live() | self.candidates
        for name in self._files().keys() - live:
            (self.path / name).unlink()
            self.reclaimed += 1

    def _recover(self):
        files = self._files()
        if 'CURRENT' not in files:
            require(all(path.name == 'LOCK' for path in self.path.iterdir()))
            wal, checkpoint = filename('wal'), filename('checkpoint')
            self._new(wal, b'')
            self._new(checkpoint, document(b'TCK1', [0, 0, LOW, [], []]))
            self._sync_dir()
            self._publish(dict(generation=0, checkpoint=checkpoint, base=0, wal=wal,
                               end=0, seq=0, floor=LOW, rollback=None))
        state = read_document(self.path / 'CURRENT', b'TCP1')
        require(type(state) is dict and CURRENT_KEYS <= set(state) <= CURRENT_KEYS | {'rollback'})
        require(reference(state['wal'], 'wal') and reference(state['checkpoint'], 'checkpoint'))
        require(integer(state['seq'], 0, HIGH) and integer(state['base'], 0, state['seq'])
                and integer(state['generation'], 0, HIGH) and integer(state['floor'])
                and integer(state['end'], 0, WAL_LIMIT))
        rollback_name = state.get('rollback')
        require(rollback_name is None or reference(rollback_name, 'rollback'))
        generation, base, floor, channels, blocks = read_document(self.path / state['checkpoint'], b'TCK1')
        require(integer(generation, 0, HIGH) and integer(base, 0, HIGH)
                and generation == state['generation'] and base == state['base'] and integer(floor))
        require(isinstance(channels, list) and len(channels) <= 64 and all(map(channel, channels)))
        names = set(channels)
        require(len(names) == len(channels) and isinstance(blocks, list) and len(blocks) <= BLOCK_LIMIT)
        seen = set()
        for entry in blocks:
            name, offset, meta = entry
            require(reference(name, 'block') and name not in seen and integer(offset, 0, 0))
            require(isinstance(meta, list) and len(meta) == 7 and channel(meta[0]) and meta[0] in names)
            rows = decode_block(self.path / name, meta)
            require(rows[-1][1] <= base and meta[6] <= base)
            seen.add(name)
        pending = []
        seq = base
        wal = self.path / state['wal']
        with wal.open('r+b') as stream:
            length = os.fstat(stream.fileno()).st_size
            require(length >= state['end'])
            while stream.tell() < state['end']:
                tx = json.loads(read_frame(stream, b'TCW1', 65536, state['end'] - stream.tell()))
                seq += 1
                require(isinstance(tx, list) and len(tx) == 3 and integer(tx[0], seq, seq))
                if tx[1] == 'retention':
                    require(integer(tx[2]) and tx[2] > floor)
                    floor = tx[2]
                elif tx[1] == 'rollback':
                    body = tx[2]
                    require(type(body) is dict and set(body) == {'batch', 'restore'})
                    require(integer(body['batch'], 1, seq))
                    restore = body['restore']
                    require(isinstance(restore, list) and len(restore) <= 128)
                    for entry in restore:
                        require(isinstance(entry, list) and len(entry) == 3)
                        name, time, value = entry
                        require(channel(name) and integer(time)
                                and (value is None or integer(value)))
                        require(time >= floor)
                        pending.append((name, time, seq, value))
                        names.add(name)
                    require(len(names) <= 64 and len(pending) <= PENDING_LIMIT)
                else:
                    require(tx[1] == 'write')
                    try:
                        changes = operations(tx[2], floor)
                    except Rejected as exc:
                        raise Corruption('invalid committed operation') from exc
                    names.update(name for name, _ in changes)
                    pending.extend((name, time, seq, value) for (name, time), value in changes.items())
                    require(len(names) <= 64 and len(pending) <= PENDING_LIMIT)
            require(seq == state['seq'] and floor == state['floor'])
            if length != state['end']:
                stream.truncate(state['end'])
                os.fsync(stream.fileno())
        rollback_record = None
        if rollback_name is not None:
            rollback_record = valid_rollback_record(
                read_document(self.path / rollback_name, ROLLBACK_MAGIC), state['seq'])
        self.state, self.blocks, self.pending = state, tuple(blocks), tuple(pending)
        self.rollback_info = rollback_record
        self.channels = names
        self._collect()

    @contextmanager
    def _durability(self):
        try:
            yield
        except BaseException:
            self.poisoned = True
            self.fatal()
            raise

    def _budget(self, size, blocks=0):
        files = self._files()
        # Candidate files may already exist. Counting the full reservation again
        # is conservative and keeps concurrent commits independent of build progress.
        accept(sum(files.values()) + self.reserve_bytes + size + RESERVE <= DISK_LIMIT,
               'managed byte budget exhausted', 'capacity')
        count = sum(name.startswith('block-') and name not in self.candidates for name in files)
        accept(count + self.reserve_blocks + blocks <= BLOCK_LIMIT,
               'block budget exhausted; release views or compact', 'capacity')

    def _snapshot_keys(self, keys):
        """Resolve committed values for exact keys at the current sequence.

        A missing revision and a winning tombstone both resolve to ``None``
        (the point does not exist). Block and pending revisions are merged by
        commit sequence so compaction that folded away tombstones still yields
        the correct pre-batch image.
        """
        wanted = set(keys)
        latest = {}
        for name, _offset, meta in self.blocks:
            ch = meta[0]
            for time, rev_seq, rev_value in decode_block(self.path / name, meta):
                key = (ch, time)
                if key in wanted and (key not in latest or latest[key][0] < rev_seq):
                    latest[key] = (rev_seq, rev_value)
        for ch, time, rev_seq, rev_value in self.pending:
            key = (ch, time)
            if key in wanted and (key not in latest or latest[key][0] < rev_seq):
                latest[key] = (rev_seq, rev_value)
        return {key: latest[key][1] if key in latest else None for key in wanted}

    def _load_rollback(self, name):
        return valid_rollback_record(read_document(self.path / name, ROLLBACK_MAGIC),
                                     self.state['seq'])

    def _commit(self, expect, kind, value, *, revocable=False, rollback_batch=None):
        with self.lock:
            state = self.state
            accept(not self.poisoned, 'store requires recovery', 'unavailable')
            accept(integer(expect, 0, HIGH), 'invalid expected sequence')
            accept(expect == state['seq'], 'expected sequence differs', 'conflict')
            accept(expect < HIGH, 'sequence exhausted', 'capacity')
            seq = expect + 1
            floor = state['floor']
            pending = self.pending
            names = self.channels
            # Rollback registry evolution for this transaction.
            rb_pointer = state.get('rollback')   # durable record name, or None
            rb_next = rb_pointer                 # pointer to publish in CURRENT
            rb_bytes = None                      # new TRB1 document to persist
            rb_record = self.rollback_info       # cached parsed record
            restore = None                       # rollback restore rows (for reply)

            if kind == 'write':
                changes = operations(value, floor)
                names = names | {name for name, _ in changes}
                accept(len(names) <= 64, 'channel budget exhausted', 'capacity')
                accept(len(pending) + len(changes) <= PENDING_LIMIT, 'pending budget exhausted', 'capacity')
                pending += tuple((name, time, seq, val) for (name, time), val in changes.items())
                if revocable:
                    # At most one pending revocable batch per data directory.
                    accept(rb_pointer is None,
                           'a revocable batch is already pending for this directory',
                           ROLLBACK_PENDING)
                    pre_image = self._snapshot_keys(changes.keys())
                    points = [[ch, time, pre_image[(ch, time)]]
                              for (ch, time) in sorted(changes)]
                    rb_record = {'batch': seq, 'points': points, 'later': []}
                    rb_bytes = document(ROLLBACK_MAGIC, rb_record)
                    rb_next = filename('rollback')
                elif rb_pointer is not None:
                    # Every later successful write touches its points; record the
                    # keys so rollback never overwrites them, even after the
                    # delete markers are folded out by compaction.
                    rb_record = self._load_rollback(rb_pointer)
                    later = [list(key) for key in rb_record['later']]
                    known = {tuple(key) for key in later}
                    for key in sorted(changes):
                        if key not in known:
                            later.append([key[0], key[1]])
                            known.add(key)
                    rb_record['later'] = later
                    rb_bytes = document(ROLLBACK_MAGIC, rb_record)
                    rb_next = filename('rollback')
            elif kind == 'retention':
                accept(integer(value) and value > floor, 'retention must increase')
                floor = value
            elif kind == 'rollback':
                accept(type(rollback_batch) is int and integer(rollback_batch),
                       'invalid rollback batch sequence')
                accept(rb_pointer is not None,
                       'no pending revocable batch matches this directory', NO_ROLLBACK)
                rb_record = self._load_rollback(rb_pointer)
                accept(rb_record['batch'] == rollback_batch,
                       f'pending revocable batch is sequence {rb_record["batch"]}',
                       NO_ROLLBACK)
                later = {tuple(key) for key in rb_record['later']}
                restore = []
                for ch, time, pre_value in rb_record['points']:
                    # Only points still inside the current retention floor and
                    # untouched by any later successful write are restored.
                    if time < floor or (ch, time) in later:
                        continue
                    restore.append((ch, time, pre_value))
                accept(len(pending) + len(restore) <= PENDING_LIMIT,
                       'pending budget exhausted', 'capacity')
                pending += tuple((ch, time, seq, val) for ch, time, val in restore)
                value = {'batch': rollback_batch,
                         'restore': [[ch, time, val] for ch, time, val in restore]}
                rb_record = None
                rb_next = None
            else:
                raise Rejected('invalid', 'unknown commit kind')

            record = document(b'TCW1', [seq, kind, value])
            end = state['end'] + len(record)
            accept(end <= WAL_LIMIT, 'WAL budget exhausted; checkpoint required', 'capacity')
            self._budget(len(record) + (len(rb_bytes) if rb_bytes is not None else 0))
            superseded_rollback = rb_pointer if rb_next != rb_pointer else None
            with self._durability():
                if rb_bytes is not None:
                    self._new(rb_next, rb_bytes)
                with (self.path / state['wal']).open('ab', buffering=0) as out:
                    half = len(record) // 2
                    if out.write(record[:half]) != half:
                        raise OSError('short WAL write')
                    self.hook('wal_partial')
                    if out.write(record[half:]) != len(record) - half:
                        raise OSError('short WAL write')
                    os.fsync(out.fileno())
                self.hook('wal_synced')
                if kind == 'rollback':
                    self.hook('rollback_before_publish')
                published = dict(state, end=end, seq=seq, floor=floor, rollback=rb_next)
                self._publish(published)
                if kind == 'rollback':
                    self.hook('rollback_published')
                else:
                    self.hook('write_published')
                self.state, self.pending, self.channels = published, pending, names
                self.rollback_info = rb_record
                if superseded_rollback is not None:
                    # The previous registry document is now unreferenced; the
                    # rollback document itself is reclaimed once consumed.
                    self._collect()
            self._auto_checkpoint()
            result = {'seq': seq, 'retention': floor}
            if kind == 'rollback':
                result['rollback'] = rollback_batch
                result['restored'] = len(restore)
            elif revocable:
                result['rollback'] = seq
            return result

    def write(self, expect, items, *, revocable=False):
        return self._commit(expect, 'write', items, revocable=revocable)

    def advance_retention(self, expect, time):
        return self._commit(expect, 'retention', time)

    def rollback(self, expect, batch):
        return self._commit(expect, 'rollback', None, rollback_batch=batch)

    def open_view(self):
        with self.lock:
            accept(len(self.views | self.readers.keys()) < 8, 'view limit reached', 'capacity')
            view = View(self.state['seq'], self.state['floor'], self.blocks, self.pending)
            self.views.add(view)
            return view

    def close_view(self, view):
        with self.lock:
            self.views.discard(view)
            with self._durability():
                self._collect()

    def scan(self, view, channels=None, start=None, end=None, *, limit=256, after=None):
        accept(channels is None or (isinstance(channels, list) and len(channels) <= 64
               and all(map(channel, channels))), 'invalid channel set')
        accept((start is None or integer(start)) and (end is None or integer(end))
               and (start is None or end is None or start <= end), 'invalid time range')
        accept(integer(limit, 1, 256), 'invalid page size')
        with self.lock:
            accept(view in self.views, 'unknown view')
            self.readers[view] += 1
        reads = 0
        try:
            lower = max(view.floor, LOW if start is None else start)
            upper = HIGH + 1 if end is None else end
            if lower >= upper:
                return [], False
            selected = None if channels is None else set(channels)

            def wanted(name, lo, hi):
                return ((selected is None or name in selected) and lo < upper and hi >= lower
                        and (after is None or (name, hi) > after))

            groups = defaultdict(lambda: ([], []))
            for name, _, meta in view.blocks:
                ch, win, _, lo, hi, *_ = meta
                if wanted(ch, lo, hi):
                    groups[ch, win][0].append((name, meta))
            for ch, time, seq, value in view.pending:
                if wanted(ch, time, time):
                    groups[ch, time // 1024][1].append((time, seq, value))
            output = []
            for ch, win in sorted(groups):
                blocks, pending = groups[ch, win]
                latest = {}

                def merge(rows):
                    for time, seq, value in rows:
                        if (lower <= time < upper and seq <= view.seq and
                                (after is None or (ch, time) > after) and
                                (time not in latest or latest[time][0] < seq)):
                            latest[time] = (seq, value)

                for name, meta in blocks:
                    reads += 1
                    merge(decode_block(self.path / name, meta))
                merge(pending)
                for time in sorted(latest):
                    value = latest[time][1]
                    if value is not None:
                        if len(output) == limit:
                            return output, True
                        output.append([ch, time, value])
            return output, False
        finally:
            with self.lock:
                self.block_reads += reads
                self.readers[view] -= 1
                if not self.readers[view]:
                    del self.readers[view]
                if view not in self.views:
                    with self._durability():
                        self._collect()

    def _auto_checkpoint(self):
        if len(self.pending) >= AUTO_CHECKPOINT and self.job is None and not self.stopping:
            self.submit('checkpoint')

    def submit(self, kind, partition=None):
        with self.condition:
            accept(kind in ('checkpoint', 'compact'), 'invalid maintenance operation')
            accept(not self.poisoned, 'store requires recovery', 'unavailable')
            if self.job is not None:
                return {'busy': True, 'task': self.job[0]}
            task = uuid.uuid4().hex
            self.job = (task, kind, partition)
            self.condition.notify()
            return {'task': task}

    def _worker(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.stopping or self.job is not None)
                if self.stopping:
                    return
                task, kind, partition = self.job
            try:
                result = self._maintain(kind, partition)
                status = dict(id=task, state='done', **result)
            except Rejected as exc:
                status = dict(id=task, state='rejected', error=exc.code, message=str(exc))
            except Exception as exc:
                self.poisoned = True
                self.fatal()
                status = dict(id=task, state='failed', message=str(exc))
            with self.condition:
                self.last_job, self.job = status, None
                self.completed[task] = status
                if len(self.completed) > 32:
                    del self.completed[next(iter(self.completed))]
                if status['state'] == 'done':
                    self._auto_checkpoint()

    def _maintain(self, kind, partition):
        with self.lock:
            source, blocks = self.state, self.blocks
            names = sorted(self.channels)
            groups = defaultdict(list)
            removed = []
            if kind == 'checkpoint':
                for ch, time, seq, value in self.pending:
                    groups[ch, time // 1024].append((time, seq, value))
                if not groups and source['base'] == source['seq']:
                    return {'changed': False}
                count = sum((len(rows) + 1023) // 1024 for rows in groups.values())
                reserve = WAL_LIMIT
            else:
                by_key = defaultdict(list)
                for entry in blocks:
                    by_key[tuple(entry[2][:2])].append(entry)
                for key, entries in sorted(by_key.items()):
                    if partition is not None and key != partition:
                        continue
                    intervals = sorted((entry[2][3], entry[2][4]) for entry in entries)
                    overlaps = any(left[1] >= right[0] for left, right in zip(intervals, intervals[1:]))
                    if intervals[0][0] < source['floor'] or overlaps:
                        partition, removed = key, entries
                        break
                if not removed:
                    return {'changed': False}
                count, reserve = 1, 0
            reserve += count * (65536 + 526) + META
            self._budget(reserve, count)
            self.reserve_blocks, self.reserve_bytes = count, reserve

        def create(prefix, data):
            name = filename(prefix)
            with self.lock:
                self.candidates.add(name)
            self._new(name, data)
            return name

        if removed:
            latest = {}
            for name, _, meta in removed:
                for time, seq, value in decode_block(self.path / name, meta):
                    if time not in latest or latest[time][0] < seq:
                        latest[time] = seq, value
            groups[partition] = [(time, seq, value) for time, (seq, value) in latest.items()
                                 if time >= source['floor'] and value is not None]
        next_blocks = [entry for entry in blocks if entry not in removed]
        for (ch, window), rows in sorted(groups.items()):
            rows.sort()
            for offset in range(0, len(rows), 1024):
                meta, data = encode_block(ch, window, rows[offset:offset + 1024])
                next_blocks.append([create('block', data), 0, meta])
        generation = source['generation'] + 1
        base = source['seq'] if kind == 'checkpoint' else source['base']
        if kind == 'compact':
            _, _, floor, names, _ = read_document(self.path / source['checkpoint'], b'TCK1')
        else:
            floor = source['floor']
        checkpoint = create('checkpoint', document(b'TCK1', [generation, base, floor, names, next_blocks]))
        self._sync_dir()
        self.hook(kind + '_built')
        with self.lock, self._durability():
            current = self.state
            require(current['generation'] == source['generation'] and current['seq'] >= source['seq'])
            wal, end = current['wal'], current['end']
            if kind == 'checkpoint':
                with (self.path / wal).open('rb') as stream:
                    stream.seek(source['end'])
                    suffix = stream.read(end - source['end'])
                require(len(suffix) == end - source['end'])
                wal, end = create('wal', suffix), len(suffix)
                self._sync_dir()
            published = dict(current, generation=generation, checkpoint=checkpoint, base=base, wal=wal, end=end)
            self.hook(kind + '_before_publish')
            self._publish(published)
            self.hook(kind + '_published')
            self.state, self.blocks = published, tuple(next_blocks)
            if kind == 'checkpoint':
                self.pending = tuple(row for row in self.pending if row[2] > base)
                self.checkpoints += 1
            else:
                self.compactions += 1
            self.candidates.clear()
            self.reserve_blocks = self.reserve_bytes = 0
            self._collect()
        return {'changed': True, 'input_blocks': len(removed), 'build_seq': source['seq']}

    def status(self, task=None):
        with self.lock:
            rb = self.rollback_info
            rollback = None if rb is None else {
                'batch': rb['batch'], 'points': len(rb['points']), 'later': len(rb['later'])}
            return dict(seq=self.state['seq'], retention=self.state['floor'], generation=self.state['generation'],
                        active_views=len(self.views), wal_bytes=self.state['end'], blocks=len(self.blocks),
                        managed_bytes=sum(self._files().values()), compactions=self.compactions,
                        checkpoints=self.checkpoints, reclaimed=self.reclaimed, block_reads=self.block_reads,
                        rollback=rollback,
                        task=self.last_job if task is None else self.completed.get(task), busy=None if self.job is None else self.job[0])
