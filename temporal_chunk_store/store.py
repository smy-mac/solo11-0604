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
    BLOCK_LIMIT, HIGH, LOW, META, WAL_LIMIT, Corruption, canonical, channel,
    decode_block, document, encode_block, integer, read_document, read_frame, require,
)

DISK_LIMIT = 256 << 20
RESERVE = 4 << 20
PENDING_LIMIT = 8192
AUTO_CHECKPOINT = 1024
OWNED = re.compile(r'(?:block|wal|checkpoint)-[0-9a-f]{32}|publish\.tmp|CURRENT')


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
    id_to_name: dict
    legacy: dict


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
        names.update(block[0] for block in self.blocks)
        for view in self.views | self.readers.keys():
            names.update(block[0] for block in view.blocks)
        return names

    def _collect(self):
        live = self._live() | self.candidates
        for name in self._files().keys() - live:
            (self.path / name).unlink()
            self.reclaimed += 1

    def _block_cid(self, meta):
        """Stable channel ID of a block; legacy blocks infer it from their label."""
        return meta[7] if len(meta) == 8 else self.legacy[meta[0]]

    def _registry(self, entries):
        require(isinstance(entries, list))
        if entries and all(isinstance(entry, str) for entry in entries):
            require(len(entries) <= 64 and all(map(channel, entries)) and len(set(entries)) == len(entries))
            return tuple((index + 1, entry) for index, entry in enumerate(entries))
        require(all(isinstance(entry, list) and len(entry) == 2 and integer(entry[0], 1, HIGH)
                    and channel(entry[1]) for entry in entries))
        pairs = tuple(entries)
        ids = [entry[0] for entry in pairs]
        require(len(pairs) <= 64 and len(set(ids)) == len(ids)
                and len({entry[1] for entry in pairs}) == len(pairs))
        return tuple(pairs)

    def _recover(self):
        files = self._files()
        if 'CURRENT' not in files:
            require(all(path.name == 'LOCK' for path in self.path.iterdir()))
            wal, checkpoint = filename('wal'), filename('checkpoint')
            self._new(wal, b'')
            self._new(checkpoint, document(b'TCK1', [0, 0, LOW, [], []]))
            self._sync_dir()
            self._publish(dict(generation=0, checkpoint=checkpoint, base=0, wal=wal,
                               end=0, seq=0, floor=LOW))
        state = read_document(self.path / 'CURRENT', b'TCP1')
        require(type(state) is dict and set(state) == {
            'generation', 'checkpoint', 'base', 'wal', 'end', 'seq', 'floor'})
        require(reference(state['wal'], 'wal') and reference(state['checkpoint'], 'checkpoint'))
        require(integer(state['seq'], 0, HIGH) and integer(state['base'], 0, state['seq'])
                and integer(state['generation'], 0, HIGH) and integer(state['floor'])
                and integer(state['end'], 0, WAL_LIMIT))
        generation, base, floor, registry_entries, blocks = read_document(
            self.path / state['checkpoint'], b'TCK1')
        require(integer(generation, 0, HIGH) and integer(base, 0, HIGH)
                and generation == state['generation'] and base == state['base'] and integer(floor))
        registry = self._registry(registry_entries)
        id_to_name = {cid: name for cid, name in registry}
        name_to_id = {name: cid for cid, name in registry}
        next_cid = max(id_to_name, default=0) + 1
        known_names = set(name_to_id)
        # Legacy checkpoints only stored labels. Their blocks keep seven-field
        # metas on disk and resolve their incarnation ID through this map.
        legacy = {name: cid for cid, name in registry}
        names = set(name_to_id)
        require(isinstance(blocks, list) and len(blocks) <= BLOCK_LIMIT)
        seen = set()
        for entry in blocks:
            name, offset, meta = entry
            require(reference(name, 'block') and name not in seen and integer(offset, 0, 0))
            require(isinstance(meta, list) and len(meta) in (7, 8) and channel(meta[0])
                    and meta[0] in names)
            if len(meta) == 8:
                require(integer(meta[7], 1, HIGH) and meta[7] in id_to_name)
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
                elif tx[1] == 'rename':
                    require(isinstance(tx[2], list) and len(tx[2]) == 2
                            and all(map(channel, tx[2])))
                    source, target = tx[2]
                    require(source in name_to_id and target not in name_to_id)
                    cid = name_to_id.pop(source)
                    name_to_id[target] = cid
                    id_to_name[cid] = target
                    known_names.add(target)
                    names.discard(source)
                    names.add(target)
                else:
                    require(tx[1] == 'write')
                    try:
                        changes = operations(tx[2], floor)
                    except Rejected as exc:
                        raise Corruption('invalid committed operation') from exc
                    for name in {name for name, _ in changes}:
                        if name not in name_to_id:
                            name_to_id[name] = next_cid
                            id_to_name[next_cid] = name
                            known_names.add(name)
                            names.add(name)
                            next_cid += 1
                    pending.extend((name_to_id[name], name, time, seq, value)
                                   for (name, time), value in changes.items())
                    require(len(pending) <= PENDING_LIMIT)
            require(seq == state['seq'] and floor == state['floor'])
            if length != state['end']:
                stream.truncate(state['end'])
                os.fsync(stream.fileno())
        self.state, self.blocks, self.pending = state, tuple(blocks), tuple(pending)
        self.channels = names
        self.id_to_name, self.name_to_id = id_to_name, name_to_id
        self.next_cid, self.legacy = next_cid, legacy
        self.known_names = known_names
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

    def _commit(self, expect, kind, value):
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
            id_to_name, name_to_id = dict(self.id_to_name), dict(self.name_to_id)
            next_cid = self.next_cid
            known_names = set(self.known_names)
            if kind == 'write':
                changes = operations(value, floor)
                # At most 64 channel names coexist live. Re-registering a name
                # freed by an earlier rename reuses its allocation and never
                # raises the live count; only never-seen names consume slots,
                # so the budget is live names plus genuinely fresh names.
                new_names = {name for name, _ in changes if name not in name_to_id}
                fresh = new_names - known_names
                accept(len(name_to_id) + len(fresh) <= 64,
                       'channel budget exhausted', 'capacity')
                for name in sorted(new_names):
                    name_to_id[name] = next_cid
                    id_to_name[next_cid] = name
                    known_names.add(name)
                    next_cid += 1
                names = set(name_to_id)
                accept(len(pending) + len(changes) <= PENDING_LIMIT, 'pending budget exhausted', 'capacity')
                pending += tuple((name_to_id[name], name, time, seq, val)
                                 for (name, time), val in changes.items())
            elif kind == 'rename':
                accept(isinstance(value, tuple) and len(value) == 2 and all(map(channel, value)),
                       'invalid channel rename', 'invalid')
                source, target = value
                accept(source != target and target not in names, 'target channel already registered', 'invalid')
                accept(source in names, 'source channel is not registered', 'invalid')
                cid = name_to_id.pop(source)
                name_to_id[target] = cid
                id_to_name[cid] = target
                known_names.add(target)
                names = (names - {source}) | {target}
            else:
                accept(integer(value) and value > floor, 'retention must increase')
                floor = value
            record = document(b'TCW1', [seq, kind, value if kind != 'rename' else list(value)])
            end = state['end'] + len(record)
            accept(end <= WAL_LIMIT, 'WAL budget exhausted; checkpoint required', 'capacity')
            self._budget(len(record))
            with self._durability():
                with (self.path / state['wal']).open('ab', buffering=0) as out:
                    half = len(record) // 2
                    if out.write(record[:half]) != half:
                        raise OSError('short WAL write')
                    self.hook('wal_partial')
                    if out.write(record[half:]) != len(record) - half:
                        raise OSError('short WAL write')
                    os.fsync(out.fileno())
                self.hook('wal_synced')
                if kind == 'rename':
                    self.hook('rename_durable')
                published = dict(state, end=end, seq=seq, floor=floor)
                self._publish(published)
                self.hook('write_published')
                if kind == 'rename':
                    self.hook('rename_published')
                self.state, self.pending, self.channels = published, pending, names
                self.id_to_name, self.name_to_id, self.next_cid = id_to_name, name_to_id, next_cid
                self.known_names = known_names
            self._auto_checkpoint()
            return {'seq': seq, 'retention': floor}

    def write(self, expect, items):
        return self._commit(expect, 'write', items)

    def rename_channel(self, expect, source, target):
        return self._commit(expect, 'rename', (source, target))

    def advance_retention(self, expect, time):
        return self._commit(expect, 'retention', time)

    def open_view(self):
        with self.lock:
            accept(len(self.views | self.readers.keys()) < 8, 'view limit reached', 'capacity')
            view = View(self.state['seq'], self.state['floor'], self.blocks, self.pending,
                        dict(self.id_to_name), dict(self.legacy))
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
            wanted_ids = None
            if selected is not None:
                wanted_ids = {cid for cid, label in view.id_to_name.items() if label in selected}

            def wanted(cid, lo, hi):
                return ((wanted_ids is None or cid in wanted_ids) and lo < upper and hi >= lower
                        and (after is None or (view.id_to_name[cid], hi) > after))

            groups = defaultdict(lambda: ([], []))
            for name, _, meta in view.blocks:
                cid = meta[7] if len(meta) == 8 else view.legacy[meta[0]]
                _, win, _, lo, hi, *_ = meta
                if wanted(cid, lo, hi):
                    groups[cid, win][0].append((name, meta))
            for cid, _label, time, revision, value in view.pending:
                if wanted(cid, time, time):
                    groups[cid, time // 1024][1].append((time, revision, value))
            output = []
            for cid, win in sorted(groups, key=lambda key: (view.id_to_name[key[0]], key[1])):
                ch = view.id_to_name[cid]
                blocks, pending = groups[cid, win]
                latest = {}

                def merge(rows):
                    for time, revision, value in rows:
                        if (lower <= time < upper and revision <= view.seq and
                                (after is None or (ch, time) > after) and
                                (time not in latest or latest[time][0] < revision)):
                            latest[time] = (revision, value)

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
            id_to_name, name_to_id = dict(self.id_to_name), dict(self.name_to_id)
            groups = defaultdict(list)
            removed = []
            if kind == 'checkpoint':
                for cid, _label, time, seq, value in self.pending:
                    groups[cid, time // 1024].append((time, seq, value))
                if not groups and source['base'] == source['seq']:
                    return {'changed': False}
                count = sum((len(rows) + 1023) // 1024 for rows in groups.values())
                reserve = WAL_LIMIT
            else:
                selected = None
                if partition is not None:
                    label, window = partition
                    selected = (name_to_id[label], window) if label in name_to_id else None
                by_key = defaultdict(list)
                for entry in blocks:
                    meta = entry[2]
                    cid = meta[7] if len(meta) == 8 else self.legacy[meta[0]]
                    by_key[cid, meta[1]].append(entry)
                for key, entries in sorted(by_key.items(),
                                           key=lambda item: (id_to_name[item[0][0]], item[0][1])):
                    if selected is not None and key != selected:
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
        for (cid, window), rows in sorted(groups.items(),
                                          key=lambda item: (id_to_name[item[0][0]], item[0][1])):
            rows.sort()
            label = id_to_name[cid]
            for offset in range(0, len(rows), 1024):
                meta, data = encode_block(label, window, rows[offset:offset + 1024], cid)
                next_blocks.append([create('block', data), 0, meta])
        generation = source['generation'] + 1
        base = source['seq'] if kind == 'checkpoint' else source['base']
        if kind == 'compact':
            _, _, floor, registry_entries, _ = read_document(
                self.path / source['checkpoint'], b'TCK1')
        else:
            floor = source['floor']
        registry = sorted((cid, label) for cid, label in id_to_name.items())
        checkpoint = create('checkpoint', document(b'TCK1', [generation, base, floor,
                                                             registry, next_blocks]))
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
                self.pending = tuple(row for row in self.pending if row[3] > base)
                self.checkpoints += 1
            else:
                self.compactions += 1
            self.candidates.clear()
            self.reserve_blocks = self.reserve_bytes = 0
            self._collect()
        return {'changed': True, 'input_blocks': len(removed), 'build_seq': source['seq']}

    def status(self, task=None):
        with self.lock:
            return dict(seq=self.state['seq'], retention=self.state['floor'], generation=self.state['generation'],
                        active_views=len(self.views), wal_bytes=self.state['end'], blocks=len(self.blocks),
                        managed_bytes=sum(self._files().values()), compactions=self.compactions,
                        checkpoints=self.checkpoints, reclaimed=self.reclaimed, block_reads=self.block_reads,
                        task=self.last_job if task is None else self.completed.get(task), busy=None if self.job is None else self.job[0])
