"""Shared channel-rename scenario: rename-aware oracle and the online drill.

The drill follows the fixed schedule from the rename specification:
preload 4,096 points (seed 20261208, batches of 128), checkpoint, a pinned
all-channel view, the first 32-item benchmark batch (seq 33), a checkpoint
paused between build and publication, rename c0 -> z (seq 34), an ordinary
batch touching both names (seq 35), scans while paused, checkpoint resume,
another checkpoint and compaction of z's window-0 partition, then full
point-by-point verification.
"""
import json
from pathlib import Path
import time

from support import Oracle, delete, put, rpc, scan, task, wait_until

LOW = -(1 << 63)
PAGE = 113
WAL_LIMIT = 8 << 20
DISK_LIMIT = 256 << 20
BLOCK_LIMIT = 2048


class RenameOracle:
    """Reference state machine applying the same commits the service sees.

    Incarnation ids are allocated in sorted channel-name order on first use,
    matching the engine, so the merge of shared-timestamp incarnations is exact.
    """

    def __init__(self):
        self.events = []          # event index == committed sequence number

    def write(self, items):
        latest = {}
        for item in items:
            latest[item['channel'], item['time']] = None if item['op'] == 'delete' else item['value']
        self.events.append(('write', tuple(latest.items())))

    def rename(self, source, target):
        self.events.append(('rename', (source, target)))

    def _state_at(self, seq):
        # Incarnation ids follow the engine: the first write of each name
        # allocates ids in sorted name order within that batch; a rename keeps
        # the id; a name reused after being renamed away gets a fresh id.
        name_to_id, id_to_name, next_id = {}, {}, 0
        points = {}
        for kind, payload in self.events[:seq]:
            if kind == 'rename':
                source, target = payload
                cid = name_to_id.pop(source)
                name_to_id[target] = cid
                id_to_name[cid] = target
                continue
            for name in sorted({name for (name, _stamp), _value in payload}):
                if name not in name_to_id:
                    next_id += 1
                    name_to_id[name] = next_id
                    id_to_name[next_id] = name
            for (name, stamp), value in payload:
                points[name_to_id[name], stamp] = value
        return id_to_name, points

    def visible(self, seq, name):
        id_to_name, points = self._state_at(seq)
        cid = next((cid for cid, label in id_to_name.items() if label == name), None)
        if cid is None:
            return []
        floor = self._floor(seq)
        return [[name, stamp, value] for (incarnation, stamp), value in sorted(points.items())
                if incarnation == cid and value is not None and stamp >= floor]

    def all_visible(self, seq):
        id_to_name, points = self._state_at(seq)
        floor = self._floor(seq)
        rows = []
        for (cid, stamp), value in sorted(points.items(),
                                          key=lambda kv: (id_to_name[kv[0][0]], kv[0][1])):
            if cid in id_to_name and value is not None and stamp >= floor:
                rows.append([id_to_name[cid], stamp, value])
        return rows

    def preload_snapshot(self):
        # The view opened right after the preload checkpoint, at seq 32.
        return self.all_visible(32)

    def _floor(self, seq):
        floor = LOW
        for kind, payload in self.events[:seq]:
            if kind == 'retention':
                floor = payload
        return floor


def preload_and_batch():
    import sys
    tools = Path(__file__).resolve().parents[1] / 'tools'
    if str(tools) not in sys.path:
        sys.path.insert(0, str(tools))
    from verify_baseline import inputs
    plan = inputs()
    return plan['preload'], plan['stages'][0]['batches'][0]


def build_oracle(preload, first_batch):
    model = RenameOracle()
    for offset in range(0, len(preload), 128):
        model.write(preload[offset:offset + 128])
    model.write(first_batch)
    return model


def budget_ok(directory, status):
    managed = sum(p.stat().st_size for p in Path(directory).iterdir()
                  if p.name != 'LOCK')
    blocks = sum(1 for p in Path(directory).glob('block-*'))
    return (managed <= DISK_LIMIT and blocks <= BLOCK_LIMIT
            and status['wal_bytes'] <= WAL_LIMIT,
            dict(managed_bytes=managed, blocks=blocks, wal_bytes=status['wal_bytes']))


def run_scenario(writer, reader, old, model, preload, first_batch, marker=None):
    """Exercise the full schedule against a live service via three connections."""
    record = {'events': [], 'paused_scans': []}

    def note(event, reply=None):
        record['events'].append(event)
        if reply is not None:
            record.setdefault('replies', {})[event] = reply
        return reply

    # Preload: 32 batches of 128. The gate switches the checkpoint barrier into
    # arm mode (pass-through until armed), so preload auto-checkpoints never
    # block the worker.
    if marker is not None:
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.with_name('checkpoint_built.gate').touch(exist_ok=False)
    for offset in range(0, len(preload), 128):
        batch = preload[offset:offset + 128]
        expect = offset // 128
        reply = rpc(writer, 'write', expect=expect, items=batch)
        assert reply['seq'] == expect + 1
    assert len(preload) == 4096
    checkpoint = task(writer, 'checkpoint')
    note('preload_checkpoint', checkpoint)
    # Auto-checkpoints during preload may have already frozen every revision;
    # either way the seq-32 view below must contain all 4,096 points.

    # Pinned view over every channel; read the first 113-point page.
    old_view = rpc(old, 'open_view')
    assert (old_view['seq'], old_view['retention']) == (32, LOW)
    first_page = rpc(old, 'scan', view=old_view['view'], limit=PAGE)
    assert len(first_page['rows']) == PAGE and first_page['next'] is not None
    expected_preload = model.preload_snapshot()
    assert first_page['rows'] == expected_preload[:PAGE]
    note('old_view_first_page', len(first_page['rows']))

    # Benchmark phase one, batch one -> seq 33, c0@0 deleted there.
    reply = rpc(writer, 'write', expect=32, items=first_batch)
    note('phase1_batch1', reply)
    assert reply['seq'] == 33

    # Checkpoint paused after build, before publication. Arming the gated
    # barrier makes only this checkpoint block.
    if marker is not None:
        marker.with_name('checkpoint_built.arm').touch(exist_ok=False)
    job = rpc(writer, 'checkpoint')['task']
    if marker is not None:
        wait_until(marker.exists)
    else:
        wait_until(lambda: rpc(writer, 'status')['busy'] == job)
    note('checkpoint_paused', job)

    # Rename while paused -> seq 34.
    reply = rpc(writer, 'rename', expect=33, **{'from': 'c0', 'to': 'z'})
    model.rename('c0', 'z')
    note('rename', reply)
    assert reply['seq'] == 34

    # Read connection: new view must show z history (z@0 still missing) and
    # an empty c0.
    paused_view = rpc(reader, 'open_view')
    assert paused_view['seq'] == 34
    z_rows = scan(reader, paused_view, channels=['z'])
    c0_rows = scan(reader, paused_view, channels=['c0'])
    assert z_rows == model.visible(34, 'z')
    assert all(row[1] != 0 for row in z_rows)
    assert c0_rows == []
    record['paused_scans'].append(dict(view='new_at_34', z=len(z_rows), c0=len(c0_rows)))

    # Ordinary batch: put on the fresh c0 incarnation, delete on z -> seq 35.
    ordinary = [put('c0', 1, 900001), delete('z', 2)]
    reply = rpc(writer, 'write', expect=34, items=ordinary)
    model.write(ordinary)
    note('ordinary_batch', reply)
    assert reply['seq'] == 35

    # Before releasing the pause: the old view's next page still continues
    # the original pagination position.
    next_page = rpc(old, 'scan', view=old_view['view'], limit=PAGE, next=first_page['next'])
    assert next_page['rows'] == expected_preload[PAGE:2 * PAGE]
    note('old_view_second_page', len(next_page['rows']))

    # New view at seq 35: the two names are independent.
    fresh = rpc(reader, 'open_view')
    assert fresh['seq'] == 35
    z35 = scan(reader, fresh, channels=['z'])
    c0_35 = scan(reader, fresh, channels=['c0'])
    assert z35 == model.visible(35, 'z')
    assert c0_35 == model.visible(35, 'c0') == [['c0', 1, 900001]]
    assert all(row[1] not in (0, 2) for row in z35)
    record['paused_scans'].append(dict(view='new_at_35', z=len(z35), c0=len(c0_35)))

    # Release the paused checkpoint; it must finish normally.
    return record, old_view, paused_view, fresh, job


def finish_scenario(writer, reader, old, model, preload, old_view, paused_view, fresh,
                    marker=None, paused_job=None, directory=None):
    if marker is not None:
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.touch(exist_ok=True)
        marker.with_suffix('.release').touch()
        # Disarm so later checkpoints in the same process do not block.
        arm = marker.with_name('checkpoint_built.arm')
        if arm.exists():
            arm.unlink()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            entry = rpc(writer, 'status', task=paused_job)['task']
            if entry and entry['id'] == paused_job:
                assert entry['state'] == 'done', entry
                break
            time.sleep(0.01)
        else:
            raise TimeoutError('paused checkpoint never completed')

    # Another checkpoint so the seq 33..35 revisions become blocks.
    task(writer, 'checkpoint')
    # Compact the partition holding z at time 0 (window index 0).
    compact = task(writer, 'compact', partition=['z', 0])
    assert compact['changed']

    # The old view still pins its superseded preload blocks.
    while_open = rpc(writer, 'status')
    block_dir = Path(directory) if directory is not None else None
    pinned_blocks = set(block_dir.glob('block-*')) if block_dir else None

    # Old view: drain every page; full preload order, 4,096 points.
    drained = []
    token = None
    while True:
        page = rpc(old, 'scan', view=old_view['view'], limit=PAGE, next=token)
        drained.extend(page['rows'])
        token = page['next']
        if token is None:
            break
    assert drained == model.preload_snapshot()
    assert len(drained) == 4096

    # Current view equals the oracle after applying every committed change.
    current = rpc(reader, 'open_view')
    assert current['seq'] == 35
    actual = scan(reader, current)
    expected = model.all_visible(35)
    assert actual == expected, (len(actual), len(expected))
    for name in ('z', 'c0'):
        assert scan(reader, current, channels=[name]) == model.visible(35, name)
    rpc(reader, 'close_view', view=paused_view['view'])
    rpc(reader, 'close_view', view=fresh['view'])
    rpc(reader, 'close_view', view=current['view'])

    # Closing the old view drops the last references to its exclusive blocks;
    # close_view reclaims every now-unreferenced managed file immediately.
    reclaimed_before_close = rpc(writer, 'status')['reclaimed']
    rpc(old, 'close_view', view=old_view['view'])
    after_close = rpc(writer, 'status')
    assert after_close['active_views'] == 0
    assert after_close['reclaimed'] > reclaimed_before_close, \
        'blocks pinned only by the old view were not reclaimed on close'
    if pinned_blocks is not None:
        remaining = set(block_dir.glob('block-*'))
        assert len(remaining) <= len(pinned_blocks)
    return dict(drained_points=len(drained), current_points=len(actual),
                compact=compact,
                blocks_while_open=while_open['blocks'],
                blocks_after_close=after_close['blocks'],
                reclaimed_on_close=after_close['reclaimed'] - reclaimed_before_close,
                reclaimed=after_close['reclaimed'])
    rpc(reader, 'close_view', view=current['view'])
    return dict(drained_points=len(drained), current_points=len(actual),
                compact=compact)
