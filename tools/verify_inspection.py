#!/usr/bin/env python3
"""Online inspection drill for the independent read-only entry.

Implements the acceptance scenario from the task statement:

* one warmup + three formal runs in independent directories, each with the
  exact 4,096-point seed (c0..c7 x -256..255, 128-point batches,
  ``random.Random(20261208)`` over the full signed-64 range), the edit batch
  paused mid-WAL-write, an independent inspector opening seq 32 and reading
  c0's first page at 47 rows, SIGSTOP of that inspector, writer resume with
  retention advance to 0 + checkpoint + c0 negative-window compaction, then
  SIGCONT and byte-for-byte reconstruction of the original c0 series, plus a
  second inspector seeing seq 34 / floor 0 / the edited c0;
* SIGKILL replays at ``wal_partial`` and ``write_published`` with the writer
  down when the inspector opens (seq 32 vs 33), byte-unchanged CURRENT/WAL
  checks, paging across writer restart, and a restarted-service write +
  checkpoint with old/new identity checks;
* inspector graceful-close and SIGKILL lifecycle coverage with maintenance
  reclamation of pins retained only for ended views;
* a resource sampler evidencing the fixed 2 CPU / 2048 MiB / 128 PID envelope.

The last stdout line is a ``systems-inspection-drill-v1`` JSON report.  Exit
code is nonzero if any ordering or data assertion fails.
"""
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests')]

from support import (  # noqa: E402
    InspectorProcess, Process, Service, drill_workload, hash_managed, put,
    rpc, task, scan, wait_until,
)
from temporal_chunk_store.format import read_document  # noqa: E402
from temporal_chunk_store.protocol import Client, receive, send  # noqa: E402

REPORT_KIND = 'systems-inspection-drill-v1'
LOW = -(1 << 63)


class DrillClient(Client):
    """Client with a long frame deadline so a paused write can outlast 10s."""

    def __init__(self, port, timeout=180):
        super().__init__(port)
        self.drill_timeout = timeout

    def request(self, obj):
        send(self.socket, obj, self.drill_timeout)
        return receive(self.socket, self.drill_timeout)


class DrillService(Process):
    """The one long-lived writer driven through tools/drill_fixture.py."""

    def __init__(self, directory, marker, point='wal_partial', frame_timeout=30.0):
        super().__init__(['tools/drill_fixture.py', str(directory), str(marker),
                          point, str(frame_timeout)])
        info = json.loads(self.line())
        assert info['pid'] == self.pid, info
        self.port = info['port']

    def client(self):
        return DrillClient(self.port)


class Events:
    def __init__(self):
        self.items = []
        self._lock = threading.Lock()

    def mark(self, name, **detail):
        with self._lock:
            self.items.append(dict(name=name, t=time.monotonic(), **detail))
        return time.monotonic()

    def order(self, *names):
        times = {e['name']: e['t'] for e in self.items}
        present = [n for n in names if n in times]
        return all(times[present[i]] < times[present[i + 1]]
                   for i in range(len(present) - 1)), present


class ResourceSampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self._stop_event = threading.Event()
        self.peak_pids = 0
        self.peak_memory = 0
        self.pid_path = Path('/sys/fs/cgroup/pids.current')
        self.mem_path = Path('/sys/fs/cgroup/memory.current')

    def run(self):
        while not self._stop_event.is_set():
            try:
                self.peak_pids = max(self.peak_pids, int(self.pid_path.read_text()))
            except OSError:
                pass
            try:
                self.peak_memory = max(self.peak_memory, int(self.mem_path.read_text()))
            except OSError:
                pass
            self._stop_event.wait(0.05)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=2)


def cgroup_limits():
    values = {}
    for key, name in [('cpu_max', 'cpu.max'), ('memory_max', 'memory.max'),
                      ('pids_max', 'pids.max'), ('pids_current', 'pids.current'),
                      ('memory_current', 'memory.current')]:
        try:
            values[key] = (Path('/sys/fs/cgroup') / name).read_text().strip()
        except OSError:
            values[key] = 'unknown'
    return values


def sha_rows(rows):
    import hashlib
    from temporal_chunk_store.format import canonical
    return hashlib.sha256(canonical(rows)).hexdigest()


def run_seed(cli, workload, events=None):
    for index, batch in enumerate(workload['batches']):
        reply = rpc(cli, 'write', expect=index, items=batch)
        assert reply['seq'] == index + 1, reply
    if events:
        events.mark('seed_writes_done', batches=len(workload['batches']))
    entry = task(cli, 'checkpoint')
    if events:
        events.mark('seed_checkpoint_done', changed=entry.get('changed'))
    status = rpc(cli, 'status')
    assert status['seq'] == 32, status
    return status


def paginate_inspector(insp, query, page_size, start_token=None, events=None, label=''):
    rows = []
    token = start_token
    pages = 0
    while True:
        page = insp.scan(view=insp.view, limit=page_size, next=token, **query)
        assert page.get('ok'), page
        rows.extend(page['rows'])
        pages += 1
        token = page['next']
        if token is None:
            break
    if events:
        events.mark(f'{label}_pages_done', pages=pages, rows=len(rows))
    return rows, pages


def main_drill(root, label, workload):
    """The first-paragraph online scenario.  Returns a result dict."""
    events = Events()
    run_dir = root / label
    run_dir.mkdir(parents=True, exist_ok=True)
    directory = run_dir / 'db'
    marker = run_dir / 'marker'
    release = run_dir / 'marker.release'
    result = dict(label=label, directory=str(directory), checks={}, timeline=[])

    service = DrillService(directory, marker, 'wal_partial')
    insp_a = None
    insp_b = None
    writer_thread = None
    cli = None
    try:
        cli = service.client()
        events.mark(f'{label}_service_ready', pid=service.pid, port=service.port)
        run_seed(cli, workload, events)

        # Arm the one-shot barrier only now; seed writes passed the hook inert.
        marker.with_suffix('.arm').touch()
        # The next batch (commit 33) is paused after the first WAL half.
        write_result = {}

        def paused_write():
            try:
                write_result['reply'] = cli.request(dict(
                    op='write', expect=32, items=workload['edit']))
            except BaseException as exc:  # recorded; the drill asserts success
                write_result['error'] = repr(exc)

        writer_thread = threading.Thread(target=paused_write, daemon=True)
        writer_thread.start()
        wait_until(marker.exists, deadline=20)
        events.mark('wal_partial_reached')
        wal_files = list(directory.glob('wal-*'))
        assert wal_files, 'no WAL file at partial barrier'
        partial_wal = wal_files[0]
        wal_size_at_pause = partial_wal.stat().st_size
        # The published state still names seq 32 with end 0 (post-checkpoint WAL
        # was rotated empty); only the uncommitted partial tail grew the file.
        current_at_pause = read_document(directory / 'CURRENT', b'TCP1')
        assert current_at_pause['seq'] == 32 and current_at_pause['end'] == 0, current_at_pause
        assert wal_size_at_pause > 0
        before_hash = hash_managed(directory)
        events.mark('hash_before_inspector')

        # Independent inspector opens the committed seq-32 state.
        insp_a = InspectorProcess(directory)
        events.mark('inspector_a_open', seq=insp_a.seq, retention=insp_a.retention,
                    pid=insp_a.pid)
        assert insp_a.seq == 32, insp_a.info
        assert insp_a.retention == LOW, insp_a.info
        page1 = insp_a.scan(channels=['c0'], limit=47)
        assert page1['seq'] == 32 and page1['retention'] == LOW
        first_page = page1['rows']
        assert len(first_page) == 47, len(first_page)
        assert first_page == workload['c0_original'][:47], 'first page mismatch'
        events.mark('inspector_a_first_page', rows=len(first_page),
                    first=first_page[0], last=first_page[-1])
        after_hash = hash_managed(directory)
        assert before_hash == after_hash, 'inspector changed committed/CURRENT/WAL bytes'
        result['checks']['hash_unchanged_by_inspector'] = True
        pin_files = list((directory / 'readers').glob('pin-*.json'))
        assert len(pin_files) == 1, pin_files
        result['checks']['pin_created'] = True

        # Pause the inspector process itself, then release the writer barrier.
        insp_a.stop()
        events.mark('inspector_a_stopped', pid=insp_a.pid)
        release.touch()
        events.mark('writer_barrier_released')
        writer_thread.join(timeout=60)
        assert not writer_thread.is_alive(), 'paused write did not finish'
        assert 'error' not in write_result, write_result.get('error')
        reply = write_result['reply']
        assert reply['ok'] and reply['seq'] == 33, reply
        events.mark('write_33_reply', seq=reply.get('seq'), retention=reply.get('retention'))

        # While inspector A remains stopped: retention -> 0 (seq 34),
        # checkpoint, compact c0 negative window, ordinary client read.
        ret = rpc(cli, 'advance_retention', expect=33, time=0)
        assert ret['retention'] == 0, ret
        events.mark('retention_0_reply', seq=ret['seq'])
        cp = task(cli, 'checkpoint')
        events.mark('checkpoint_2_done', changed=cp.get('changed'))

        # Capture the exact c0/-1 block name before compaction excludes it;
        # inspector A's pin keeps that file alive across the compaction.
        pre_compact_state = read_document(directory / 'CURRENT', b'TCP1')
        pre_compact_cp = read_document(directory / pre_compact_state['checkpoint'], b'TCK1')
        neg_name = next(e[0] for e in pre_compact_cp[4]
                        if e[2][0] == 'c0' and e[2][1] == -1)

        compact = task(cli, 'compact', partition=['c0', -1])
        assert compact['changed'], compact
        events.mark('compact_c0_neg_done', input_blocks=compact.get('input_blocks'))

        status = rpc(cli, 'status')
        assert status['seq'] == 34 and status['retention'] == 0, status
        assert status['inspect_pins'] == 1, status

        ordinary = rpc(cli, 'open_view')
        assert (ordinary['seq'], ordinary['retention']) == (34, 0), ordinary
        current_c0 = scan(cli, ordinary, channels=['c0'])
        assert current_c0 == workload['c0_floor0'], (len(current_c0), len(workload['c0_floor0']))
        assert ['c0', 1, 700] in current_c0
        assert all(not (r[0] == 'c0' and r[1] == 2) for r in current_c0)
        rpc(cli, 'close_view', view=ordinary['view'])
        events.mark('ordinary_client_current_read', rows=len(current_c0))
        result['checks']['current_seq34_c0'] = dict(rows=len(current_c0),
                                                    value_t1=next(r[2] for r in current_c0 if r[1] == 1),
                                                    t2_present=any(r[1] == 2 for r in current_c0))

        # Resume A and continue from the first page token.
        insp_a.cont()
        events.mark('inspector_a_continued')
        rest, pages_rest = paginate_inspector(
            insp_a, dict(channels=['c0']), 47, start_token=page1['next'],
            events=events, label='inspector_a_rest')
        concat = first_page + rest
        assert len(concat) == 512, len(concat)
        assert concat == workload['c0_original'], 'old view concatenation differs from original c0'
        events.mark('inspector_a_concat_verified', rows=len(concat), digest=sha_rows(concat))
        result['checks']['old_view_concat_exact'] = dict(rows=len(concat),
                                                         sha256=sha_rows(concat),
                                                         pages=1 + pages_rest)

        # A second independent inspector sees the new committed state.
        insp_b = InspectorProcess(directory)
        events.mark('inspector_b_open', seq=insp_b.seq, retention=insp_b.retention)
        assert (insp_b.seq, insp_b.retention) == (34, 0), insp_b.info
        b_rows, b_pages = paginate_inspector(insp_b, dict(channels=['c0']), 47)
        assert b_rows == workload['c0_floor0'], 'second inspector seq34 result mismatch'
        assert next(r[2] for r in b_rows if r[1] == 1) == 700
        assert all(r[1] != 2 for r in b_rows)
        events.mark('inspector_b_seq34_verified', rows=len(b_rows), pages=b_pages)
        result['checks']['new_view_seq34_floor0'] = dict(rows=len(b_rows), pages=b_pages)

        # Graceful close of both inspectors; the pin-retained orphan block is
        # released by the next normal maintenance (write + checkpoint).
        close_a = insp_a.close_view()
        assert close_a.get('ok'), close_a
        insp_a.finish(expected=0)
        insp_a = None
        close_b = insp_b.close_view()
        assert close_b.get('ok'), close_b
        insp_b.finish(expected=0)
        insp_b = None
        events.mark('inspectors_closed_gracefully')
        assert not list((directory / 'readers').glob('pin-*.json'))

        # The c0/-1 block compacted away while A pinned it is now reclaimable.
        cur_state = read_document(directory / 'CURRENT', b'TCP1')
        cp_doc = read_document(directory / cur_state['checkpoint'], b'TCK1')
        live_neg = [e[0] for e in cp_doc[4] if e[2][0] == 'c0' and e[2][1] == -1]
        assert not live_neg, 'c0 negative partition should be compacted away'
        block_count_before = len(list(directory.glob('block-*')))
        reclaimed_before = rpc(cli, 'status')['reclaimed']
        rpc(cli, 'write', expect=34, items=[put('c0', 300, 123456789)])
        task(cli, 'checkpoint')
        events.mark('post_close_maintenance_done')
        status2 = rpc(cli, 'status')
        assert status2['reclaimed'] > reclaimed_before, (reclaimed_before, status2['reclaimed'])
        assert status2['inspect_pins'] == 0
        block_count_after = len(list(directory.glob('block-*')))
        assert block_count_after < block_count_before or status2['reclaimed'] > reclaimed_before
        events.mark('orphan_space_reclaimed', reclaimed=status2['reclaimed'])
        result['checks']['reclaim_after_graceful_close'] = dict(
            reclaimed_delta=status2['reclaimed'] - reclaimed_before,
            blocks_before=block_count_before, blocks_after=block_count_after)

        order_ok, ordered = events.order(
            'wal_partial_reached', 'inspector_a_open', 'inspector_a_first_page',
            'inspector_a_stopped', 'writer_barrier_released', 'write_33_reply',
            'retention_0_reply', 'checkpoint_2_done', 'compact_c0_neg_done',
            'ordinary_client_current_read', 'inspector_a_continued',
            'inspector_a_concat_verified', 'inspector_b_seq34_verified',
            'inspectors_closed_gracefully', 'post_close_maintenance_done')
        assert order_ok, f'event order violated: {ordered}'
        assert not (directory / neg_name).exists(), 'pinned-only orphan block survived maintenance'
        result['order_ok'] = True
        result['timeline'] = [dict(name=e['name'], t=round(e['t'] - events.items[0]['t'], 4))
                              for e in events.items]
        result['checks']['orphan_block_reclaimed_by_name'] = neg_name
        result['status_final'] = {k: status2[k] for k in
                                  ('seq', 'retention', 'blocks', 'managed_bytes',
                                   'reclaimed', 'inspect_pins')}
        return result
    finally:
        if cli is not None:
            try:
                cli.close()
            except OSError:
                pass
        if insp_a is not None and self_process_alive(insp_a.pid):
            try:
                insp_a.kill()
            except Exception:
                pass
        if insp_b is not None and self_process_alive(insp_b.pid):
            try:
                insp_b.kill()
            except Exception:
                pass
        try:
            service.finish(signal.SIGTERM, 0)
        except Exception:
            try:
                service.finish(signal.SIGKILL, -signal.SIGKILL)
            except Exception:
                pass


def self_process_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def kill_replay(root, point, workload, events):
    """Second paragraph: SIGKILL the writer at one barrier, inspect across restart."""
    run_dir = root / f'kill-{point}'
    run_dir.mkdir(parents=True, exist_ok=True)
    directory = run_dir / 'db'
    marker = run_dir / 'marker'
    result = dict(point=point, directory=str(directory), checks={})
    service = DrillService(directory, marker, point)
    service2 = None
    insp = None
    writer_thread = None
    cli = None
    cli2 = None
    try:
        cli = service.client()
        run_seed(cli, workload)
        marker.with_suffix('.arm').touch()
        write_result = {}

        def paused_write():
            try:
                write_result['reply'] = cli.request(dict(
                    op='write', expect=32, items=workload['edit']))
            except BaseException as exc:
                write_result['error'] = repr(exc)

        writer_thread = threading.Thread(target=paused_write, daemon=True)
        writer_thread.start()
        wait_until(marker.exists, deadline=20)
        events.mark(f'kill_{point}_marker')
        expected_seq = 32 if point == 'wal_partial' else 33
        expected_c0 = workload['c0_original'] if point == 'wal_partial' else workload['c0_seq33']

        # Kill the writer BEFORE opening the inspector; leave the release
        # barrier untouched so the fixture process dies at the barrier.
        service.finish(signal.SIGKILL, -signal.SIGKILL)
        events.mark(f'writer_sigkill_{point}')
        writer_thread.join(timeout=10)
        result['writer_write_outcome'] = write_result.get('error', 'reply')

        before_hash = hash_managed(directory)
        insp = InspectorProcess(directory)
        events.mark(f'kill_{point}_inspector_open', seq=insp.seq)
        assert insp.seq == expected_seq, (insp.seq, expected_seq)
        assert insp.retention == LOW
        page1 = insp.scan(channels=['c0'], limit=47)
        assert len(page1['rows']) == 47
        assert page1['rows'] == expected_c0[:47]
        after_hash = hash_managed(directory)
        assert before_hash == after_hash, 'inspection changed commit state or WAL bytes'
        result['checks']['seq'] = expected_seq
        result['checks']['hash_unchanged'] = True
        events.mark(f'kill_{point}_page1_verified')

        # Restart the writer on the same directory while the view stays open.
        service2 = Service(directory)
        cli2 = DrillClient(service2.port)
        status = rpc(cli2, 'status')
        assert status['seq'] == expected_seq, (status['seq'], expected_seq, status)
        assert status['retention'] == LOW
        assert status['inspect_pins'] == 1, status
        events.mark(f'kill_{point}_writer_restarted', seq=status['seq'])

        rest, pages_rest = paginate_inspector(
            insp, dict(channels=['c0']), 47, start_token=page1['next'],
            events=events, label=f'kill_{point}_rest')
        concat = page1['rows'] + rest
        assert concat == expected_c0, f'cross-restart view mismatch at {point}'
        result['checks']['old_view_c0_exact'] = dict(rows=len(concat), sha256=sha_rows(concat))
        events.mark(f'kill_{point}_old_view_verified', rows=len(concat))

        # Restarted service commits one ordinary batch from recovered seq
        # and completes a checkpoint.
        extra = [put('c7', 1000, 111), put('c7', 1001, -222)]
        reply = rpc(cli2, 'write', expect=expected_seq, items=extra)
        assert reply['seq'] == expected_seq + 1
        task(cli2, 'checkpoint')
        events.mark(f'kill_{point}_new_write_checkpoint', seq=reply['seq'])

        current_view = rpc(cli2, 'open_view')
        assert current_view['seq'] == expected_seq + 1
        cur_c0 = scan(cli2, current_view, channels=['c0'])
        assert cur_c0 == expected_c0
        cur_c7 = scan(cli2, current_view, channels=['c7'])
        expected_c7 = [['c7', t, workload['values'][7 * 512 + (t + 256)]]
                        for t in range(-256, 256)]
        expected_c7 += [['c7', 1000, 111], ['c7', 1001, -222]]
        assert cur_c7 == expected_c7, (len(cur_c7), len(expected_c7))
        rpc(cli2, 'close_view', view=current_view['view'])
        result['checks']['current_after_restart'] = dict(
            seq=expected_seq + 1, retention=LOW, c0_rows=len(cur_c0), c7_rows=len(cur_c7))
        events.mark(f'kill_{point}_current_verified')

        # Graceful inspector close for this replay view.
        close_reply = insp.close_view()
        assert close_reply.get('ok'), close_reply
        insp.finish(expected=0)
        insp = None
        assert not list((directory / 'readers').glob('pin-*.json'))
        service2.finish(signal.SIGTERM, 0)
        service2 = None
        return result
    finally:
        for client in (cli, cli2):
            if client is not None:
                try:
                    client.close()
                except OSError:
                    pass
        if insp is not None and self_process_alive(insp.pid):
            try:
                insp.kill()
            except Exception:
                pass
        if service2 is not None:
            try:
                service2.finish(signal.SIGTERM, 0)
            except Exception:
                try:
                    service2.finish(signal.SIGKILL, -signal.SIGKILL)
                except Exception:
                    pass
        try:
            service.finish(signal.SIGKILL, -signal.SIGKILL)
        except Exception:
            pass


def reclaim_case(root, mode, events):
    """Inspector normal-close vs SIGKILL; maintenance releases pinned blocks."""
    run_dir = root / f'reclaim-{mode}'
    run_dir.mkdir(parents=True, exist_ok=True)
    directory = run_dir / 'db'
    result = dict(mode=mode, directory=str(directory), checks={})
    service = Service(directory)
    insp = None
    cli = None
    try:
        cli = DrillClient(service.port)
        rpc(cli, 'write', expect=0, items=[
            put('c0', -200, 1), put('c0', -100, 2), put('c0', 0, 3)])
        task(cli, 'checkpoint')
        state = read_document(directory / 'CURRENT', b'TCP1')
        cp = read_document(directory / state['checkpoint'], b'TCK1')
        neg_name = next(e[0] for e in cp[4] if e[2][0] == 'c0' and e[2][1] == -1)
        zero_name = next(e[0] for e in cp[4] if e[2][0] == 'c0' and e[2][1] == 0)

        insp = InspectorProcess(directory)
        assert insp.seq == 1
        rows = insp.scan(channels=['c0'])['rows']
        assert rows == [['c0', -200, 1], ['c0', -100, 2], ['c0', 0, 3]], rows

        rpc(cli, 'advance_retention', expect=1, time=0)
        task(cli, 'checkpoint')
        compact = task(cli, 'compact', partition=['c0', -1])
        assert compact['changed'], compact
        assert (directory / neg_name).exists(), 'pinned negative block must survive compaction'
        assert (directory / zero_name).exists()
        status = rpc(cli, 'status')
        assert status['inspect_pins'] == 1 and status['pinned_blocks'] >= 1, status
        pin_records = list((directory / 'readers').glob('pin-*.json'))
        assert any(neg_name in json.loads(p.read_bytes())['blocks'] for p in pin_records)
        events.mark(f'reclaim_{mode}_compact_pinned')

        reclaimed_before = rpc(cli, 'status')['reclaimed']
        if mode == 'close':
            assert insp.close_view().get('ok')
            insp.finish(expected=0)
            insp = None
            assert not list((directory / 'readers').glob('pin-*.json'))
        else:
            insp.kill()
            insp = None
            assert list((directory / 'readers').glob('pin-*.json')), 'stale pin should linger'

        # Normal maintenance: one ordinary write + checkpoint drives _collect.
        rpc(cli, 'write', expect=2, items=[put('c0', 5, 7)])
        task(cli, 'checkpoint')
        status = rpc(cli, 'status')
        assert not (directory / neg_name).exists(), 'ended-view-only block was not reclaimed'
        assert (directory / zero_name).exists()
        assert not list((directory / 'readers').glob('pin-*.json')), 'stale pin not reaped'
        assert status['reclaimed'] > reclaimed_before
        view = rpc(cli, 'open_view')
        current = scan(cli, view, channels=['c0'])
        assert current == [['c0', 0, 3], ['c0', 5, 7]], current
        rpc(cli, 'close_view', view=view['view'])
        result['checks'] = dict(neg_block_reclaimed=True,
                                reclaimed_delta=status['reclaimed'] - reclaimed_before,
                                current_c0=current)
        events.mark(f'reclaim_{mode}_released')
        service.finish(signal.SIGTERM, 0)
        return result
    finally:
        if cli is not None:
            try:
                cli.close()
            except OSError:
                pass
        if insp is not None and self_process_alive(insp.pid):
            try:
                insp.kill()
            except Exception:
                pass
        try:
            service.finish(signal.SIGTERM, 0)
        except Exception:
            try:
                service.finish(signal.SIGKILL, -signal.SIGKILL)
            except Exception:
                pass


def corruption_guard(root, events):
    """A corrupted committed block makes the CLI fail loudly and keep scene."""
    run_dir = root / 'corruption'
    run_dir.mkdir(parents=True, exist_ok=True)
    directory = run_dir / 'db'
    service = Service(directory)
    cli = DrillClient(service.port)
    rpc(cli, 'write', expect=0, items=[put('a', 1, 9)])
    task(cli, 'checkpoint')
    rpc(cli, 'write', expect=1, items=[put('a', 2, 2)])
    cli.close()
    service.finish(signal.SIGTERM, 0)
    block = next(directory.glob('block-*'))
    original = block.read_bytes()
    block.write_bytes(original[:-1])  # truncate the committed frame
    before = hash_managed(directory)
    proc = subprocess_run_inspect_once(directory)
    after = hash_managed(directory)
    assert proc.returncode == 1, (proc.returncode, proc.stdout, proc.stderr)
    record = json.loads(proc.stdout.strip().splitlines()[-1])
    assert record['ok'] is False and record['error'] == 'corruption', record
    assert before == after, 'failed inspection mutated the corrupted scene'
    assert not list((directory / 'readers').glob('pin-*.json'))
    events.mark('corruption_guard_reported_and_preserved')
    return dict(returncode=proc.returncode, error=record['error'], message=record['message'][:200])


def subprocess_run_inspect_once(directory):
    import subprocess
    env = dict(os.environ)
    return subprocess.run(
        [sys.executable, '-B', '-m', 'temporal_chunk_store', 'inspect',
         '--dir', str(directory), '--once', '--all'],
        cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        env=env, timeout=60)


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', default=None)
    parser.add_argument('--keep', action='store_true')
    args = parser.parse_args()

    began = time.monotonic()
    events = Events()
    sampler = ResourceSampler()
    sampler.start()
    report = dict(kind=REPORT_KIND, seed=20261208,
                  environment=dict(cgroup=cgroup_limits(), python=sys.version.split()[0],
                                   platform=sys.platform, cpu_count=os.cpu_count()),
                  warmup=None, rounds=[], kill_replays=[], reclamation=[],
                  corruption=None, checks=[], error=None)
    root = Path(args.root) if args.root else Path(__import__('tempfile').mkdtemp(
        prefix='temporal-inspect-drill-'))
    root.mkdir(parents=True, exist_ok=True)
    report['root'] = str(root)
    code = 0
    workload = drill_workload()
    try:
        # Best-effort affinity to the two CPUs the envelope fixes.
        try:
            os.sched_setaffinity(0, set(range(min(2, os.cpu_count() or 2))))
            report['environment']['affinity'] = sorted(os.sched_getaffinity(0))
        except (OSError, AttributeError):
            report['environment']['affinity'] = 'unknown'

        name = 'warmup main drill'
        report['warmup'] = main_drill(root, 'warmup', workload)
        report['checks'].append(dict(name=name, passed=report['warmup']['order_ok']))
        for index in range(3):
            name = f'formal main drill {index + 1}/3'
            result = main_drill(root, f'formal-{index + 1}', workload)
            report['rounds'].append(result)
            report['checks'].append(dict(name=name, passed=result['order_ok']))
            print(f'[drill] {name}: OK ({result["checks"]["old_view_concat_exact"]["rows"]} rows)',
                  flush=True)

        for point in ('wal_partial', 'write_published'):
            name = f'SIGKILL replay at {point}'
            result = kill_replay(root, point, workload, events)
            result['phase_passed'] = bool(
                result['checks'].get('hash_unchanged')
                and 'old_view_c0_exact' in result['checks']
                and 'current_after_restart' in result['checks']
                and result['checks'].get('seq') == (32 if point == 'wal_partial' else 33))
            report['kill_replays'].append(result)
            report['checks'].append(dict(name=name, passed=result['phase_passed']))
            print(f'[drill] {name}: OK seq={result["checks"]["seq"]}', flush=True)

        for mode in ('close', 'sigkill'):
            name = f'inspector lifecycle {mode} + maintenance reclamation'
            result = reclaim_case(root, mode, events)
            report['reclamation'].append(result)
            report['checks'].append(dict(name=name, passed=result['checks']['neg_block_reclaimed']))
            print(f'[drill] {name}: OK', flush=True)

        name = 'committed block corruption fails loudly and preserves scene'
        report['corruption'] = corruption_guard(root, events)
        report['checks'].append(dict(name=name, passed=True))
        print('[drill] corruption guard: OK', flush=True)

        report['all_passed'] = all(c['passed'] for c in report['checks'])
        if not report['all_passed']:
            code = 1
    except BaseException:
        code = 1
        report['error'] = traceback.format_exc()
        report['all_passed'] = False
    finally:
        sampler.stop()
        report['elapsed_seconds'] = time.monotonic() - began
        report['resource_peak'] = dict(pids_current=sampler.peak_pids,
                                       memory_current_bytes=sampler.peak_memory)
        report['checks_summary'] = dict(total=len(report['checks']),
                                        passed=sum(1 for c in report['checks'] if c['passed']))
        import hashlib
        from temporal_chunk_store.format import canonical
        report['report_sha256'] = hashlib.sha256(canonical(report)).hexdigest()
        print(json.dumps(report, allow_nan=False), flush=True)
        if args.keep or code != 0 or args.root:
            print(f'[drill] artifacts kept under {root}', file=sys.stderr, flush=True)
        else:
            try:
                shutil_rmtree(root)
            except OSError:
                print(f'[drill] could not remove {root}', file=sys.stderr, flush=True)
    return code


def shutil_rmtree(path):
    import shutil
    shutil.rmtree(path, ignore_errors=True)


if __name__ == '__main__':
    sys.exit(main())
