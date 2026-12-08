#!/usr/bin/env python3
"""Acceptance drill for revocable batches and rollback recovery.

Runs, in independent data directories:

1. the full offline regression suite (``unittest discover -s tests``);
2. one warmup and three formal online rounds of the exact 20261208 scenario:
   deterministic signed-64-bit preload, four 128-point batches, checkpoint,
   the marked fifth batch, sixth batch, retention 0, checkpoint + compaction
   of a/0, restart, old view, b@0=7 (seq 8), a checkpoint whose build is
   paused after completion but before publication, b@0=8 (seq 9), rollback
   of batch 5 (seq 10), and full scans of the old and new views on an
   independent reader before the pause is released. Every round records
   whether the two commit replies and both view-scan completions preceded
   the release;
3. two independent SIGKILL replays (kill before rollback publication, and
   after publication but before the reply), each followed by restart, the
   a@2 backfill, checkpoint + compact, another restart and eligibility
   checks.

The container cgroup already provides the fixed envelope named by the
exercise (2 CPU quota, 2048 MiB memory, 128 PIDs); the tool verifies and
records it and samples peaks. The last stdout line is a single
``ROLLBACK-REPORT`` JSON object; the same report is written to ``--report``.
"""
import argparse
import ast
import concurrent.futures
import contextlib
import hashlib
import json
import os
import platform
import random
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests')]

from support import Service, put, rpc, scan, wait_until  # noqa: E402
from temporal_chunk_store.rollback_scenario import (  # noqa: E402
    BACKFILL_TIME, BACKFILL_VALUE, B_FIRST_VALUE, B_SECOND_VALUE, FLOOR,
    MARKED_SEQ, SEED, backfill_rows_after_restart, generate_preload,
    new_view_rows, old_view_rows,
)
import test_rollback as tr  # noqa: E402

KIND = 'systems-rollback-v1'
RESOURCE_ENVELOPE = {'cpu_cores': 2.0, 'memory_bytes': 2048 << 20, 'pids': 128}


def log(message):
    print(f'[verify-rollback] {message}', file=sys.stderr, flush=True)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def cgroup_read(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return None


def cgroup_envelope():
    cpu_raw = cgroup_read('cpu.max')
    mem_raw = cgroup_read('memory.max')
    pids_raw = cgroup_read('pids.max')
    cpu_cores = None
    if cpu_raw and cpu_raw != 'max':
        quota, period = cpu_raw.split()
        cpu_cores = int(quota) / int(period)
    memory_bytes = int(mem_raw) if mem_raw and mem_raw != 'max' else None
    pids = int(pids_raw) if pids_raw and pids_raw != 'max' else None
    match = (cpu_cores == RESOURCE_ENVELOPE['cpu_cores']
             and memory_bytes == RESOURCE_ENVELOPE['memory_bytes']
             and pids == RESOURCE_ENVELOPE['pids'])
    return {'cpu_max': cpu_raw, 'memory_max': mem_raw, 'pids_max': pids_raw,
            'cpu_cores': cpu_cores, 'memory_bytes': memory_bytes, 'pids': pids,
            'required': RESOURCE_ENVELOPE, 'envelope_match': match,
            'transport': 'loopback TCP' if _tcp_available() else 'inherited socketpair'}


def _tcp_available():
    import socket
    try:
        with socket.socket(socket.AF_INET) as probe:
            probe.bind(('127.0.0.1', 0))
    except OSError:
        return False
    return True


class PeakSampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self._stop_event = threading.Event()
        self.max_pids = 0
        self.max_memory = 0

    def run(self):
        while not self._stop_event.wait(0.1):
            pids = cgroup_read('pids.current')
            mem = cgroup_read('memory.current')
            if pids and pids.isdigit():
                self.max_pids = max(self.max_pids, int(pids))
            if mem and mem.isdigit():
                self.max_memory = max(self.max_memory, int(mem))

    def stop(self):
        self._stop_event.set()
        self.join(timeout=2)


def run_offline_suite(timeout_seconds=300):
    command = [sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tests']
    began = time.monotonic()
    with subprocess.Popen(command, cwd=ROOT, start_new_session=True,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            stdout, stderr = proc.communicate(timeout=timeout_seconds)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            stdout, stderr = proc.communicate()
            return {'command': command, 'exit': -1, 'timed_out': True,
                    'elapsed_seconds': time.monotonic() - began,
                    'stdout_tail': stdout.decode(errors='replace')[-12000:],
                    'stderr_tail': stderr.decode(errors='replace')[-4000:]}
    text = stdout.decode(errors='replace')
    err_text = stderr.decode(errors='replace')
    combined = text + '\n' + err_text
    return {'command': command, 'exit': proc.returncode, 'timed_out': False,
            'elapsed_seconds': time.monotonic() - began,
            'stdout_tail': text[-16000:], 'stderr_tail': err_text[-4000:],
            'result_line': next((line.strip() for line in reversed(combined.splitlines())
                                 if line.strip().startswith(('OK', 'FAILED'))), '')}


def stop_service(service, sig, expected):
    with contextlib.redirect_stdout(sys.stderr):
        service.finish(sig, expected)


def scan_timed(client, view, clock0):
    rows = []
    token = None
    pages = []
    while True:
        started = time.monotonic()
        page = client.request(dict(op='scan', view=view['view'], next=token, limit=256))
        reply_at = time.monotonic() - clock0
        if not page.get('ok'):
            raise AssertionError(page)
        pages.append({'reply_offset_seconds': round(reply_at, 6), 'rows': len(page['rows']),
                      'roundtrip_seconds': round(time.monotonic() - started, 6)})
        rows.extend(page['rows'])
        token = page['next']
        if token is None:
            break
    return rows, pages, time.monotonic() - clock0


def online_round(root, label, pre):
    directory = root / label / 'db'
    directory.parent.mkdir(parents=True, exist_ok=True)
    log(f'online round {label}: canonical setup')
    with contextlib.redirect_stdout(sys.stderr):
        tr.canonical_setup(directory, pre)

    marker = root / label / 'barrier'
    live = Service(directory, 'checkpoint_built', marker, timeout=30)
    clients = []
    release_touched = False
    evidence = {'label': label, 'directory': str(directory), 'connections_peak': 3}
    try:
        reader = live.connect()
        writer = live.connect()
        rbclient = live.connect()
        clients = [reader, writer, rbclient]

        old_view = rpc(reader, 'open_view')
        assert (old_view['seq'], old_view['retention']) == (7, FLOOR), old_view
        b7 = rpc(writer, 'write', expect=7, items=[put('b', 0, B_FIRST_VALUE)])
        assert b7['seq'] == 8, b7
        checkpoint = rpc(writer, 'checkpoint')
        task_id = checkpoint['task']
        wait_until(marker.exists, deadline=15)
        assert rpc(writer, 'status')['busy'] == task_id

        clock0 = time.monotonic()
        offsets = {}
        r9 = writer.request(dict(op='write', expect=8,
                                items=[put('b', 0, B_SECOND_VALUE)]))
        offsets['write9_reply'] = time.monotonic() - clock0
        assert r9.get('ok') and r9['seq'] == 9, r9

        r10 = rbclient.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
        offsets['rollback10_reply'] = time.monotonic() - clock0
        assert r10.get('ok') and r10['seq'] == 10 and r10['restored'] == 2, r10

        new_view = rpc(reader, 'open_view')
        old_rows, old_pages, old_done = scan_timed(reader, old_view, clock0)
        offsets['old_scan_complete'] = old_done
        new_rows, new_pages, new_done = scan_timed(reader, new_view, clock0)
        offsets['new_scan_complete'] = new_done

        assert old_rows == old_view_rows(pre), 'old view mismatch'
        assert new_rows == new_view_rows(pre), 'new view mismatch'
        assert marker.exists()
        assert rpc(writer, 'status')['busy'] == task_id

        release_offset = time.monotonic() - clock0
        marker.with_suffix('.release').touch()
        release_touched = True
        entry = tr.wait_completion(writer, task_id)
        assert entry['state'] == 'done' and entry['build_seq'] == 8 and entry['changed'], entry

        assert scan(reader, old_view) == old_view_rows(pre)
        assert scan(reader, new_view) == new_view_rows(pre)
        rpc(reader, 'close_view', view=old_view['view'])
        rpc(reader, 'close_view', view=new_view['view'])

        status = rpc(writer, 'status')
        budget = tr.directory_budget(directory)
        ordering = {
            'write9_reply_before_release': offsets['write9_reply'] < release_offset,
            'rollback10_reply_before_release': offsets['rollback10_reply'] < release_offset,
            'old_scan_before_release': offsets['old_scan_complete'] < release_offset,
            'new_scan_before_release': offsets['new_scan_complete'] < release_offset,
            'release_offset_seconds': round(release_offset, 6),
            'milestone_offsets_seconds': {k: round(v, 6) for k, v in offsets.items()},
            'scan_pages': {'old_view': old_pages, 'new_view': new_pages},
        }
        ordering['all_before_release'] = all(
            ordering[k] for k in ('write9_reply_before_release',
                                 'rollback10_reply_before_release',
                                 'old_scan_before_release', 'new_scan_before_release'))
        evidence.update(
            ordering=ordering,
            commits={'b_at_0_value_7_seq': 8, 'b_at_0_value_8_seq': 9,
                     'rollback_batch_5_seq': 10, 'rollback_restored_points': r10['restored']},
            row_counts={'old_view': len(old_rows), 'new_view': len(new_rows)},
            checkpoint_completion={k: entry.get(k) for k in
                                   ('id', 'state', 'changed', 'build_seq', 'input_blocks')},
            status_after_checkpoint={k: status[k] for k in
                                     ('seq', 'retention', 'generation', 'blocks', 'wal_bytes',
                                      'managed_bytes', 'rollback', 'active_views')},
            budget=budget,
            budget_limits={'managed_bytes_max': 256 << 20, 'block_files_max': 2048,
                           'committed_wal_max': 8 << 20},
            budget_ok=(budget['managed_bytes'] <= 256 << 20
                       and budget['block_files'] <= 2048
                       and status['wal_bytes'] <= 8 << 20),
        )
    finally:
        for client in clients:
            with contextlib.suppress(OSError):
                client.close()
        if live.child.returncode is None:
            if not release_touched:
                with contextlib.suppress(OSError):
                    marker.with_suffix('.release').touch()
            stop_service(live, signal.SIGTERM, 0)

    log(f'online round {label}: restart verification')
    with contextlib.redirect_stdout(sys.stderr):
        with Service(directory) as restarted, restarted.connect() as cli:
            view = rpc(cli, 'open_view')
            rows = scan(cli, view)
            status = rpc(cli, 'status')
            assert rows == new_view_rows(pre), 'post-restart new view mismatch'
            assert (status['seq'], status['retention']) == (10, FLOOR)
            assert status['rollback'] is None
            evidence['restart_after_checkpoint'] = {
                'verified': True, 'seq': status['seq'], 'retention': status['retention'],
                'rows': len(rows), 'rollback': status['rollback']}
            evidence['budget_after_restart'] = tr.directory_budget(directory)

    evidence['passed'] = (evidence.get('ordering', {}).get('all_before_release')
                          and evidence.get('budget_ok')
                          and evidence.get('restart_after_checkpoint', {}).get('verified', False))
    log(f"online round {label}: passed={evidence['passed']} "
        f"ordering={evidence['ordering']['all_before_release']}")
    return evidence


def crash_round(root, mode, pre):
    assert mode in ('pre', 'post')
    hook_point = 'rollback_before_publish' if mode == 'pre' else 'rollback_published'
    label = f'crash-{mode}'
    directory = root / label / 'db'
    directory.parent.mkdir(parents=True, exist_ok=True)
    log(f'crash replay {mode}: canonical setup')
    with contextlib.redirect_stdout(sys.stderr):
        tr.canonical_setup(directory, pre)

    marker = root / label / 'marker'
    live = Service(directory, f'checkpoint_built,{hook_point}', marker, timeout=30)
    clients = []
    evidence = {'mode': mode, 'directory': str(directory), 'kill_hook': hook_point}
    expected_a = [row for row in backfill_rows_after_restart(pre) if row[0] == 'a']
    try:
        writer = live.connect()
        rbclient = live.connect()
        clients = [writer, rbclient]
        assert rpc(writer, 'write', expect=7,
                   items=[put('b', 0, B_FIRST_VALUE)])['seq'] == 8
        checkpoint = rpc(writer, 'checkpoint')
        wait_until(lambda: (root / label / 'checkpoint_built').exists(), deadline=15)
        r9 = writer.request(dict(op='write', expect=8,
                                 items=[put('b', 0, B_SECOND_VALUE)]))
        assert r9.get('ok') and r9['seq'] == 9, r9
        evidence['confirmed_write_seq9'] = True

        kill_marker = root / label / hook_point
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(rbclient.request,
                                 dict(op='rollback', batch=MARKED_SEQ, expect=9))
            wait_until(kill_marker.exists, deadline=15)
            stop_service(live, signal.SIGKILL, -signal.SIGKILL)
            try:
                future.result(timeout=15)
                evidence['rollback_client_outcome'] = 'reply_or_connection_closed'
            except Exception as exc:  # the killed server drops the connection
                evidence['rollback_client_outcome'] = type(exc).__name__
        for client in clients:
            with contextlib.suppress(OSError):
                client.close()
            clients = []
    finally:
        if live.child.returncode is None:
            stop_service(live, signal.SIGKILL, -signal.SIGKILL)
        for client in clients:
            with contextlib.suppress(OSError):
                client.close()

    log(f'crash replay {mode}: first restart')
    with contextlib.redirect_stdout(sys.stderr):
        with Service(directory) as restarted, restarted.connect() as cli:
            status = rpc(cli, 'status')
            evidence['first_restart'] = {'seq': status['seq'], 'rollback': status['rollback']}
            if mode == 'pre':
                assert status['seq'] == 9, status
                assert status['rollback'] == {'batch': MARKED_SEQ, 'points': 5, 'later': 3}, status
                retry = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
                assert retry.get('ok') and retry['seq'] == 10 and retry['restored'] == 2, retry
                evidence['original_request_resubmitted'] = {'ok': True, 'seq': 10,
                                                            'restored': retry['restored']}
                current_seq = 10
            else:
                assert status['seq'] == 10 and status['rollback'] is None, status
                rejected = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=10))
                assert (not rejected['ok']) and rejected['error'] == 'no_rollback', rejected
                stale = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
                assert (not stale['ok']) and stale['error'] == 'conflict', stale
                evidence['post_publish_rejection'] = {'error': rejected['error'],
                                                      'stale_error': stale['error']}
                current_seq = 10

            backfill = rpc(cli, 'write', expect=current_seq,
                           items=[put('a', BACKFILL_TIME, BACKFILL_VALUE)])
            assert backfill['seq'] == current_seq + 1, backfill
            tr.task_wait(cli, 'checkpoint')
            compact = tr.task_wait(cli, 'compact', partition=['a', 0])
            assert compact['changed'], compact
            a_rows = scan(cli, rpc(cli, 'open_view'), channels=['a'])
            assert a_rows == expected_a, 'post-backfill scan mismatch'
            assert ['a', BACKFILL_TIME, BACKFILL_VALUE] in a_rows
            evidence['continuation'] = {'backfill_seq': current_seq + 1,
                                        'checkpoint_compact_changed': compact['changed'],
                                        'backfill_visible': True}
            evidence['budget_after_maintenance'] = tr.directory_budget(directory)

    log(f'crash replay {mode}: second restart')
    with contextlib.redirect_stdout(sys.stderr):
        with Service(directory) as final, final.connect() as cli:
            status = rpc(cli, 'status')
            assert status['seq'] == 11 and status['rollback'] is None, status
            a_rows = scan(cli, rpc(cli, 'open_view'), channels=['a'])
            assert a_rows == expected_a, 'final restart scan mismatch'
            rejected = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=11))
            assert (not rejected['ok']) and rejected['error'] == 'no_rollback', rejected
            assert rpc(cli, 'status')['seq'] == 11
            evidence['final_restart'] = {
                'seq': 11, 'backfill_still_present': True,
                'rollback_eligibility_restored': False,
                'rejection_error': rejected['error'],
                'budget': tr.directory_budget(directory)}
    evidence['passed'] = True
    log(f'crash replay {mode}: passed')
    return evidence


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--root', help='independent drill data root (default: temp dir)')
    parser.add_argument('--report', default='/tmp/rollback_verification_report.json')
    parser.add_argument('--skip-suite', action='store_true')
    args = parser.parse_args()

    began = time.monotonic()
    report = {'kind': KIND, 'command': [sys.executable, '-B', 'tools/verify_rollback.py'],
              'seed': SEED, 'python': platform.python_version(),
              'platform': sys.platform, 'machine': platform.machine(),
              'checks': [], 'rounds': [], 'crash_replay': []}
    sampler = PeakSampler()
    sampler.start()
    code = 1
    try:
        sources = sorted(p for directory in ('temporal_chunk_store', 'tests', 'tools')
                         for p in (ROOT / directory).glob('*.py'))
        for path in sources:
            ast.parse(path.read_bytes(), filename=str(path), feature_version=(3, 11))
        report['compiled_files'] = [str(p.relative_to(ROOT)) for p in sources]
        report['checks'].append({'name': 'all Python sources parse', 'passed': True})

        env = cgroup_envelope()
        report['environment'] = env
        report['checks'].append({'name': 'fixed envelope 2 CPU / 2048 MiB / 128 PID',
                                 'passed': env['envelope_match'], 'detail': env})
        if not env['envelope_match']:
            raise RuntimeError(f'resource envelope mismatch: {env}')

        if not args.skip_suite:
            log('running offline regression suite')
            suite = run_offline_suite()
            report['offline_regression'] = {k: v for k, v in suite.items()
                                           if k not in ('stdout_tail', 'stderr_tail')}
            report['offline_regression']['stdout_tail'] = suite.get('stdout_tail', '')[-8000:]
            report['checks'].append({'name': 'offline regression (unittest discover)',
                                     'passed': suite['exit'] == 0,
                                     'result_line': suite.get('result_line')})
            if suite['exit'] != 0:
                raise RuntimeError('offline regression suite failed: ' + suite.get('result_line', ''))

        root = Path(args.root) if args.root else Path(tempfile.mkdtemp(prefix='rollback-drill-'))
        root.mkdir(parents=True, exist_ok=True)
        report['data_root'] = str(root)
        # One Random instance, consumed once, in timestamp order.
        pre = generate_preload(random.Random(SEED))
        report['preload_sha256'] = hashlib.sha256(canonical(
            [[t, pre[t]] for t in range(-16, 496)])).hexdigest()

        for label in ('warmup', 'run-1', 'run-2', 'run-3'):
            evidence = online_round(root, label, pre)
            report['rounds'].append(evidence)
            report['checks'].append({
                'name': f'online {label}: two commits + two view scans precede release',
                'passed': bool(evidence['passed']),
                'ordering': evidence.get('ordering', {}).get('all_before_release')})
            if not evidence['passed']:
                raise RuntimeError(f'online round {label} failed: {evidence}')

        for mode in ('pre', 'post'):
            evidence = crash_round(root, mode, pre)
            report['crash_replay'].append(evidence)
            report['checks'].append({'name': f'SIGKILL replay {mode}: durability and eligibility',
                                     'passed': bool(evidence['passed'])})

        sampler.stop()
        report['resource_peaks'] = {
            'sampled_pids_current_max': sampler.max_pids,
            'sampled_memory_current_max_bytes': sampler.max_memory,
            'cgroup_pids_peak': cgroup_read('pids.peak'),
            'cgroup_memory_peak_bytes': cgroup_read('memory.peak')}
        report['budget_summary'] = {
            'managed_bytes_limit': 256 << 20, 'block_files_limit': 2048,
            'committed_wal_limit': 8 << 20,
            'rounds': [{'label': r['label'], 'budget': r.get('budget'),
                        'status_wal_bytes': r.get('status_after_checkpoint', {}).get('wal_bytes')}
                       for r in report['rounds']],
            'crash': [{'mode': c['mode'],
                       'budget': c.get('final_restart', {}).get('budget', c.get('budget_after_maintenance'))}
                      for c in report['crash_replay']]}
        report['passed'] = all(check['passed'] for check in report['checks'])
        code = 0 if report['passed'] else 1
    except BaseException:
        report['error'] = traceback.format_exc()
        report['passed'] = False
        code = 1
    finally:
        with contextlib.suppress(Exception):
            sampler.stop()
        report['elapsed_seconds'] = round(time.monotonic() - began, 3)
        report['report_sha256_without_this_field'] = hashlib.sha256(
            canonical({k: v for k, v in report.items()
                       if k != 'report_sha256_without_this_field'})).hexdigest()
        try:
            Path(args.report).write_text(json.dumps(report, allow_nan=False, indent=2))
        except OSError:
            pass
        print('ROLLBACK-REPORT ' + json.dumps(report, allow_nan=False), flush=True)
    return code


if __name__ == '__main__':
    sys.exit(main())
