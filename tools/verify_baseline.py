#!/usr/bin/env python3
"""Run the offline correctness and process-level baseline."""
import ast
import concurrent.futures
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import random
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests')]
import temporal_chunk_store
from support import Oracle, PYTHON, RemoteClient, Service, delete, put, rpc, scan, task, transport

SEED = 20261208
COMMAND = ['python3', '-B', 'tools/verify_baseline.py']


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def inputs():
    rng = random.Random(SEED)
    channels = [f'c{i}' for i in range(8)]
    preload = [put(ch, window * 1024 + x, rng.randrange(-1000000, 1000000))
               for ch in channels for window in range(-4, 4) for x in range(64)]
    rng.shuffle(preload)
    stages = []
    for phase in range(8):
        batches = []
        for batch in range(4):
            # The first point is deleted then reinserted in the next batch.
            edits = [delete('c0', 0) if batch == 0 else put('c0', 0, rng.randrange(-1000, 1000))]
            for i in range(1, 32):
                ch = 'c0' if i < 12 else rng.choice(channels)
                window = 0 if i < 12 else rng.randrange(-1, 4)
                stamp = window * 1024 + (i if i < 12 else rng.randrange(96))
                edits.append(delete(ch, stamp) if i % 7 == 0 else put(ch, stamp, rng.randrange(-10000, 10000)))
            batches.append(edits)
        stages.append(dict(batches=batches, retention=-1024 if phase == 3 else None,
                           maintenance=['c0', 0] if phase in (3, 7) else None,
                           fresh=[dict(channels=['c0', f'c{i}'], start=-1100 + i, end=1100 + phase,
                                       limit=113) for i in range(1, 5)]))
    return dict(preload=preload, stages=stages, old=dict(channels=['c0'], start=-1024, end=1024, limit=47))


def workload(directory, plan):
    model = Oracle()
    observed = []
    maintenance = []
    with Service(directory) as service:
        with RemoteClient(service) as writer, RemoteClient(service) as old, RemoteClient(service) as fresh:
            preload = plan['preload']
            for offset in range(0, len(preload), 128):
                batch = preload[offset:offset + 128]
                rpc(writer, 'write', expect=len(model.events), items=batch)
                model.write(batch)
            task(writer, 'checkpoint')
            old_view = rpc(old, 'open_view')
            initial = rpc(writer, 'status')
            successes = 0
            retention_count = 0

            def read_set(client, view, queries):
                return [(view['seq'], view['retention'], query, scan(client, view, **query)) for query in queries]

            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as workers:
                start = time.monotonic()
                for phase in plan['stages']:
                    gate = threading.Barrier(2, timeout=5)

                    def old_reads():
                        gate.wait()
                        return read_set(old, old_view, [plan['old']] * 4)

                    reading = workers.submit(old_reads)
                    gate.wait()
                    for items in phase['batches']:
                        result = rpc(writer, 'write', expect=len(model.events), items=items)
                        model.write(items)
                        assert result['seq'] == len(model.events)
                        successes += 1
                    if phase['retention'] is not None:
                        rpc(writer, 'advance_retention', expect=len(model.events), time=phase['retention'])
                        model.retain(phase['retention'])
                        retention_count += 1
                    if phase['maintenance']:
                        checkpoint = task(writer, 'checkpoint')
                        compact = task(writer, 'compact', partition=phase['maintenance'])
                        assert checkpoint['changed'] and compact['changed'] and compact['input_blocks'] >= 2
                        maintenance.append(dict(checkpoint=checkpoint, compact=compact))
                    view = rpc(fresh, 'open_view')
                    assert view['seq'] == len(model.events)
                    observed.extend(read_set(fresh, view, phase['fresh']))
                    rpc(fresh, 'close_view', view=view['view'])
                    observed.extend(reading.result(timeout=10))
                duration = time.monotonic() - start
            assert successes == 32 and len(observed) == 64 and retention_count == 1
            for seq, floor, query, actual in observed:
                assert floor == max((e for e in model.events[:seq] if isinstance(e, int)), default=-(1 << 63))
                expected = model.scan(seq, **query)
                assert actual == expected, (seq, query, len(actual), len(expected))
            prior_close = rpc(writer, 'status')
            rpc(old, 'close_view', view=old_view['view'])
            final = rpc(writer, 'status')
            assert final['block_reads'] > initial['block_reads']
            assert final['reclaimed'] > prior_close['reclaimed'] and final['active_views'] == 0
            assert final['checkpoints'] - initial['checkpoints'] == 2 and final['compactions'] == 2
    assert sys.platform in ('linux', 'darwin') and service.rss > 0 and duration > 0
    return dict(duration_seconds=duration, batches=successes, scans=len(observed),
                throughput=successes / duration, peak_rss_kib=service.rss, pid=service.pid,
                retention_advances=retention_count, maintenance=maintenance,
                block_reads=final['block_reads'] - initial['block_reads'],
                reclaimed=final['reclaimed'] - initial['reclaimed'],
                reclaimed_on_last_view_close=final['reclaimed'] - prior_close['reclaimed'],
                scan_views=[dict(seq=seq, retention=floor, query=query, rows=len(rows))
                            for seq, floor, query, rows in observed])


def actual_limits():
    values = {}
    for key, name in [('cpu_quota_period', 'cpu.max'), ('memory_bytes', 'memory.max'), ('pids', 'pids.max')]:
        try:
            values[key] = (Path('/sys/fs/cgroup') / name).read_text().strip()
        except OSError:
            values[key] = 'unknown'
    return values


def test_suite(timeout):
    command = PYTHON + ['-m', 'unittest', 'discover', '-v', '-s', 'tests']
    with subprocess.Popen(command, cwd=ROOT, start_new_session=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as test:
        try:
            stdout, stderr = test.communicate(timeout=timeout)
        except BaseException:
            try:
                os.killpg(test.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = test.communicate()
            return dict(command=command, exit=test.returncode, stdout=stdout.decode(errors='replace'),
                        stderr=stderr.decode(errors='replace'), timed_out=True)
    return dict(command=command, exit=test.returncode, stdout=stdout.decode(errors='replace'),
                stderr=stderr.decode(errors='replace'))


def inspection_drill(timeout):
    """Run the independent-read-only-entry online drill (warmup + 3 runs + replays)."""
    command = PYTHON + ['tools/verify_inspection.py']
    with subprocess.Popen(command, cwd=ROOT, start_new_session=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as drill:
        try:
            stdout, stderr = drill.communicate(timeout=timeout)
        except BaseException:
            try:
                os.killpg(drill.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = drill.communicate()
            return dict(command=command, exit=drill.returncode, timed_out=True,
                        stdout=stdout.decode(errors='replace'),
                        stderr=stderr.decode(errors='replace'))
    text = stdout.decode(errors='replace')
    report = None
    for line in reversed(text.splitlines()):
        line = line.strip()
        if line.startswith('{') and '"systems-inspection-drill-v1"' in line:
            try:
                report = json.loads(line)
                break
            except ValueError:
                continue
    return dict(command=command, exit=drill.returncode, stdout=text,
                stderr=stderr.decode(errors='replace'), report=report)


def alarm(*args):
    raise TimeoutError('baseline deadline exceeded')


def main():
    plan = inputs()
    report = dict(kind='systems-baseline-v1', command=COMMAND,
                  environment=dict(machine=platform.node(), platform=sys.platform,
                                   host_platform=os.environ.get('BASELINE_HOST_PLATFORM', 'unknown'),
                                   architecture=platform.machine(), python=platform.python_version(),
                                   image=os.environ.get('BASELINE_IMAGE', 'unknown'),
                                   image_digest=os.environ.get('BASELINE_IMAGE_DIGEST', 'unknown'),
                                   resources=actual_limits(), scope='current execution environment',
                                   external_network_use='none', import_path=temporal_chunk_store.__file__,
                                   external_report_validator='unknown'),
                  workload=dict(records=len(plan['preload']), concurrency=3, warmup=1, repetitions=3,
                                seed=SEED, input_sha256=hashlib.sha256(canonical(plan)).hexdigest(),
                                stages=8, batches_per_stage=4, operations_per_batch=32,
                                full_scans_per_stage=8, channels=8),
                  checks=[], measurements=[], rounds=[],
                  rss_method='direct wait4 for each service PID; max of three measured lifetimes; Linux KiB, Darwin bytes divided by 1024')
    began = time.monotonic()
    name = 'compile and verify repository import'
    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(600)
    code = 1
    try:
        with tempfile.TemporaryDirectory(prefix='temporal-baseline-') as tmp:
            root = Path(tmp)
            if not __debug__:
                raise RuntimeError('baseline requires Python assertions to be enabled')
            assert Path(temporal_chunk_store.__file__).resolve().is_relative_to(ROOT)
            sources = sorted(p for directory in ('temporal_chunk_store', 'tests', 'tools')
                             for p in (ROOT / directory).glob('*.py'))
            for index, path in enumerate(sources):
                ast.parse(path.read_bytes(), filename=str(path), feature_version=(3, 11))
                py_compile.compile(str(path), str(root / f'{index}.pyc'), doraise=True)
            report['compiled_files'] = [str(p.relative_to(ROOT)) for p in sources]
            report['checks'].append(dict(name=name, passed=True))
            report['environment']['transport'] = transport()
            name = 'normal scans, invalid input, contention, committed corruption and SIGKILL recovery'
            report['tests'] = test_suite(120)
            assert report['tests']['exit'] == 0, 'unit/integration suite failed'
            report['checks'].append(dict(name=name, passed=True))
            for index in range(4):
                name = f'multiprocess workload {index}: oracle, checkpoint, compaction and reclamation'
                signal.alarm(min(90, max(1, int(600 - (time.monotonic() - began)))))
                result = workload(root / f'round-{index}', plan)
                report['rounds'].append(dict(warmup=index == 0, **result))
                report['checks'].append(dict(name=name, passed=True))
            name = 'independent read-only inspection drill: seq-32 snapshot, SIGSTOP stability, SIGKILL replay, pin reclamation and corruption'
            signal.alarm(min(240, max(1, int(600 - (time.monotonic() - began)))))
            drill = inspection_drill(240)
            report['inspection_drill'] = dict(
                exit=drill['exit'], timed_out=drill.get('timed_out', False),
                summary=(drill.get('report') or {}).get('checks_summary'),
                all_passed=(drill.get('report') or {}).get('all_passed'),
                elapsed=(drill.get('report') or {}).get('elapsed_seconds'),
                resource_peak=(drill.get('report') or {}).get('resource_peak'),
                error=(drill.get('report') or {}).get('error'),
                stderr_tail=drill['stderr'][-2000:])
            drill_ok = (drill['exit'] == 0 and not drill.get('timed_out')
                        and bool((drill.get('report') or {}).get('all_passed')))
            report['checks'].append(dict(name=name, passed=drill_ok))
            assert drill_ok, f'inspection drill failed: exit={drill["exit"]} ' \
                            f'error={report["inspection_drill"]["error"]} ' \
                            f'stderr={drill["stderr"][-1000:]}'
            name = 'finite performance and direct service peak RSS'
            values = report['rounds'][1:]
            throughput = statistics.median(x['throughput'] for x in values)
            peak = max(x['peak_rss_kib'] for x in values)
            assert all(math.isfinite(x) and x > 0 for x in [throughput, peak])
            report['measurements'] = [dict(name='throughput', value=throughput, unit='batches/s'),
                                      dict(name='peak_rss', value=peak, unit='KiB')]
            report['checks'].append(dict(name=name, passed=True))
            code = 0
    except BaseException:
        report['checks'].append(dict(name=name, passed=False))
        report['error'] = traceback.format_exc()
    finally:
        signal.alarm(0)
    report['elapsed_seconds'] = time.monotonic() - began
    report['report_sha256_without_this_field'] = hashlib.sha256(canonical(report)).hexdigest()
    print(json.dumps(report, allow_nan=False), flush=True)
    return code


if __name__ == '__main__':
    sys.exit(main())
