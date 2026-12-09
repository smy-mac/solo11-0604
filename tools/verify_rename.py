#!/usr/bin/env python3
"""Online rename drill: one warmup and three measured rounds.

Each round uses a fresh data directory, one writer and two reader connections,
and the fixed seed-20261208 preload. The schedule lives in rename_scenario.
Every round records the ordered event list, the scans answered while the
checkpoint is paused (all before release), and the managed-file budgets.
"""
import json
from pathlib import Path
import platform
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests'), str(ROOT / 'tools')]

from support import RemoteClient, Service, rpc
from rename_scenario import (BLOCK_LIMIT, DISK_LIMIT, WAL_LIMIT, budget_ok,
                             build_oracle, finish_scenario, preload_and_batch,
                             run_scenario)

RESOURCE_LIMITS = dict(cpus=2, memory_mib=2048, pids=128)


def cgroup_limits():
    values = {}
    for key, name in [('cpu.max', 'cpu.max'), ('memory.max', 'memory.max'), ('pids.max', 'pids.max')]:
        try:
            values[name] = (Path('/sys/fs/cgroup') / name).read_text().strip()
        except OSError:
            values[name] = 'unknown'
    return values


def one_round(directory, marker, preload, first_batch, model):
    started = time.monotonic()
    with Service(directory, 'checkpoint_built', marker) as service:
        with RemoteClient(service) as writer, RemoteClient(service) as old, \
                RemoteClient(service) as reader:
            record, old_view, paused_view, fresh, job = run_scenario(
                writer, reader, old, model, preload, first_batch, marker=marker)
            paused_status = rpc(writer, 'status')
            paused_ok, paused_measures = budget_ok(directory, paused_status)
            summary = finish_scenario(
                writer, reader, old, model, preload, old_view, paused_view,
                fresh, marker=marker, paused_job=job)
            final_status = rpc(writer, 'status')
            final_ok, final_measures = budget_ok(directory, final_status)
    assert paused_ok and final_ok, (paused_measures, final_measures)
    return dict(
        duration_seconds=time.monotonic() - started,
        events=record['events'],
        paused_scans=record['paused_scans'],
        budgets=dict(paused=paused_measures, final=final_measures,
                     limits=dict(managed_bytes=DISK_LIMIT, blocks=BLOCK_LIMIT,
                                 wal_bytes=WAL_LIMIT)),
        result=summary,
        final_seq=final_status['seq'],
        rss_kib=service.rss,
        pid=service.pid,
    )


def main():
    preload, first_batch = preload_and_batch()
    report = dict(kind='rename-drill-v1', seed=20261208,
                  resource_target=RESOURCE_LIMITS, cgroup=cgroup_limits(),
                  connections='one writer, two readers', rounds=[])
    try:
        with tempfile.TemporaryDirectory(prefix='rename-drill-') as tmp:
            for index in range(4):
                root = Path(tmp) / f'round-{index}'
                root.mkdir()
                directory, marker = root / 'db', root / 'marker'
                model = build_oracle(preload, first_batch)
                result = one_round(directory, marker, preload, first_batch, model)
                result['warmup'] = index == 0
                report['rounds'].append(result)
        measured = report['rounds'][1:]
        assert all(r['final_seq'] == 35 for r in measured)
        # All rename/write/scan events required while paused were answered
        # before the barrier was released (ordering enforced in run_scenario).
        required = {'rename', 'ordinary_batch', 'old_view_second_page'}
        for rnd in measured:
            assert required.issubset(set(rnd['events'])), rnd['events']
            assert len(rnd['paused_scans']) == 2
            for phase in rnd['budgets'].values():
                if isinstance(phase, dict) and 'managed_bytes' in phase:
                    assert phase['managed_bytes'] <= DISK_LIMIT
                    assert phase['blocks'] <= BLOCK_LIMIT
                    assert phase['wal_bytes'] <= WAL_LIMIT
        report['ok'] = True
    except BaseException:
        report['ok'] = False
        report['error'] = traceback.format_exc()
    # Single-line final record so interleaved child-process logs do not split
    # the report for automated consumers (same convention as verify_baseline).
    print(json.dumps(report, separators=(',', ':')))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    sys.exit(main())
