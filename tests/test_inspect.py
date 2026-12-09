"""Regression tests for the independent read-only inspection entry.

Covers the four required regression families:

* concurrency: independent inspector processes reading while the writer and a
  normal client run, with pin registry accounting;
* abnormal exit: writer SIGKILL at WAL-partial and after publish, inspector
  crossing the restart, inspector SIGKILL with stale-pin reaping;
* space reclamation: pins retain compacted blocks for live views and normal
  maintenance releases them after graceful close or SIGKILL;
* committed-data corruption: unverifiable state fails loudly, the scene is
  preserved and missing data is never served as an empty page.

The exact 4,096-point online scenario (seed 20261208, seq 32 view, 47-row
first page, SIGSTOP stability across retention/checkpoint/compaction, seq 34
second view) is exercised through the same drill implementation shipped in
``tools/verify_inspection.py``.
"""
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import threading
import unittest
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / 'tests'), str(ROOT / 'tools')]

from support import (  # noqa: E402
    InspectorProcess, Service, drill_workload, hash_managed, put, delete,
    rpc, task, wait_until, PYTHON,
)
from temporal_chunk_store import Inspector, InspectionError, Store  # noqa: E402
from temporal_chunk_store.format import read_document  # noqa: E402
import verify_inspection as drill  # noqa: E402

LOW = -(1 << 63)


def paginate(insp, **query):
    rows, token = [], None
    while True:
        page = insp.scan(limit=query.pop('limit', 256), next=token, **query)
        assert page.get('ok'), page
        rows.extend(page['rows'])
        token = page['next']
        if token is None:
            return rows


def wait_store_task(store, identifier):
    deadline = __import__('time').monotonic() + 10
    while __import__('time').monotonic() < deadline:
        entry = store.status(task=identifier)['task']
        if entry and entry['id'] == identifier:
            assert entry['state'] == 'done', entry
            return entry
        __import__('time').sleep(0.01)
    raise TimeoutError('store task deadline')


class InspectorLibraryTests(unittest.TestCase):
    def test_snapshot_scan_matches_writer_and_pagination_cursors(self):
        workload = drill_workload()
        with TemporaryDirectory() as tmp:
            directory = Path(tmp) / 'db'
            with Store(directory) as store:
                for index, batch in enumerate(workload['batches'][:4]):
                    reply = store.write(index, batch)
                    self.assertEqual(reply['seq'], index + 1)
                tid = store.submit('checkpoint')['task']
                wait_store_task(store, tid)
                status = store.status()
                self.assertEqual(status['seq'], 4)
                self.assertEqual(status['inspect_pins'], 0)

            # The writer process is gone; the library inspector opens the dir.
            inspector = Inspector(directory)
            view = inspector.open_view()
            self.assertEqual((view.seq, view.retention), (4, LOW))
            page1, more = view.scan(channels=['c0'], limit=47)
            self.assertEqual(len(page1), 47)
            self.assertTrue(more)
            self.assertEqual(page1, workload['c0_original'][:47])
            page2, more2 = view.scan(channels=['c0'], limit=47,
                                     after=tuple(page1[-1][:2]))
            self.assertEqual(page2[0], workload['c0_original'][47])
            self.assertTrue(more2)
            full = page1 + page2
            after = tuple(page2[-1][:2])
            while True:
                rows, more = view.scan(channels=['c0'], limit=47, after=after)
                full.extend(rows)
                if not more:
                    break
                after = tuple(rows[-1][:2])
            self.assertEqual(full, workload['c0_original'][:512])
            self.assertTrue((directory / 'readers').glob('pin-*.json'))
            view.close()
            self.assertFalse(list((directory / 'readers').glob('pin-*.json')))
            inspector.close()

    def test_uncommitted_tail_ignored_and_wal_never_truncated(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp) / 'db'
            with Store(directory) as store:
                store.write(0, [put('c0', 0, 42)])
                wal = next(directory.glob('wal-*'))
                published_end = read_document(directory / 'CURRENT', b'TCP1')['end']
            original_wal = wal.read_bytes()
            # A complete but unpublished frame for seq 2 plus a torn tail.
            from temporal_chunk_store.format import document
            tail = document(b'TCW1', [2, 'write', [put('c0', 1, 7)]])
            wal.write_bytes(original_wal + tail + b'\x00\x01torn')
            tampered_size = wal.stat().st_size
            before = hash_managed(directory)

            inspector = Inspector(directory)
            view = inspector.open_view()
            self.assertEqual(view.seq, 1)
            self.assertEqual(view.retention, LOW)
            rows, _ = view.scan(channels=['c0'])
            self.assertEqual(rows, [['c0', 0, 42]])
            view.close()
            inspector.close()

            after = hash_managed(directory)
            self.assertEqual(before, after)
            self.assertEqual(wal.stat().st_size, tampered_size,
                             'inspector must not truncate or rewrite the WAL')


class OnlineScenarioRegression(unittest.TestCase):
    def test_exact_online_drill_scenario(self):
        with TemporaryDirectory(prefix='tcs-test-drill-') as tmp:
            root = Path(tmp)
            result = drill.main_drill(root, 'unittest-run', drill_workload())
            self.assertTrue(result['order_ok'], result)
            checks = result['checks']
            self.assertTrue(checks['hash_unchanged_by_inspector'])
            self.assertTrue(checks['pin_created'])
            self.assertEqual(checks['old_view_concat_exact']['rows'], 512)
            self.assertEqual(checks['old_view_concat_exact']['sha256'],
                             'd20049623d9ead5ceab8db24ca48d28271ba12e91d332650845b023c0c3f5462')
            self.assertEqual(checks['new_view_seq34_floor0']['rows'], 255)
            self.assertEqual(checks['current_seq34_c0']['value_t1'], 700)
            self.assertFalse(checks['current_seq34_c0']['t2_present'])
            self.assertIn('orphan_block_reclaimed_by_name', checks)
            self.assertFalse((root / 'unittest-run' / 'db' / checks[
                'orphan_block_reclaimed_by_name']).exists())


class SigkillReplayRegression(unittest.TestCase):
    def test_writer_sigkill_at_both_barriers_then_cross_restart_paging(self):
        events = drill.Events()
        with TemporaryDirectory(prefix='tcs-test-kill-') as tmp:
            root = Path(tmp)
            for point, expected_seq in (('wal_partial', 32), ('write_published', 33)):
                with self.subTest(point=point):
                    result = drill.kill_replay(root, point, drill_workload(), events)
                    self.assertEqual(result['checks']['seq'], expected_seq)
                    self.assertTrue(result['checks']['hash_unchanged'])
                    self.assertEqual(result['checks']['old_view_c0_exact']['rows'],
                                     512 if expected_seq == 32 else 511)
                    current = result['checks']['current_after_restart']
                    self.assertEqual(current['seq'], expected_seq + 1)
                    self.assertEqual(current['retention'], LOW)
                    self.assertEqual(current['c7_rows'], 514)


class ReclamationRegression(unittest.TestCase):
    def test_inspector_close_and_sigkill_both_release_pinned_space(self):
        events = drill.Events()
        with TemporaryDirectory(prefix='tcs-test-reclaim-') as tmp:
            root = Path(tmp)
            for mode in ('close', 'sigkill'):
                with self.subTest(mode=mode):
                    result = drill.reclaim_case(root, mode, events)
                    self.assertTrue(result['checks']['neg_block_reclaimed'])
                    self.assertGreaterEqual(result['checks']['reclaimed_delta'], 1)
                    self.assertEqual(result['checks']['current_c0'],
                                     [['c0', 0, 3], ['c0', 5, 7]])


class ConcurrencyRegression(unittest.TestCase):
    def test_two_inspectors_concurrent_with_writer_and_client(self):
        workload = drill_workload()
        with TemporaryDirectory(prefix='tcs-test-conc-') as tmp:
            directory = Path(tmp) / 'db'
            with Service(directory) as service, service.connect() as cli:
                for index, batch in enumerate(workload['batches'][:8]):
                    rpc(cli, 'write', expect=index, items=batch)
                task(cli, 'checkpoint')
                old_seq = rpc(cli, 'status')['seq']
                self.assertEqual(old_seq, 8)

                a = InspectorProcess(directory)
                b = InspectorProcess(directory)
                try:
                    self.assertEqual((a.seq, a.retention), (8, LOW))
                    self.assertEqual((b.seq, b.retention), (8, LOW))
                    status = rpc(cli, 'status')
                    self.assertEqual(status['inspect_pins'], 2)
                    self.assertGreaterEqual(status['pinned_blocks'], 1)

                    # The first four 128-point batches contain all of c0
                    # (times -256..255); batches 4–7 hold c1.
                    c0_expected = workload['c0_original']
                    rows_a = paginate(a, channels=['c0'])
                    rows_b = paginate(b, channels=['c0'])
                    self.assertEqual(rows_a, c0_expected)
                    self.assertEqual(rows_b, c0_expected)
                    # Scan responses carry the view identity.
                    page = a.scan(channels=['c0'], limit=47)
                    self.assertEqual((page['seq'], page['retention']), (8, LOW))

                    # Writer keeps committing while both views are pinned.
                    rpc(cli, 'write', expect=8, items=[put('c9', 0, 1), put('c9', 1, 2)])
                    task(cli, 'checkpoint')
                    self.assertEqual(rpc(cli, 'status')['seq'], 9)
                    # Old views are unaffected by the new commit/checkpoint.
                    self.assertEqual(paginate(a, channels=['c0']), c0_expected)
                    self.assertEqual(paginate(b, channels=['c0']), c0_expected)
                    # A fresh inspector sees the new channel.
                    fresh = InspectorProcess(directory)
                    try:
                        self.assertEqual(fresh.seq, 9)
                        self.assertEqual(paginate(fresh, channels=['c9']),
                                         [['c9', 0, 1], ['c9', 1, 2]])
                        fresh.close_view()
                        fresh.finish(expected=0)
                    finally:
                        if fresh.child.returncode is None:
                            fresh.kill()
                finally:
                    for insp in (a, b):
                        if insp.child.returncode is None:
                            try:
                                insp.close_view()
                            except Exception:
                                insp.kill()
                            insp.finish(expected=0)
                wait_until(lambda: rpc(cli, 'status')['inspect_pins'] == 0, deadline=10)


class CorruptionRegression(unittest.TestCase):
    def test_service_scan_failure_unwinds_reader_accounting(self):
        """A block I/O error during a service scan must not mask itself or leak refs."""
        with TemporaryDirectory(prefix='tcs-test-scan-err-') as tmp:
            directory = Path(tmp) / 'db'
            store = Store(directory)
            try:
                store.write(0, [put('a', -1, 1), put('a', 1, 2)])
                wait_store_task(store, store.submit('checkpoint')['task'])
                view = store.open_view()
                next(directory.glob('block-*')).unlink()
                with self.assertRaises(OSError):
                    store.scan(view, channels=['a'])
                self.assertNotIn(view, store.readers)
                store.close_view(view)
            finally:
                store.close()

    def _seed(self, directory):
        with Service(directory) as service, service.connect() as cli:
            rpc(cli, 'write', expect=0, items=[put('a', 1, 9)])
            task(cli, 'checkpoint')
            rpc(cli, 'write', expect=1, items=[put('a', 2, 2)])
            rpc(cli, 'write', expect=2, items=[put('a', 3, 3)])
        return service

    def test_corrupt_committed_state_fails_loudly_and_preserves_scene(self):
        for kind in ('wal', 'block', 'metadata', 'missing'):
            with self.subTest(kind=kind), TemporaryDirectory(prefix='tcs-test-corr-') as tmp:
                directory = Path(tmp) / 'db'
                self._seed(directory)
                if kind == 'wal':
                    path = next(directory.glob('wal-*'))
                    data = bytearray(path.read_bytes())
                    data[len(data) // 2] ^= 1
                    path.write_bytes(bytes(data) + b'uncommitted tail')
                elif kind == 'block':
                    path = next(directory.glob('block-*'))
                    path.write_bytes(path.read_bytes()[:-1])
                elif kind == 'metadata':
                    (directory / 'CURRENT').write_bytes(b'torn')
                else:
                    (directory / 'CURRENT').unlink()

                before = hash_managed(directory)
                with self.assertRaises(InspectionError):
                    Inspector(directory).open_view()

                proc = subprocess.run(
                    [sys.executable, '-B', '-m', 'temporal_chunk_store', 'inspect',
                     '--dir', str(directory), '--once'],
                    cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    timeout=60)
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                record = json.loads(proc.stdout.strip().splitlines()[-1])
                self.assertFalse(record['ok'])
                self.assertEqual(record['error'], 'corruption')
                self.assertTrue(record['message'])
                after = hash_managed(directory)
                self.assertEqual(before, after, 'inspection altered the corrupted scene')
                self.assertFalse(list((directory / 'readers').glob('pin-*.json')))

    def test_missing_block_during_scan_is_error_not_empty_page(self):
        with TemporaryDirectory(prefix='tcs-test-missing-') as tmp:
            directory = Path(tmp) / 'db'
            with Service(directory) as service, service.connect() as cli:
                rpc(cli, 'write', expect=0, items=[put('a', -1, 1), put('a', 1, 2)])
                task(cli, 'checkpoint')
            insp = InspectorProcess(directory)
            try:
                self.assertEqual(paginate(insp, channels=['a']),
                                 [['a', -1, 1], ['a', 1, 2]])
                block = next(directory.glob('block-*'))
                block.unlink()  # external tampering after the view is open
                page = insp.scan(channels=['a'])
                self.assertFalse(page.get('ok'), page)
                self.assertEqual(page['error'], 'corruption')
            finally:
                insp.kill()

    def test_baseline_commit_directory_opens_with_new_inspector(self):
        git = shutil.which('git')
        if not git or not (ROOT / '.git').exists():
            self.skipTest('git repository unavailable')
        seed_script = (
            "import sys, random, time\n"
            "src, db = sys.argv[1], sys.argv[2]\n"
            "sys.path.insert(0, src)\n"
            "from temporal_chunk_store.store import Store\n"
            "rng = random.Random(20261208)\n"
            "vals = [rng.randrange(-(1 << 63), 1 << 63) for _ in range(4096)]\n"
            "flat = []\n"
            "for ci in range(8):\n"
            "    ch = f'c{ci}'\n"
            "    for t in range(-256, 256):\n"
            "        flat.append(dict(op='put', channel=ch, time=t,\n"
            "                          value=vals[ci * 512 + (t + 256)]))\n"
            "store = Store(db)\n"
            "try:\n"
            "    for i in range(0, 4096, 128):\n"
            "        reply = store.write(i // 128, flat[i:i + 128])\n"
            "        assert reply['seq'] == i // 128 + 1\n"
            "    task_id = store.submit('checkpoint')['task']\n"
            "    deadline = time.monotonic() + 30\n"
            "    while time.monotonic() < deadline:\n"
            "        entry = store.status(task=task_id)['task']\n"
            "        if entry and entry['id'] == task_id and entry['state'] == 'done':\n"
            "            break\n"
            "        time.sleep(0.01)\n"
            "    assert store.status()['seq'] == 32\n"
            "finally:\n"
            "    store.close()\n"
        )
        with TemporaryDirectory(prefix='tcs-test-baseline-') as tmp:
            tmp = Path(tmp)
            wt = tmp / 'baseline-src'
            seed = tmp / 'seed-db'
            script = tmp / 'seed_baseline.py'
            script.write_text(seed_script)
            archive = subprocess.run(
                [git, 'archive', '--format=tar', 'ed335b6', 'temporal_chunk_store'],
                cwd=str(ROOT), stdout=subprocess.PIPE, check=True)
            wt.mkdir()
            subprocess.run(['tar', '-x', '-C', str(wt)], input=archive.stdout, check=True)
            seeded = subprocess.run([sys.executable, '-B', str(script), str(wt), str(seed)],
                                    cwd=str(tmp), stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, timeout=120)
            self.assertEqual(seeded.returncode, 0, seeded.stderr.decode())
            workload = drill_workload()
            insp = InspectorProcess(seed)
            try:
                self.assertEqual((insp.seq, insp.retention), (32, LOW))
                page = insp.scan(channels=['c0'], limit=47)
                self.assertEqual(len(page['rows']), 47)
                self.assertEqual(page['rows'], workload['c0_original'][:47])
                insp.close_view()
                insp.finish(expected=0)
            finally:
                if insp.child.returncode is None:
                    insp.kill()


if __name__ == '__main__':
    unittest.main()
