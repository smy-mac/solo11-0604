"""Offline regression for revocable write batches and point-wise rollback.

Covers:
* marking an ordinary write batch revocable (same in-batch last-wins semantics);
* at-most-one pending rollback per directory and explicit duplicate-mark rejection;
* rollback validation (stale ``expect`` -> conflict, missing/wrong batch ->
  no_rollback) with no sequence/sample/eligibility mutation;
* the exact restore rule (pre-image, absent points, later puts/deletes and
  same-value rewrites count as touches, retention floor, zero-restore commit);
* atomic view visibility and old-view pinning;
* the canonical 20261208 five-hundred-twelve-point drill with a controlled
  checkpoint-build pause and seq 9/10 ordering;
* SIGKILL before rollback persistence and after publication/before reply,
  plus the final backfill / checkpoint / compact / restart continuation.
"""
import concurrent.futures
import contextlib
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from support import Service, delete, put, rpc, scan, wait_until  # noqa: E402
from temporal_chunk_store import Rejected, Store  # noqa: E402
from temporal_chunk_store.format import document, read_document  # noqa: E402
from temporal_chunk_store.rollback_scenario import (  # noqa: E402
    BACKFILL_TIME, BACKFILL_VALUE, B_FIRST_VALUE, B_SECOND_VALUE, CHANNEL,
    FLOOR, MARKED_SEQ, MARK_ITEMS, MARK_VALUE_600, OTHER_CHANNEL, SIXTH_ITEMS,
    backfill_rows_after_restart, generate_preload, new_view_rows, old_view_rows,
    preload_batches,
)

OWNED = re.compile(r'(?:block|wal|checkpoint|rollback)-[0-9a-f]{32}|publish\.tmp|CURRENT')
LOW, HIGH = -(1 << 63), (1 << 63) - 1


def wait_completion(client, task_id, deadline=30):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        entry = rpc(client, 'status', task=task_id)['task']
        if entry and entry.get('id') == task_id:
            assert entry['state'] == 'done', entry
            return entry
        time.sleep(0.01)
    raise TimeoutError('maintenance task did not complete: ' + str(task_id))


def directory_budget(directory):
    root = Path(directory)
    files = [p for p in root.iterdir() if OWNED.fullmatch(p.name)]
    return {
        'managed_bytes': sum(p.stat().st_size for p in files),
        'block_files': sum(p.name.startswith('block-') for p in files),
        'rollback_files': sum(p.name.startswith('rollback-') for p in files),
        'wal_bytes_on_disk': max((p.stat().st_size for p in root.glob('wal-*')), default=0),
    }


def canonical_setup(directory, pre):
    """Batches 1-4 + checkpoint + marked fifth + sixth + retention +
    checkpoint + compact of channel a window 0; then stop the service."""
    with Service(directory) as service, service.connect() as cli:
        expect = 0
        for batch in preload_batches(pre):
            reply = rpc(cli, 'write', expect=expect, items=batch)
            assert reply['seq'] == expect + 1
            expect = reply['seq']
        task_wait(cli, 'checkpoint')
        marked = cli.request(dict(op='write', expect=4, revocable=True, items=MARK_ITEMS))
        assert marked['ok'] and marked['seq'] == MARKED_SEQ and marked['rollback'] == MARKED_SEQ, marked
        sixth = rpc(cli, 'write', expect=MARKED_SEQ, items=SIXTH_ITEMS)
        assert sixth['seq'] == 6
        retained = rpc(cli, 'advance_retention', expect=6, time=FLOOR)
        assert retained['seq'] == 7
        task_wait(cli, 'checkpoint')
        compact = task_wait(cli, 'compact', partition=[CHANNEL, 0])
        assert compact['changed'] and compact['input_blocks'] == 2, compact
    return service


def task_wait(client, op, **kwargs):
    """Submit maintenance and wait for its completion without re-submitting."""
    reply = rpc(client, op, **kwargs)
    assert not reply.get('busy'), reply
    return wait_completion(client, reply['task'])


class RollbackStoreTests(unittest.TestCase):
    def test_mark_commits_and_persists_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / 'db'
            with Store(directory) as store:
                self.assertEqual(store.write(0, [put('a', 0, 1)])['seq'], 1)
                reply = store.write(1, [put('a', 0, 2), put('a', 1, 3)], revocable=True)
                self.assertEqual(reply, {'seq': 2, 'retention': LOW, 'rollback': 2})
                status = store.status()
                self.assertEqual(status['seq'], 2)
                self.assertEqual(status['rollback'], {'batch': 2, 'points': 2, 'later': 0})
                self.assertEqual(len(list(directory.glob('rollback-*'))), 1)
                view = store.open_view()
                rows, _ = store.scan(view)
                self.assertEqual(rows, [['a', 0, 2], ['a', 1, 3]])
                store.close_view(view)
            with Store(directory) as reopened:
                self.assertEqual(reopened.status()['rollback'],
                                 {'batch': 2, 'points': 2, 'later': 0})
                view = reopened.open_view()
                rows, _ = reopened.scan(view)
                self.assertEqual(rows, [['a', 0, 2], ['a', 1, 3]])

    def test_duplicate_mark_rejected_but_ordinary_writes_continue(self):
        with tempfile.TemporaryDirectory() as tmp:
            with Store(Path(tmp)) as store:
                store.write(0, [put('a', 0, 1)])
                store.write(1, [put('a', 0, 20)], revocable=True)
                before = store.status()
                with self.assertRaises(Rejected) as cm:
                    store.write(2, [put('b', 0, 1)], revocable=True)
                self.assertEqual(cm.exception.code, 'rollback_pending')
                after = store.status()
                self.assertEqual(after['seq'], 2)
                self.assertEqual(after['wal_bytes'], before['wal_bytes'])
                self.assertEqual(after['rollback'], {'batch': 2, 'points': 1, 'later': 0})

                # Ordinary writes and retention advances are still accepted and
                # feed the later-touch set.
                self.assertEqual(store.write(2, [put('c', 0, 9)])['seq'], 3)
                self.assertEqual(store.advance_retention(3, -100)['seq'], 4)
                self.assertEqual(store.status()['rollback']['later'], 1)
                with self.assertRaises(Rejected) as cm:
                    store.write(4, [put('d', 0, 1)], revocable=True)
                self.assertEqual(cm.exception.code, 'rollback_pending')
                self.assertEqual(store.status()['seq'], 4)

                result = store.rollback(4, 2)
                self.assertEqual(result['seq'], 5)
                self.assertEqual(result['restored'], 1)
                self.assertIsNone(store.status()['rollback'])
                view = store.open_view()
                rows, _ = store.scan(view)
                self.assertEqual([r for r in rows if r[0] == 'a'], [['a', 0, 1]])

    def test_rollback_validation_rejections_change_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            with Store(Path(tmp)) as store:
                store.write(0, [put('a', 0, 10)])
                store.write(1, [put('a', 0, 20), put('a', 1, 21)], revocable=True)
                store.write(2, [put('a', 2, 30)])
                snapshot = store.status()
                view = store.open_view()
                before_rows, _ = store.scan(view)

                for expect, batch, code in [
                    (1, 2, 'conflict'),       # stale expected current sequence
                    (3, 1, 'no_rollback'),    # batch 1 is an ordinary write
                    (3, 99, 'no_rollback'),   # no such pending batch
                ]:
                    with self.subTest(expect=expect, batch=batch):
                        with self.assertRaises(Rejected) as cm:
                            store.rollback(expect, batch)
                        self.assertEqual(cm.exception.code, code)

                status = store.status()
                self.assertEqual(status['seq'], snapshot['seq'])
                self.assertEqual(status['wal_bytes'], snapshot['wal_bytes'])
                self.assertEqual(status['rollback'], {'batch': 2, 'points': 2, 'later': 1})
                rows, _ = store.scan(view)
                self.assertEqual(rows, before_rows)

                ok = store.rollback(3, 2)
                self.assertEqual(ok['seq'], 4)
                with self.assertRaises(Rejected) as cm:
                    store.rollback(4, 2)
                self.assertEqual(cm.exception.code, 'no_rollback')
                self.assertEqual(store.status()['seq'], 4)

    def test_restore_rules_touches_retention_and_absence(self):
        with tempfile.TemporaryDirectory() as tmp:
            with Store(Path(tmp)) as store:
                store.write(0, [
                    put('a', -1, -7), put('a', 0, 100), put('a', 1, 101),
                    put('a', 2, 102), put('a', 3, 103), put('b', 5, 50),
                ])
                # Marked batch: overwrite, same-value rewrite and new points.
                store.write(1, [
                    put('a', -1, 81), put('a', 0, 200), put('a', 1, 82),
                    put('a', 2, 83), put('a', 3, 103), put('a', 4, 404),
                    put('a', 5, 505),
                ], revocable=True)
                # Later successful batch: rewrites (one same-value), a delete.
                store.write(2, [
                    put('a', 1, 111), put('a', 2, 203), put('a', 3, 103),
                    delete('a', 4),
                ])
                store.advance_retention(3, 0)
                result = store.rollback(4, 2)
                # Only a@0 (pre=100) and a@5 (pre absent -> tombstone) restore.
                self.assertEqual(result['restored'], 2)
                self.assertEqual(result['seq'], 5)
                view = store.open_view()
                rows, _ = store.scan(view)
                self.assertEqual(rows, [
                    ['a', 0, 100], ['a', 1, 111], ['a', 2, 203],
                    ['a', 3, 103], ['b', 5, 50],
                ])
                store.close_view(view)
            # Durable across a library reopen.
            with Store(Path(tmp)) as reopened:
                self.assertIsNone(reopened.status()['rollback'])
                view = reopened.open_view()
                rows, _ = reopened.scan(view)
                self.assertEqual(rows, [
                    ['a', 0, 100], ['a', 1, 111], ['a', 2, 203],
                    ['a', 3, 103], ['b', 5, 50],
                ])

    def test_zero_restore_still_consumes_sequence_and_eligibility(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with Store(directory / 'later') as store:
                store.write(0, [put('a', 0, 1)])
                store.write(1, [put('a', 0, 2)], revocable=True)
                store.write(2, [delete('a', 0)])
                result = store.rollback(3, 2)
                self.assertEqual(result, {'seq': 4, 'retention': LOW,
                                          'rollback': 2, 'restored': 0})
                self.assertIsNone(store.status()['rollback'])
                view = store.open_view()
                self.assertEqual(store.scan(view)[0], [])
                with self.assertRaises(Rejected) as cm:
                    store.rollback(4, 2)
                self.assertEqual(cm.exception.code, 'no_rollback')

            with Store(directory / 'floor') as store:
                store.write(0, [put('a', -1, -7)])
                store.write(1, [put('a', -1, 81)], revocable=True)
                store.advance_retention(2, 0)
                result = store.rollback(3, 2)
                self.assertEqual(result['restored'], 0)
                self.assertEqual(result['seq'], 4)
                self.assertIsNone(store.status()['rollback'])
                view = store.open_view()
                self.assertEqual(store.scan(view)[0], [])

    def test_old_view_keeps_content_while_new_view_sees_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            with Store(Path(tmp)) as store:
                store.write(0, [put('a', 0, 1), put('a', 1, 2)])
                old = store.open_view()
                old_before, _ = store.scan(old)
                store.write(1, [put('a', 0, 20)], revocable=True)
                store.write(2, [put('a', 1, 21)])
                store.rollback(3, 2)
                old_after, _ = store.scan(old)
                self.assertEqual(old_after, old_before)
                new = store.open_view()
                new_rows, _ = store.scan(new)
                # a@0 restored to 1; a@1 was later touched and stays 21.
                self.assertEqual(new_rows, [['a', 0, 1], ['a', 1, 21]])

    def test_old_current_schema_without_rollback_key_still_opens(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with Store(directory) as store:
                store.write(0, [put('a', 0, 1)])
            current = directory / 'CURRENT'
            state = read_document(current, b'TCP1')
            old_schema = {key: state[key] for key in
                          ('generation', 'checkpoint', 'base', 'wal', 'end', 'seq', 'floor')}
            (directory / 'publish.tmp').write_bytes(document(b'TCP1', old_schema))
            os.replace(directory / 'publish.tmp', current)
            with Store(directory) as store:
                self.assertIsNone(store.status()['rollback'])
                self.assertEqual(store.status()['seq'], 1)
                self.assertEqual(store.write(1, [put('a', 1, 2)])['seq'], 2)
                reply = store.write(2, [put('c', 0, 9)], revocable=True)
                self.assertEqual(reply['rollback'], 3)
                self.assertEqual(store.status()['rollback']['batch'], 3)


class CanonicalDrillProcessTests(unittest.TestCase):
    def test_canonical_interleaving_checkpoint_pause_and_restart(self):
        pre = generate_preload()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / 'db'
            canonical_setup(directory, pre)
            marker = root / 'barrier'
            live = Service(directory, 'checkpoint_built', marker, timeout=30)
            reader = writer = rbclient = None
            release_done = False
            try:
                reader = live.connect()
                writer = live.connect()
                rbclient = live.connect()
                old_view = rpc(reader, 'open_view')
                self.assertEqual((old_view['seq'], old_view['retention']), (7, FLOOR))

                b7 = rpc(writer, 'write', expect=7, items=[put(OTHER_CHANNEL, 0, B_FIRST_VALUE)])
                self.assertEqual(b7['seq'], 8)
                checkpoint = rpc(writer, 'checkpoint')
                task_id = checkpoint['task']
                wait_until(lambda: marker.exists(), deadline=15)
                self.assertEqual(rpc(writer, 'status')['busy'], task_id)

                milestones = {}
                t0 = time.monotonic()
                r9 = writer.request(dict(op='write', expect=8,
                                         items=[put(OTHER_CHANNEL, 0, B_SECOND_VALUE)]))
                milestones['write9'] = time.monotonic() - t0
                self.assertTrue(r9['ok'], r9)
                self.assertEqual(r9['seq'], 9)

                # A second marked batch while the fifth is still pending is
                # rejected on the wire and must not consume eligibility.
                dup = writer.request(dict(op='write', expect=9, revocable=True,
                                           items=[put('d', 0, 1)]))
                self.assertFalse(dup['ok'])
                self.assertEqual(dup['error'], 'rollback_pending', dup)
                self.assertEqual(rpc(writer, 'status')['seq'], 9)

                t0 = time.monotonic()
                r10 = rbclient.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
                milestones['rollback10'] = time.monotonic() - t0
                self.assertTrue(r10['ok'], r10)
                self.assertEqual(r10['seq'], 10)
                self.assertEqual(r10['restored'], 2)

                new_view = rpc(reader, 'open_view')
                t0 = time.monotonic()
                old_rows = scan(reader, old_view)
                milestones['old_scan'] = time.monotonic() - t0
                t0 = time.monotonic()
                new_rows = scan(reader, new_view)
                milestones['new_scan'] = time.monotonic() - t0

                self.assertEqual(old_rows, old_view_rows(pre))
                self.assertEqual(new_rows, new_view_rows(pre))
                # All four replies/scan completions happened while the
                # checkpoint build was still paused and its job still active.
                self.assertTrue(marker.exists())
                self.assertEqual(rpc(writer, 'status')['busy'], task_id)
                release_at = time.monotonic()
                marker.with_suffix('.release').touch()
                release_done = True
                entry = wait_completion(writer, task_id)
                self.assertEqual(entry['state'], 'done')
                self.assertEqual(entry['build_seq'], 8)
                self.assertTrue(entry['changed'])
                # Views remain pinned to their original snapshots after publish.
                self.assertEqual(scan(reader, old_view), old_view_rows(pre))
                self.assertEqual(scan(reader, new_view), new_view_rows(pre))
                rpc(reader, 'close_view', view=old_view['view'])
                rpc(reader, 'close_view', view=new_view['view'])

                budget = directory_budget(directory)
                status = rpc(writer, 'status')
                self.assertLessEqual(budget['managed_bytes'], 256 << 20, budget)
                self.assertLessEqual(budget['block_files'], 2048, budget)
                self.assertLessEqual(status['wal_bytes'], 8 << 20, status)
                self.assertIsNone(status['rollback'])
            finally:
                for client in (reader, writer, rbclient):
                    if client is not None:
                        try:
                            client.close()
                        except OSError:
                            pass
                if live.child.returncode is None:
                    if not release_done:
                        try:
                            marker.with_suffix('.release').touch()
                        except OSError:
                            pass
                    with contextlib.suppress(AssertionError):
                        live.finish(signal.SIGTERM, 0)

            with Service(directory) as restarted, restarted.connect() as cli:
                view = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, view), new_view_rows(pre))
                status = rpc(cli, 'status')
                self.assertEqual((status['seq'], status['retention']), (10, FLOOR))
                self.assertIsNone(status['rollback'])
                budget = directory_budget(directory)
                self.assertLessEqual(budget['managed_bytes'], 256 << 20)
                self.assertLessEqual(budget['block_files'], 2048)


class CrashRollbackTests(unittest.TestCase):
    def _crash_replay(self, mode):
        self.assertIn(mode, ('pre', 'post'))
        hook_point = 'rollback_before_publish' if mode == 'pre' else 'rollback_published'
        pre = generate_preload()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / 'db'
            canonical_setup(directory, pre)
            marker = root / 'marker'
            live = Service(directory, f'checkpoint_built,{hook_point}', marker, timeout=30)
            writer = rb = None
            try:
                writer = live.connect()
                rb = live.connect()
                self.assertEqual(rpc(writer, 'write', expect=7,
                                     items=[put(OTHER_CHANNEL, 0, B_FIRST_VALUE)])['seq'], 8)
                checkpoint = rpc(writer, 'checkpoint')
                wait_until(lambda: (root / 'checkpoint_built').exists(), deadline=15)
                r9 = writer.request(dict(op='write', expect=8,
                                         items=[put(OTHER_CHANNEL, 0, B_SECOND_VALUE)]))
                self.assertTrue(r9['ok'], r9)
                self.assertEqual(r9['seq'], 9)  # the confirmed write that must survive

                kill_marker = root / hook_point
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future = pool.submit(rb.request,
                                         dict(op='rollback', batch=MARKED_SEQ, expect=9))
                    wait_until(kill_marker.exists, deadline=15)
                    live.finish(signal.SIGKILL, -signal.SIGKILL)
                    try:
                        future.result(timeout=15)
                    except Exception:
                        pass
                for client in (writer, rb):
                    try:
                        client.close()
                    except OSError:
                        pass
            finally:
                if live.child.returncode is None:
                    live.finish(signal.SIGKILL, -signal.SIGKILL)

            with Service(directory) as restarted, restarted.connect() as cli:
                status = rpc(cli, 'status')
                if mode == 'pre':
                    self.assertEqual(status['seq'], 9)
                    self.assertEqual(status['rollback'],
                                     {'batch': MARKED_SEQ, 'points': 5, 'later': 3})
                    # The original request is still valid and can be submitted.
                    again = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
                    self.assertTrue(again['ok'], again)
                    self.assertEqual(again['seq'], 10)
                    self.assertEqual(again['restored'], 2)
                    current_seq = 10
                else:
                    self.assertEqual(status['seq'], 10)
                    self.assertIsNone(status['rollback'])
                    rejected = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=10))
                    self.assertFalse(rejected['ok'])
                    self.assertEqual(rejected['error'], 'no_rollback', rejected)
                    stale = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=9))
                    self.assertFalse(stale['ok'])
                    self.assertEqual(stale['error'], 'conflict')
                    current_seq = 10

                backfill = rpc(cli, 'write', expect=current_seq,
                               items=[put(CHANNEL, BACKFILL_TIME, BACKFILL_VALUE)])
                self.assertEqual(backfill['seq'], current_seq + 1)
                task_wait(cli, 'checkpoint')
                compact = task_wait(cli, 'compact', partition=[CHANNEL, 0])
                self.assertTrue(compact['changed'], compact)
                view = rpc(cli, 'open_view')
                a_rows = scan(cli, view, channels=[CHANNEL])
                expected_a = [row for row in backfill_rows_after_restart(pre)
                              if row[0] == CHANNEL]
                self.assertEqual(a_rows, expected_a)
                self.assertIn(['a', BACKFILL_TIME, BACKFILL_VALUE], a_rows)
                self.assertIn(['a', 0, pre[0]], a_rows)
                self.assertNotIn(['a', 600, MARK_VALUE_600], a_rows)
                self.assertEqual(rpc(cli, 'status')['seq'], 11)

            with Service(directory) as final, final.connect() as cli:
                status = rpc(cli, 'status')
                self.assertEqual(status['seq'], 11)
                self.assertIsNone(status['rollback'])
                view = rpc(cli, 'open_view')
                a_rows = scan(cli, view, channels=[CHANNEL])
                self.assertEqual(a_rows, [row for row in backfill_rows_after_restart(pre)
                                           if row[0] == CHANNEL])
                # The consumed (or never-restored-then-consumed) eligibility is
                # never revived by checkpoint/compact/restart.
                rejected = cli.request(dict(op='rollback', batch=MARKED_SEQ, expect=11))
                self.assertFalse(rejected['ok'])
                self.assertEqual(rejected['error'], 'no_rollback', rejected)
                self.assertEqual(rpc(cli, 'status')['seq'], 11)
                budget = directory_budget(directory)
                self.assertLessEqual(budget['managed_bytes'], 256 << 20)
                self.assertLessEqual(budget['block_files'], 2048)
                self.assertEqual(budget['rollback_files'], 0)

    def test_sigkill_before_rollback_persists_keeps_eligibility(self):
        self._crash_replay('pre')

    def test_sigkill_after_publish_before_reply_consumes_eligibility(self):
        self._crash_replay('post')


if __name__ == '__main__':
    unittest.main(verbosity=2)
