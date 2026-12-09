"""Channel rename regression: semantics, paused-checkpoint concurrency, budgets and SIGKILL recovery."""
import json
from pathlib import Path
import signal
from tempfile import TemporaryDirectory
import time
import unittest

from support import (RemoteClient, Service, delete, digest, put, rpc, scan,
                     task, wait_until)
from rename_scenario import (BLOCK_LIMIT, DISK_LIMIT, WAL_LIMIT, RenameOracle,
                             budget_ok, build_oracle, finish_scenario,
                             preload_and_batch, run_scenario)


def seed_model():
    preload, first_batch = preload_and_batch()
    model = build_oracle(preload, first_batch)
    return preload, first_batch, model


class RenameSemanticsTests(unittest.TestCase):
    def test_rejections_leave_state_untouched(self):
        with TemporaryDirectory() as tmp, Service(tmp) as service, service.connect() as cli:
            rpc(cli, 'write', expect=0, items=[put('c0', 0, 1), put('c1', 0, 2)])
            rpc(cli, 'write', expect=1, items=[delete('c1', 0)])
            baseline = rpc(cli, 'status')
            # Source not registered.
            reply = cli.request(dict(op='rename', expect=2, **{'from': 'ghost', 'to': 'z'}))
            self.assertEqual((reply['ok'], reply['error']), (False, 'invalid'))
            # Target already registered (even if it has no visible samples).
            reply = cli.request(dict(op='rename', expect=2, **{'from': 'c0', 'to': 'c1'}))
            self.assertEqual((reply['ok'], reply['error']), (False, 'invalid'))
            # Illegal names.
            for source, target in (('c0', 'bad/name'), ('c0', ''), ('é', 'z'), ('c0', 'x' * 49)):
                reply = cli.request(dict(op='rename', expect=2, **{'from': source, 'to': target}))
                self.assertFalse(reply['ok'], (source, target, reply))
                self.assertEqual(reply['error'], 'invalid')
            # Stale expected sequence.
            reply = cli.request(dict(op='rename', expect=99, **{'from': 'c0', 'to': 'z'}))
            self.assertEqual((reply['ok'], reply['error']), (False, 'conflict'))
            after = rpc(cli, 'status')
            self.assertEqual((after['seq'], after['wal_bytes'], after['blocks']),
                             (baseline['seq'], baseline['wal_bytes'], baseline['blocks']))
            view = rpc(cli, 'open_view')
            self.assertEqual(scan(cli, view, channels=['c0']), [['c0', 0, 1]])
            self.assertEqual(scan(cli, view, channels=['c1']), [])

    def test_rename_splits_incarnations_independently(self):
        with TemporaryDirectory() as tmp, Service(tmp) as service, service.connect() as cli:
            rpc(cli, 'write', expect=0, items=[put('c0', t, t + 1) for t in range(4)])
            old = rpc(cli, 'open_view')
            first = rpc(cli, 'scan', view=old['view'], limit=2, channels=['c0'])
            self.assertEqual(first['rows'], [['c0', 0, 1], ['c0', 1, 2]])
            self.assertEqual(rpc(cli, 'rename', expect=1, **{'from': 'c0', 'to': 'z'})['seq'], 2)
            # Same timestamps under the two names update and delete independently.
            rpc(cli, 'write', expect=2, items=[put('c0', 1, 900001), delete('z', 2)])
            new = rpc(cli, 'open_view')
            self.assertEqual(scan(cli, new, channels=['z']),
                             [['z', 0, 1], ['z', 1, 2], ['z', 3, 4]])
            self.assertEqual(scan(cli, new, channels=['c0']), [['c0', 1, 900001]])
            # The already-open view keeps its name, content, order and token.
            cont = rpc(cli, 'scan', view=old['view'], limit=2, channels=['c0'], next=first['next'])
            self.assertEqual(cont['rows'], [['c0', 2, 3], ['c0', 3, 4]])
            task(cli, 'checkpoint')
            task(cli, 'compact', partition=['z', 0])
            task(cli, 'compact', partition=['c0', 0])
            self.assertEqual(scan(cli, new, channels=['z']),
                             [['z', 0, 1], ['z', 1, 2], ['z', 3, 4]])
            self.assertEqual(scan(cli, new, channels=['c0']), [['c0', 1, 900001]])
            self.assertEqual(rpc(cli, 'status')['seq'], 3)


    def test_channel_budget_and_name_format_survive_renames(self):
        with TemporaryDirectory() as tmp, Service(tmp) as service, service.connect() as cli:
            names = [f'n{i:02d}' for i in range(64)]
            rpc(cli, 'write', expect=0, items=[put(n, 0, 1) for n in names])
            self.assertEqual(rpc(cli, 'status')['seq'], 1)
            # A 65th distinct name is rejected even while renames are possible.
            reply = cli.request(dict(op='write', expect=1, items=[put('extra', 0, 1)]))
            self.assertEqual((reply['ok'], reply['error']), (False, 'capacity'))
            # Renaming within the 64 frees the old name; reuse keeps 64 names.
            # (The rejected write above did not consume a sequence number.)
            self.assertTrue(rpc(cli, 'rename', expect=1, **{'from': 'n00', 'to': 'z'})['ok'])
            rpc(cli, 'write', expect=2, items=[put('n00', 0, 2)])
            view = rpc(cli, 'open_view')
            self.assertEqual(scan(cli, view, channels=['z']), [['z', 0, 1]])
            self.assertEqual(scan(cli, view, channels=['n00']), [['n00', 0, 2]])
            # Legal boundary names accepted; illegal ones rejected.
            self.assertTrue(rpc(cli, 'rename', expect=3, **{'from': 'n01', 'to': 'a-b_c'})['ok'])
            for target in ('a/b', 'a b', '', 'x' * 49, 'a.b'):
                reply = cli.request(dict(op='rename', expect=4, **{'from': 'n02', 'to': target}))
                self.assertEqual((reply['ok'], reply['error']), (False, 'invalid'), target)
            self.assertEqual(rpc(cli, 'status')['seq'], 4)

    def test_same_timestamp_updates_and_deletes_independently(self):
        with TemporaryDirectory() as tmp:
            with Service(tmp) as service, service.connect() as cli:
                rpc(cli, 'write', expect=0, items=[put('c0', 7, 11), put('c0', 8, 12)])
                rpc(cli, 'rename', expect=1, **{'from': 'c0', 'to': 'z'})
                # Two incarnations share timestamps 7 and 8 without interfering.
                rpc(cli, 'write', expect=2, items=[put('c0', 7, 21), delete('c0', 8)])
                rpc(cli, 'write', expect=3, items=[delete('z', 7), put('z', 8, 99)])
                view = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, view, channels=['z']), [['z', 8, 99]])
                self.assertEqual(scan(cli, view, channels=['c0']), [['c0', 7, 21]])
            # Restart preserves both independent incarnations.
            with Service(tmp) as service, service.connect() as cli:
                view = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, view, channels=['z']), [['z', 8, 99]])
                self.assertEqual(scan(cli, view, channels=['c0']), [['c0', 7, 21]])

class RenameScenarioTests(unittest.TestCase):
    def test_full_schedule_with_paused_checkpoint_and_budgets(self):
        preload, first_batch, model = seed_model()
        with TemporaryDirectory() as tmp:
            directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
            with Service(directory, 'checkpoint_built', marker) as service:
                with RemoteClient(service) as writer, RemoteClient(service) as old, \
                        RemoteClient(service) as reader:
                    record, old_view, paused_view, fresh, job = run_scenario(
                        writer, reader, old, model, preload, first_batch, marker=marker)
                    mid = rpc(writer, 'status')
                    ok, measures = budget_ok(directory, mid)
                    self.assertTrue(ok, measures)
                    summary = finish_scenario(
                        writer, reader, old, model, preload, old_view, paused_view,
                        fresh, marker=marker, paused_job=job, directory=directory)
                    final = rpc(writer, 'status')
                    ok, measures = budget_ok(directory, final)
                    self.assertTrue(ok, measures)
                    self.assertEqual(final['seq'], 35)
                    self.assertEqual(summary['drained_points'], 4096)
            with Service(directory) as service, service.connect() as cli:
                view = rpc(cli, 'open_view')
                self.assertEqual((view['seq'], view['retention']), (35, model._floor(35)))
                self.assertEqual(scan(cli, view), model.all_visible(35))


class RenameCrashTests(unittest.TestCase):
    def _crash_drill(self, point, durable):
        preload, first_batch, model = seed_model()
        with TemporaryDirectory() as tmp:
            directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
            with Service(directory) as service, service.connect() as cli:
                for offset in range(0, len(preload), 128):
                    rpc(cli, 'write', expect=offset // 128, items=preload[offset:offset + 128])
                task(cli, 'checkpoint')
                rpc(cli, 'write', expect=32, items=first_batch)
                self.assertEqual(rpc(cli, 'status')['seq'], 33)
            service = Service(directory, point, marker)
            try:
                with service.connect() as cli:
                    from temporal_chunk_store.protocol import send
                    send(cli.socket, dict(op='rename', expect=33, **{'from': 'c0', 'to': 'z'}))
                    wait_until(marker.exists)
                    service.finish(signal.SIGKILL, -signal.SIGKILL)
            finally:
                if service.child.returncode is None:
                    service.finish(signal.SIGKILL, -signal.SIGKILL)
            with Service(directory) as service, service.connect() as cli:
                status = rpc(cli, 'status')
                if durable:
                    self.assertEqual(status['seq'], 34)
                    model.rename('c0', 'z')
                    view = rpc(cli, 'open_view')
                    self.assertEqual(scan(cli, view, channels=['z']), model.visible(34, 'z'))
                    self.assertEqual(scan(cli, view, channels=['c0']), [])
                    # Retrying the same rename with the old expectation conflicts.
                    reply = cli.request(dict(op='rename', expect=33,
                                             **{'from': 'c0', 'to': 'z'}))
                    self.assertEqual((reply['ok'], reply['error']), (False, 'conflict'))
                else:
                    self.assertEqual(status['seq'], 33)
                    view = rpc(cli, 'open_view')
                    self.assertEqual(scan(cli, view, channels=['c0']), model.visible(33, 'c0'))
                    self.assertEqual(scan(cli, view, channels=['z']), [])
                    # Reissue with the original expected sequence and it takes seq 34.
                    self.assertEqual(
                        rpc(cli, 'rename', expect=33, **{'from': 'c0', 'to': 'z'})['seq'], 34)
                    model.rename('c0', 'z')
                ordinary = [put('c0', 1, 900001), delete('z', 2)]
                self.assertEqual(rpc(cli, 'write', expect=34, items=ordinary)['seq'], 35)
                model.write(ordinary)
                task(cli, 'checkpoint')
                compact = task(cli, 'compact', partition=['z', 0])
                self.assertTrue(compact['changed'])
                floor = rpc(cli, 'status')['retention']
            with Service(directory) as service, service.connect() as cli:
                view = rpc(cli, 'open_view')
                status = rpc(cli, 'status')
                self.assertEqual(status['seq'], 35)
                self.assertEqual(status['retention'], floor)
                self.assertEqual(scan(cli, view), model.all_visible(35))
                self.assertEqual(scan(cli, view, channels=['z']), model.visible(35, 'z'))
                self.assertEqual(scan(cli, view, channels=['c0']), model.visible(35, 'c0'))

    def test_sigkill_before_rename_is_durable(self):
        self._crash_drill('rename_durable', durable=False)

    def test_sigkill_after_rename_durable_before_response(self):
        self._crash_drill('rename_published', durable=True)


if __name__ == '__main__':
    unittest.main()
