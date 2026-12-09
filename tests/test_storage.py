import concurrent.futures
import json
from pathlib import Path
import signal
import struct
from tempfile import TemporaryDirectory
import threading
import unittest
import zlib

from support import (Oracle, RemoteClient, Service, delete, digest, put, rpc, scan,
                     task, wait_until)
from temporal_chunk_store.format import decode_block

LOW, HIGH = -(1 << 63), (1 << 63) - 1


class StorageTests(unittest.TestCase):
    def test_codec_fixture_and_public_scans(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            meta = ['a', -1, 3, -2, -1, 1, 3]
            # -2 at seq 1 = -2, replacement at seq 2 is a tombstone,
            # -1 at seq 3 = 63.
            header = json.dumps(meta, separators=(',', ':')).encode()
            body = struct.pack('>H', len(header)) + header + bytes.fromhex('03010103 000200 0103017e')
            fixture = path / 'fixture'
            fixture.write_bytes(struct.pack('>4sII', b'TCB1', len(body), zlib.crc32(body)) + body)
            self.assertEqual(decode_block(fixture, meta), [(-2, 1, -2), (-2, 2, None), (-1, 3, 63)])
            fixture.unlink()
            model = Oracle()
            with Service(path) as service, service.connect() as cli:
                items = [put('z', HIGH, LOW), put('a', LOW, HIGH), put('a', -1024, 3),
                         put('a', -1025, -4), delete('a', -1024), put('a', -1024, -5)]
                rpc(cli, 'write', expect=0, items=items)
                model.write(items)
                task(cli, 'checkpoint')
                # Independently construct the exact persisted row for the
                # batch's final operation at the negative window boundary.
                expected_header = b'["a",-1,1,-1024,-1024,1,1,1]'
                expected_body = struct.pack('>H', len(expected_header)) + expected_header + bytes.fromhex('ff0f010109')
                expected_block = struct.pack('>4sII', b'TCB1', len(expected_body), zlib.crc32(expected_body)) + expected_body
                self.assertIn(expected_block, [p.read_bytes() for p in path.glob('block-*')])
                before = rpc(cli, 'status')['block_reads']
                view = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, view, channels=['a'], start=-1024, end=-1023), [['a', -1024, -5]])
                self.assertEqual(rpc(cli, 'status')['block_reads'] - before, 1)
                self.assertEqual(scan(cli, view, start=-1, end=-1), [])
                items = [delete('a', -1025), put('a', -1024, 22), put('a', 0, 0)]
                rpc(cli, 'write', expect=1, items=items)
                model.write(items)
                new = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, new, limit=1), model.scan(2))
                self.assertEqual(scan(cli, view, limit=1), model.scan(1))
                page = rpc(cli, 'scan', view=new['view'], limit=1)
                self.assertFalse(cli.request(dict(op='scan', view=new['view'], start=0, next=page['next']))['ok'])
                for invalid in (put('a', 3, True), put('a', 3, HIGH + 1), put('é', 3, 0), put('a', 1.5, 0)):
                    self.assertEqual(cli.request(dict(op='write', expect=2, items=[put('a', 9, 9), invalid]))['error'], 'invalid')
                self.assertFalse(cli.request(dict(op='scan', view=new['view'], start=1, end=0))['ok'])
                self.assertEqual(rpc(cli, 'status')['seq'], 2)
                actual = rpc(cli, 'open_view')
                self.assertEqual(scan(cli, actual, limit=1), model.scan(2))
                locked = Service(path, ready=False)
                locked.finish(expected=1)

    def seed_overlap(self, cli, model):
        for items in ([put('a', -1, 8), put('a', 1, 11), put('a', 2, 12), put('a', 3, 13)],
                      [put('a', 1, 21), delete('a', 2), put('a', 4, 24)]):
            rpc(cli, 'write', expect=len(model.events), items=items)
            model.write(items)
            task(cli, 'checkpoint')

    def test_process_interleaving_and_reclaim(self):
        with TemporaryDirectory() as tmp:
            directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
            model = Oracle()
            with Service(directory, 'compact_built', marker) as service:
                with RemoteClient(service) as writer, RemoteClient(service) as reader:
                    self.seed_overlap(writer, model)
                    original = set(directory.glob('block-*'))
                    old = rpc(reader, 'open_view')
                    page = rpc(reader, 'scan', view=old['view'], limit=1)
                    self.assertIsNotNone(page['next'])
                    self.assertEqual(rpc(writer, 'advance_retention', expect=2, time=1)['retention'], 1)
                    model.retain(1)
                    job = rpc(writer, 'compact', partition=['a', 0])['task']
                    wait_until(marker.exists)
                    self.assertTrue(rpc(writer, 'checkpoint')['busy'])
                    items = [put('a', 2, 32), delete('a', 1)]
                    rpc(writer, 'write', expect=3, items=items)
                    model.write(items)
                    marker.with_suffix('.release').touch()
                    wait_until(lambda: (rpc(writer, 'status')['task'] or {}).get('id') == job)
                    self.assertEqual(rpc(writer, 'status')['compactions'], 1)
                    self.assertTrue(all(p.exists() for p in original))
                    rows, token = page['rows'], page['next']
                    while token:
                        page = rpc(reader, 'scan', view=old['view'], limit=1, next=token)
                        rows += page['rows']
                        token = page['next']
                    self.assertEqual(rows, model.scan(2))
                    newest = rpc(writer, 'open_view')
                    self.assertEqual(scan(writer, newest, limit=1), model.scan(4))
                    self.assertEqual(writer.request(dict(op='write', expect=4, items=[delete('a', -1)]))['error'], 'invalid')
                    rpc(reader, 'close_view', view=old['view'])
                    self.assertTrue(any(not p.exists() for p in original))
            with Service(directory) as service, service.connect() as cli:
                latest = rpc(cli, 'open_view')
                self.assertEqual(latest['retention'], 1)
                self.assertEqual(scan(cli, latest, limit=1), model.scan(4))

    def test_competing_writes_and_limits(self):
        with TemporaryDirectory() as tmp, Service(tmp, timeout=1.5) as service:
            with RemoteClient(service) as one, RemoteClient(service) as two:
                barrier = threading.Barrier(2, timeout=5)

                def write(cli, name):
                    barrier.wait()
                    return cli.request(dict(op='write', expect=0, items=[put(name, 0, 1)]))

                with concurrent.futures.ThreadPoolExecutor(2) as executor:
                    a = executor.submit(write, one, 'x')
                    b = executor.submit(write, two, 'y')
                    replies = [a.result(), b.result()]
                self.assertEqual(sum(r['ok'] for r in replies), 1)
                self.assertEqual([r['error'] for r in replies if not r['ok']], ['conflict'])
                busy = [rpc(one, 'open_view') for _ in range(8)]
                self.assertEqual(two.request(dict(op='open_view'))['error'], 'capacity')
                self.assertEqual(len(scan(one, busy[0])), 1)
                before = rpc(two, 'status')
                result = two.request(dict(op='write', expect=1, items=[put(f'channel_{i}', 0, 0) for i in range(64)]))
                self.assertEqual(result['error'], 'capacity')
                after = rpc(two, 'status')
                self.assertEqual((after['seq'], after['wal_bytes']), (before['seq'], before['wal_bytes']))
            with service.connect() as cli:
                wait_until(lambda: rpc(cli, 'status')['active_views'] == 0)
                with service.connect() as idle:
                    rpc(idle, 'open_view')
                    wait_until(lambda: rpc(cli, 'status')['active_views'] == 0)
                with service.connect() as malformed:
                    raw = malformed.socket
                    raw.settimeout(2)
                    raw.sendall(struct.pack('>I', 65537))
                    self.assertIn(b'invalid', raw.recv(512))

    def test_sigkill_wal_boundaries_and_tail_cleanup(self):
        for point in ('wal_partial', 'wal_synced', 'write_published'):
            with self.subTest(point=point), TemporaryDirectory() as tmp:
                directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
                prefix = [put('a', 0, 9)]
                batch = [delete('a', 0), put('a', -1, 12), put('b', 2, 3)]
                with Service(directory) as service, service.connect() as cli:
                    rpc(cli, 'write', expect=0, items=prefix)
                    end = rpc(cli, 'status')['wal_bytes']
                model = Oracle()
                model.write(prefix)
                service = Service(directory, point, marker)
                try:
                    with service.connect() as cli:
                        from temporal_chunk_store.protocol import send
                        send(cli.socket, dict(op='write', expect=1, items=batch))
                        wait_until(marker.exists)
                        wal = next(directory.glob('wal-*'))
                        self.assertGreater(wal.stat().st_size, end)
                        service.finish(signal.SIGKILL, -signal.SIGKILL)
                finally:
                    if service.child.returncode is None:
                        service.finish(signal.SIGKILL, -signal.SIGKILL)
                if point == 'write_published':
                    model.write(batch)
                with Service(directory) as service, service.connect() as cli:
                    view = rpc(cli, 'open_view')
                    self.assertEqual(view['seq'], len(model.events))
                    self.assertEqual(scan(cli, view), model.scan(view['seq']))
                    self.assertEqual(wal.stat().st_size, rpc(cli, 'status')['wal_bytes'])
                    self.assertEqual(cli.request(dict(op='write', expect=0, items=batch))['error'], 'conflict')
                    rpc(cli, 'write', expect=view['seq'], items=[put('b', 3, 5)])

    def test_sigkill_compaction_with_late_suffix(self):
        for point in ('compact_before_publish', 'compact_published'):
            with self.subTest(point=point), TemporaryDirectory() as tmp:
                directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
                model = Oracle()
                service = Service(directory, 'compact_built,' + point, marker)
                try:
                    with service.connect() as cli:
                        self.seed_overlap(cli, model)
                        before = rpc(cli, 'status')
                        rpc(cli, 'compact', partition=['a', 0])
                        wait_until((marker.parent / 'compact_built').exists)
                        items = [put('a', 2, 88), delete('a', 3)]
                        model.write(items)
                        rpc(cli, 'write', expect=2, items=items)
                        before = rpc(cli, 'status')
                        (marker.parent / 'compact_built.release').touch()
                        wait_until((marker.parent / point).exists)
                        service.finish(signal.SIGKILL, -signal.SIGKILL)
                finally:
                    if service.child.returncode is None:
                        service.finish(signal.SIGKILL, -signal.SIGKILL)
                with Service(directory) as service, service.connect() as cli:
                    view = rpc(cli, 'open_view')
                    self.assertEqual(view['seq'], 3)
                    self.assertEqual(scan(cli, view, limit=1), model.scan(3))
                    after = rpc(cli, 'status')
                    published = point == 'compact_published'
                    self.assertEqual(after['generation'], before['generation'] + published)
                    self.assertEqual(after['wal_bytes'], before['wal_bytes'])
                    self.assertEqual(len(list(directory.glob('block-*'))), before['blocks'] - published)
                    self.assertEqual(len(list(directory.glob('checkpoint-*'))), 1)
                    rpc(cli, 'write', expect=3, items=[put('a', 20, 100)])

    def test_checkpoint_rotation_preserves_concurrent_retention_and_writes(self):
        with TemporaryDirectory() as tmp:
            directory, marker = Path(tmp) / 'db', Path(tmp) / 'marker'
            model = Oracle()
            first = [put('a', -3, 1), put('a', 0, 2), put('a', 2, 3)]
            late = [delete('a', 0), put('b', 2, 10)]
            with Service(directory, 'checkpoint_built', marker) as service, service.connect() as cli:
                rpc(cli, 'write', expect=0, items=first)
                model.write(first)
                old_wal = next(directory.glob('wal-*'))
                identifier = rpc(cli, 'checkpoint')['task']
                wait_until(marker.exists)
                rpc(cli, 'advance_retention', expect=1, time=0)
                model.retain(0)
                rpc(cli, 'write', expect=2, items=late)
                model.write(late)
                marker.with_suffix('.release').touch()
                wait_until(lambda: (rpc(cli, 'status')['task'] or {}).get('id') == identifier)
                status = rpc(cli, 'status')
                self.assertEqual(status['task']['build_seq'], 1)
                self.assertEqual(status['seq'], 3)
                self.assertGreater(status['wal_bytes'], 0)
                self.assertFalse(old_wal.exists())
            with Service(directory) as service, service.connect() as cli:
                view = rpc(cli, 'open_view')
                self.assertEqual((view['seq'], view['retention']), (3, 0))
                self.assertEqual(scan(cli, view, limit=1), model.scan(3))

    def test_committed_corruption_preserves_evidence(self):
        for kind in ('wal', 'block', 'metadata', 'missing'):
            with self.subTest(kind=kind), TemporaryDirectory() as tmp:
                directory = Path(tmp)
                with Service(directory) as service, service.connect() as cli:
                    rpc(cli, 'write', expect=0, items=[put('a', 1, 9)])
                    task(cli, 'checkpoint')
                    for seq in range(1, 4):
                        rpc(cli, 'write', expect=seq, items=[put('a', seq, seq)])
                if kind == 'wal':
                    path = next(directory.glob('wal-*'))
                    data = bytearray(path.read_bytes())
                    data[len(data) // 2] ^= 1
                    path.write_bytes(data + b'uncommitted tail')
                elif kind == 'block':
                    path = next(directory.glob('block-*'))
                    path.write_bytes(path.read_bytes()[:-1])
                elif kind == 'metadata':
                    (directory / 'CURRENT').write_bytes(b'torn')
                else:
                    (directory / 'CURRENT').unlink()
                before = digest(directory)
                Service(directory, ready=False).finish(expected=1)
                self.assertEqual(digest(directory), before)
