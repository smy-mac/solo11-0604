"""Process harness and independent request-level oracle."""
from array import array
import errno
import hashlib
import json
import os
from pathlib import Path
import random
import selectors
import signal

import subprocess
import socket
import sys
import tempfile
import time

from temporal_chunk_store.protocol import Client
from inherited import InheritedStream

ROOT = Path(__file__).resolve().parents[1]
PYTHON = [sys.executable or str(Path(sys.base_exec_prefix) / "bin" / "python3"), '-B']

INSPECT_SEED = 20261208
SIGNED64_LOW = -(1 << 63)
SIGNED64_HIGH = (1 << 63) - 1


def transport():
    try:
        with socket.socket(socket.AF_INET) as probe:
            probe.bind(('127.0.0.1', 0))
    except OSError as exc:
        if exc.errno not in (errno.EPERM, errno.EACCES, errno.EAFNOSUPPORT):
            raise
        return 'inherited socketpair'
    return 'loopback TCP'


class Process:
    def __init__(self, args, pass_fds=()):
        self.stderr = tempfile.TemporaryFile()
        self.command = PYTHON + args
        self.child = subprocess.Popen(self.command, cwd=ROOT, stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=self.stderr, bufsize=0, pass_fds=pass_fds)
        self.pid = self.child.pid
        self.lines = []
        self.buffer = b''

    def line(self):
        deadline = time.monotonic() + 10
        with selectors.DefaultSelector() as selector:
            selector.register(self.child.stdout, selectors.EVENT_READ)
            while b'\n' not in self.buffer:
                if not selector.select(max(0, deadline - time.monotonic())):
                    raise TimeoutError('child output deadline')
                part = os.read(self.child.stdout.fileno(), 65536)
                if not part:
                    break
                self.buffer += part
        line, sep, self.buffer = self.buffer.partition(b'\n')
        line += sep
        if line:
            self.lines.append(line.decode())
        return line

    def finish(self, sig=None, expected=0):
        if self.child.returncode is not None:
            return
        if sig is not None:
            try:
                os.kill(self.pid, sig)
            except ProcessLookupError:
                pass
        self.child.stdin.close()
        deadline = time.monotonic() + 10
        while True:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() >= deadline:
                os.kill(self.pid, signal.SIGKILL)
                pid, status, usage = os.wait4(self.pid, 0)
                break
            time.sleep(.01)
        self.child.returncode = os.waitstatus_to_exitcode(status)
        self.rss = usage.ru_maxrss / (1024 if sys.platform == 'darwin' else 1)
        self.lines.extend((self.buffer + self.child.stdout.read()).decode(errors='replace').splitlines(keepends=True))
        self.child.stdout.close()
        self.stderr.seek(0)
        stderr = self.stderr.read().decode(errors='replace')
        self.stderr.close()
        print(json.dumps(dict(command=self.command, pid=pid, exit=self.child.returncode,
                              stdout=''.join(self.lines), stderr=stderr)), flush=True)
        assert pid == self.pid and (expected is None or self.child.returncode == expected), (self.command, self.child.returncode, stderr)


class Service(Process):
    def __init__(self, directory, point=None, marker=None, timeout=10, ready=True):
        self.control = None
        passed = None
        if transport() != 'loopback TCP':
            self.control, passed = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            self.control.settimeout(2)
        if point is None and timeout == 10 and passed is None:
            args = ['-m', 'temporal_chunk_store', 'serve', '--dir', str(directory), '--port', '0']
        else:
            args = ['tests/serve_fixture.py', str(directory), point or '-', str(marker), str(timeout),
                    str(passed.fileno() if passed else -1)]
        try:
            super().__init__(args, () if passed is None else (passed.fileno(),))
        finally:
            if passed is not None:
                passed.close()
        if ready:
            try:
                info = json.loads(self.line())
                assert info['pid'] == self.pid
                self.port = info['port']
            except BaseException:
                self.finish(signal.SIGKILL, None)
                raise

    def connect(self):
        if self.control is None:
            return Client(self.port)
        peer, worker = socket.socketpair()
        try:
            self.control.sendmsg([b'c'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                          array('i', [worker.fileno()]))])
        except BaseException:
            peer.close()
            raise
        finally:
            worker.close()
        client = Client.__new__(Client)
        client.socket = InheritedStream(peer.detach())
        return client

    def finish(self, sig=None, expected=0):
        try:
            super().finish(sig, expected)
        finally:
            if self.control is not None:
                self.control.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.finish(signal.SIGTERM)


class RemoteClient(Process):
    def __init__(self, service):
        if service.control is None:
            super().__init__(['-m', 'temporal_chunk_store', 'client', '--port', str(service.port)])
        else:
            with service.connect() as client:
                fd = client.socket.fileno()
                super().__init__(['tests/serve_fixture.py', 'client', str(fd)], (fd,))

    def request(self, obj):
        self.child.stdin.write(json.dumps(obj).encode() + b'\n')
        return json.loads(self.line())

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.finish()


class InspectorProcess(Process):
    """An independent ``python -m temporal_chunk_store inspect`` process.

    The first stdout line is the readiness record carrying the view id,
    committed sequence and retention floor.  Subsequent JSON-lines requests
    and responses are correlated by strict ordering (one outstanding call).
    """

    def __init__(self, directory, *args, **kwargs):
        super().__init__(['-m', 'temporal_chunk_store', 'inspect', '--dir', str(directory)],
                         *args, **kwargs)
        self.info = json.loads(self.line())
        if not self.info.get('ok') or not self.info.get('ready'):
            self.finish(signal.SIGKILL, None)
            raise RuntimeError(f'inspector failed to open view: {self.info}')
        self.view = self.info['view']
        self.seq = self.info['seq']
        self.retention = self.info['retention']

    def request(self, obj):
        self.child.stdin.write(json.dumps(obj).encode() + b'\n')
        return json.loads(self.line())

    def scan(self, **kwargs):
        kwargs.setdefault('view', self.view)
        return self.request(dict(op='scan', **kwargs))

    def status(self):
        return self.request(dict(op='status', view=self.view))

    def close_view(self):
        return self.request(dict(op='close_view', view=self.view))

    def _state(self):
        try:
            text = Path(f'/proc/{self.pid}/stat').read_text()
        except OSError:
            return 'gone'
        return text[text.rfind(')') + 2:].split()[0]

    def stop(self, deadline=10):
        os.kill(self.pid, signal.SIGSTOP)
        end = time.monotonic() + deadline
        while time.monotonic() < end:
            if self._state() in ('T', 't'):
                return
            time.sleep(0.005)
        raise TimeoutError('inspector did not stop')

    def cont(self):
        os.kill(self.pid, signal.SIGCONT)
        end = time.monotonic() + 10
        while time.monotonic() < end:
            if self._state() not in ('T', 't'):
                return
            time.sleep(0.005)
        raise TimeoutError('inspector did not resume')

    def kill(self):
        self.finish(signal.SIGKILL, -signal.SIGKILL)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if self.child.returncode is None:
            try:
                self.close_view()
            except Exception:
                pass
            self.finish()


def drill_workload():
    """Exact online-drill seed from the task specification.

    One ``random.Random(INSPECT_SEED)`` instance draws the 4,096 values for
    channels c0..c7 in order and times -256..255 within each channel; the
    flattened operation stream is split into 128-point batches (32 batches,
    commits 1..32).  The follow-up edit batch (commit 33) sets c0 t=1 to
    700 and deletes c0 t=2; advancing retention to 0 is commit 34.
    """
    rng = random.Random(INSPECT_SEED)
    values = [rng.randrange(SIGNED64_LOW, SIGNED64_HIGH + 1) for _ in range(4096)]
    channels = [f'c{i}' for i in range(8)]
    flat = []
    for ci, ch in enumerate(channels):
        for t in range(-256, 256):
            flat.append(put(ch, t, values[ci * 512 + (t + 256)]))
    batches = [flat[off:off + 128] for off in range(0, len(flat), 128)]
    c0_original = [[ 'c0', t, values[t + 256]] for t in range(-256, 256)]
    c0_seq33 = []
    for row in c0_original:
        if row[1] == 2:
            continue
        value = 700 if row[1] == 1 else row[2]
        c0_seq33.append(['c0', row[1], value])
    c0_floor0 = [row for row in c0_seq33 if row[1] >= 0]
    edit = [put('c0', 1, 700), delete('c0', 2)]
    return dict(values=values, batches=batches, edit=edit,
                c0_original=c0_original, c0_seq33=c0_seq33, c0_floor0=c0_floor0)


def hash_managed(directory):
    """Hash CURRENT and every WAL/block/checkpoint file (pin metadata excluded)."""
    directory = Path(directory)
    result = {}
    for pattern in ('CURRENT', 'wal-*', 'block-*', 'checkpoint-*'):
        for path in sorted(directory.glob(pattern)):
            if path.is_file():
                result[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def rpc(client, op, **args):
    reply = client.request(dict(op=op, **args))
    assert reply['ok'], reply
    return reply


def task(client, op, **kwargs):
    deadline = time.monotonic() + 10
    while True:
        reply = rpc(client, op, **kwargs)
        identifier = reply['task']
        while time.monotonic() < deadline:
            status = rpc(client, 'status', task=identifier)
            entry = status['task']
            if entry and entry['id'] == identifier:
                assert entry['state'] == 'done', entry
                break
            time.sleep(.002)
        else:
            raise TimeoutError('maintenance deadline')
        if not reply.get('busy'):
            return entry


def put(channel, time, value):
    return dict(op='put', channel=channel, time=time, value=value)


def delete(channel, time):
    return dict(op='delete', channel=channel, time=time)


def scan(client, view, **kwargs):
    output = []
    token = None
    while True:
        page = rpc(client, 'scan', view=view['view'], next=token, **kwargs)
        output.extend(page['rows'])
        token = page['next']
        if token is None:
            return output


class Oracle:
    def __init__(self):
        self.events = []

    def write(self, items):
        self.events.append(tuple(items))

    def retain(self, floor):
        self.events.append(floor)

    def scan(self, seq, *, channels=None, start=None, end=None, **ignored):
        floor = -(1 << 63)
        points = {}
        for event in self.events[:seq]:
            if isinstance(event, int):
                floor = event
                continue
            for item in event:
                key = (item['channel'], item['time'])
                if item['op'] == 'put':
                    points[key] = item['value']
                else:
                    points.pop(key, None)
        return [[c, t, v] for (c, t), v in sorted(points.items())
                if t >= floor and (start is None or t >= start) and (end is None or t < end)
                and (channels is None or c in channels)]


def wait_until(predicate, deadline=10):
    end = time.monotonic() + deadline
    while not predicate():
        if time.monotonic() >= end:
            raise TimeoutError('test barrier deadline')
        time.sleep(.005)


def digest(directory):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in directory.iterdir() if p.name != 'LOCK'}
