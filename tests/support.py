"""Process harness and independent request-level oracle."""
from array import array
import errno
import hashlib
import json
import os
from pathlib import Path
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
