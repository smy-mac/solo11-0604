"""Length-prefixed JSON over loopback TCP."""
import base64
import hashlib
import hmac
import json
import secrets
import socket
import socketserver
import struct
import threading
import time

from .format import HIGH, LOW, canonical, channel, integer
from .store import Rejected, accept

LIMIT = 65536
TIMEOUT = 10


def receive(sock, timeout=TIMEOUT):
    deadline = time.monotonic() + timeout

    def read(size):
        data = bytearray()
        while len(data) < size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('frame deadline exceeded')
            sock.settimeout(remaining)
            part = sock.recv(size - len(data))
            if not part:
                raise EOFError
            data.extend(part)
        return data

    size, = struct.unpack('>I', read(4))
    accept(0 < size <= LIMIT, 'invalid frame length')
    return json.loads(read(size).decode('utf-8'))


def send(sock, obj, timeout=TIMEOUT):
    data = canonical(obj)
    accept(0 < len(data) <= LIMIT, 'message exceeds frame limit')
    sock.settimeout(timeout)
    sock.sendall(struct.pack('>I', len(data)) + data)


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(('127.0.0.1', port), TIMEOUT)

    def request(self, obj):
        send(self.socket, obj)
        return receive(self.socket)

    def close(self):
        self.socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class Session:
    def __init__(self, store):
        self.store = store
        self.views = {}
        self.secret = secrets.token_bytes(32)

    def close(self):
        for view in self.views.values():
            self.store.close_view(view)
        self.views.clear()

    def token(self, condition, last):
        body = canonical(last)
        tag = hmac.digest(self.secret, condition + body, hashlib.sha256)
        return base64.urlsafe_b64encode(tag + body).decode('ascii')

    def request(self, obj):
        accept(isinstance(obj, dict), 'request must be an object')
        op = obj.get('op')
        store = self.store
        if op == 'status':
            task = obj.get('task')
            accept(task is None or (isinstance(task, str) and len(task) == 32), 'invalid task ID')
            return store.status(task)
        if op == 'write':
            revocable = obj.get('revocable', False)
            if 'mark' in obj:
                accept(obj.get('mark') == 'revocable', 'invalid write mark')
                revocable = True
            accept(type(revocable) is bool, 'invalid revocable flag')
            return store.write(obj.get('expect'), obj.get('items'), revocable=revocable)
        if op == 'rollback':
            batch = obj.get('batch', obj.get('batch_seq', obj.get('seq')))
            accept(batch is not None, 'rollback requires the pending batch sequence')
            return store.rollback(obj.get('expect'), batch)
        if op == 'advance_retention':
            return store.advance_retention(obj.get('expect'), obj.get('time'))
        if op == 'open_view':
            view = store.open_view()
            key = secrets.token_hex(16)
            self.views[key] = view
            return dict(view=key, seq=view.seq, retention=view.floor)
        if op in ('checkpoint', 'compact'):
            part = obj.get('partition')
            if part is not None:
                accept(op == 'compact' and isinstance(part, list) and len(part) == 2 and
                       channel(part[0]) and integer(part[1], LOW // 1024, HIGH // 1024), 'invalid partition')
                part = tuple(part)
            return store.submit(op, part)
        if op in ('scan', 'close_view'):
            key = obj.get('view')
            accept(isinstance(key, str) and key in self.views, 'unknown view')
            if op == 'close_view':
                store.close_view(self.views.pop(key))
                return {}
            channels, start, end = (obj.get(k) for k in ('channels', 'start', 'end'))
            accept(channels is None or (isinstance(channels, list) and len(channels) <= 64
                   and all(map(channel, channels))), 'invalid channel set')
            accept((start is None or integer(start)) and (end is None or integer(end)), 'invalid bounds')
            channels = None if channels is None else sorted(set(channels))
            condition = canonical([key, channels, start, end])
            token = obj.get('next')
            after = None
            if token is not None:
                accept(isinstance(token, str) and len(token) <= 256 and token.isascii(), 'invalid continuation')
                try:
                    raw = base64.b64decode(token, altchars=b'-_', validate=True)
                except ValueError:
                    raise Rejected('invalid', 'invalid continuation') from None
                tag, body = raw[:32], raw[32:]
                accept(hmac.compare_digest(tag, hmac.digest(self.secret, condition + body, 'sha256')),
                       'continuation does not match scan')
                after = tuple(json.loads(body))
            rows, more = store.scan(self.views[key], channels, start, end, limit=obj.get('limit', 256), after=after)
            return dict(rows=rows, next=self.token(condition, rows[-1][:2]) if more else None)
        raise Rejected('invalid', 'unknown operation')


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        session = Session(self.server.store)
        try:
            while True:
                try:
                    obj = receive(self.request, self.server.timeout_seconds)
                except (ValueError, RecursionError) as exc:
                    send(self.request, dict(ok=False, error='invalid', message=str(exc)[:256]))
                    return
                try:
                    response = dict(ok=True, **session.request(obj))
                except Rejected as exc:
                    response = dict(ok=False, error=exc.code, message=str(exc))
                send(self.request, response, self.server.timeout_seconds)
        except (EOFError, OSError):
            pass
        finally:
            session.close()


class Server(socketserver.ThreadingTCPServer):
    timeout = 0.1
    allow_reuse_address = True

    def __init__(self, store, port, timeout=TIMEOUT):
        self.store = store
        self.timeout_seconds = timeout
        self.clients = set()
        self.guard = threading.Lock()
        super().__init__(('127.0.0.1', port), Handler)

    def process_request(self, request, address):
        with self.guard:
            if len(self.clients) >= 16:
                try:
                    send(request, dict(ok=False, error='busy', message='connection limit'), 0.1)
                except OSError:
                    pass
                self.shutdown_request(request)
                return
            self.clients.add(request)
        super().process_request(request, address)

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            with self.guard:
                self.clients.discard(request)

    def disconnect(self):
        with self.guard:
            for client in self.clients:
                try:
                    client.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
