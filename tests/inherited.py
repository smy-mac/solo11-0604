"""Unix socketpair I/O on runners permitting sendmsg/recvmsg only."""
import socket
import time


class InheritedStream(socket.socket):
    def __init__(self, fd):
        super().__init__(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=fd)

    def recv(self, size):
        return self.recvmsg(size)[0]

    def sendall(self, data):
        timeout = self.gettimeout()
        deadline = None if timeout is None else time.monotonic() + timeout
        pending = memoryview(data)
        try:
            while pending:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError('inherited stream send deadline')
                    self.settimeout(remaining)
                size = self.sendmsg([pending])
                if not size:
                    raise EOFError
                pending = pending[size:]
        finally:
            self.settimeout(timeout)
