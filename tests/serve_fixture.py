"""Private fault barriers and inherited transport for restricted runners."""
from array import array
from pathlib import Path
import socket
from socketserver import BaseServer
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from temporal_chunk_store.__main__ import run_client, serve
from temporal_chunk_store.protocol import Client, Handler, Server
from inherited import InheritedStream


class InheritedServer(Server):
    def __init__(self, store, port, timeout, fd):
        self.store = store
        self.timeout_seconds = timeout
        self.clients = set()
        self.guard = threading.Lock()
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM, 0, fileno=fd)
        BaseServer.__init__(self, ('inherited', 0), Handler)

    def get_request(self):
        fds = array('i')
        _, ancillary, _, _ = self.socket.recvmsg(1, socket.CMSG_SPACE(fds.itemsize))
        for level, kind, data in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds.frombytes(data[:fds.itemsize])
        if not fds:
            raise OSError('missing inherited stream descriptor')
        return InheritedStream(fds[0]), ('inherited', 0)


def main():
    if sys.argv[1] == 'client':
        client = Client.__new__(Client)
        client.socket = InheritedStream(int(sys.argv[2]))
        return run_client(0, None, connection=client)
    directory, point, marker, timeout, fd = sys.argv[1:]
    marker = Path(marker)

    def hook(name):
        if name in point.split(','):
            reached = marker if ',' not in point else marker.with_name(name)
            # An optional gate file switches this barrier to arm mode: while
            # the gate exists but the arm file is absent the barrier passes,
            # letting auto-checkpoints run; creating the arm file enables the
            # pause. Without a gate the historical always-pause behavior holds.
            gate = marker.with_name(name + '.gate')
            arm = marker.with_name(name + '.arm')
            if gate.exists() and not arm.exists():
                return
            reached.touch(exist_ok=True)
            limit = time.monotonic() + 15
            while not reached.with_suffix('.release').exists():
                if time.monotonic() > limit:
                    raise TimeoutError('fixture barrier deadline')
                time.sleep(.005)

    factory = Server if fd == '-1' else lambda *args: InheritedServer(*args, int(fd))
    return serve(directory, 0, hook=hook, timeout=float(timeout), server_factory=factory)


if __name__ == '__main__':
    sys.exit(main())
