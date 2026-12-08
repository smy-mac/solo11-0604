"""Command-line entry points for service and JSON-lines client."""
import argparse
import json
import os
import signal
import sys
import threading

from .protocol import Client, LIMIT, Server
from .store import Store


def serve(directory, port, *, hook=None, timeout=10, server_factory=Server):
    stop = threading.Event()

    def fatal():
        os.write(2, b'Uncertain storage I/O outcome; restart required\n')
        os._exit(74)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        with Store(directory, hook=hook, fatal=fatal) as store:
            with server_factory(store, port, timeout) as server:
                print(json.dumps(dict(port=server.server_address[1], pid=os.getpid())), flush=True)
                try:
                    while not stop.is_set():
                        server.handle_request()
                finally:
                    server.disconnect()
    except (OSError, ValueError, TypeError, KeyError, RecursionError) as exc:
        print(f'Storage startup/service error: {exc}', file=sys.stderr)
        return 1
    return 0


def run_client(port, path, *, connection=None):
    stream = open(path, 'rb') if path else sys.stdin.buffer
    try:
        with (connection if connection is not None else Client(port)) as client:
            while line := stream.readline(LIMIT + 2):
                if len(line) > LIMIT:
                    raise ValueError('request line exceeds 64 KiB')
                if line.strip():
                    print(json.dumps(client.request(json.loads(line))), flush=True)
    finally:
        if path:
            stream.close()


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    server = sub.add_parser('serve')
    server.add_argument('--dir', required=True)
    server.add_argument('--port', type=int, default=0)
    client = sub.add_parser('client')
    client.add_argument('--port', type=int, required=True)
    client.add_argument('--file')
    args = parser.parse_args()
    if args.command == 'serve':
        return serve(args.dir, args.port)
    try:
        return run_client(args.port, args.file)
    except (OSError, EOFError, ValueError) as exc:
        print(f'Client error: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
