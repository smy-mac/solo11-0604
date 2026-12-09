"""Command-line entry points for service, JSON-lines client and inspector."""
import argparse
import json
import os
import signal
import sys
import threading

from .inspect import run_stdio_session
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


def run_inspect(directory, args):
    """Read-only independent-process entry.

    Default mode is a persistent JSON-lines session (one auto-opened view):
    the first stdout line is the readiness record with ``seq`` and
    ``retention``, then ``scan``/``status``/``close_view`` requests are
    answered one JSON line each.  ``--once`` opens the view, performs one
    scan with the given bounds/page size (or pages everything with
    ``--all``), prints one result and exits.
    """
    if not args.once:
        return run_stdio_session(directory, default_limit=args.limit)

    from .inspect import Inspector, InspectionError
    from .errors import Rejected

    def emit(record, code=0):
        print(json.dumps(record, sort_keys=True), flush=True)
        return code

    try:
        with Inspector(directory) as inspector:
            view = inspector.open_view()
            channels = args.channels.split(',') if args.channels else None
            kwargs = dict(channels=channels, start=args.start, end=args.end,
                          limit=args.limit)
            if not args.all:
                rows, _more = view.scan(**kwargs)
                # One-shot mode returns exactly one page; use --all to page
                # the complete result set inside this process.
                return emit(dict(ok=True, seq=view.seq, retention=view.retention,
                                 view=view.key, rows=rows, next=None))
            all_rows = []
            after = None
            while True:
                rows, more = view.scan(**kwargs, after=after)
                all_rows.extend(rows)
                if not more:
                    break
                after = tuple(rows[-1][:2])
            return emit(dict(ok=True, seq=view.seq, retention=view.retention,
                             view=view.key, rows=all_rows, next=None))
    except (InspectionError, Rejected, OSError, ValueError) as exc:
        return emit(dict(ok=False, error=getattr(exc, 'code', 'corruption'),
                         message=str(exc)), 1)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    server = sub.add_parser('serve')
    server.add_argument('--dir', required=True)
    server.add_argument('--port', type=int, default=0)
    client = sub.add_parser('client')
    client.add_argument('--port', type=int, required=True)
    client.add_argument('--file')
    inspector = sub.add_parser('inspect', help='open a data directory read-only and page a committed view')
    inspector.add_argument('--dir', required=True)
    inspector.add_argument('--limit', type=int, default=256, help='page size (1–256)')
    inspector.add_argument('--once', action='store_true', help='single scan then exit')
    inspector.add_argument('--all', action='store_true', help='with --once, page the whole result set')
    inspector.add_argument('--channels', help='comma-separated channel names')
    inspector.add_argument('--start', type=int, help='inclusive lower timestamp bound')
    inspector.add_argument('--end', type=int, help='exclusive upper timestamp bound')
    args = parser.parse_args()
    if args.command == 'serve':
        return serve(args.dir, args.port)
    if args.command == 'inspect':
        return run_inspect(args.dir, args)
    try:
        return run_client(args.port, args.file)
    except (OSError, EOFError, ValueError) as exc:
        print(f'Client error: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
