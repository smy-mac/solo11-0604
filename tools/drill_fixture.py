#!/usr/bin/env python3
"""One-shot, arm-gated fault barrier for the inspection online drill.

Usage: ``drill_fixture.py <dir> <marker> <point> [frame_timeout]``

``point`` is the store hook name to barrier on (``wal_partial`` or
``write_published``).  The barrier stays inert until ``<marker>.arm`` exists
(after the drill has seeded and checkpointed), fires exactly once for the
named hook, touches ``<marker>`` and then waits for ``<marker>.release`` for
up to 120 seconds.  This lets a SINGLE writer process serve the seed writes,
the paused edit batch and all later maintenance without re-triggering the
barrier on the retention/commit WAL writes.  The drill may instead SIGKILL
the process while the barrier is held (the release file is never created).
"""
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from temporal_chunk_store.__main__ import serve  # noqa: E402


def main():
    directory = sys.argv[1]
    marker = Path(sys.argv[2])
    point = sys.argv[3] if len(sys.argv) > 3 else 'wal_partial'
    frame_timeout = float(sys.argv[4]) if len(sys.argv) > 4 else 30.0
    arm_file = marker.with_suffix('.arm')
    release_file = marker.with_suffix('.release')
    state = {'fired': False}
    deadline_seconds = 120.0

    def hook(name):
        if name != point or state['fired']:
            return
        if not arm_file.exists():
            return
        state['fired'] = True
        marker.touch(exist_ok=True)
        deadline = time.monotonic() + deadline_seconds
        while not release_file.exists():
            if time.monotonic() > deadline:
                raise TimeoutError(f'drill barrier {point} release deadline')
            time.sleep(0.005)

    return serve(directory, 0, hook=hook, timeout=frame_timeout)


if __name__ == '__main__':
    sys.exit(main())
