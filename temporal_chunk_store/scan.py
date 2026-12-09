"""Pagination over an immutable committed snapshot.

A snapshot is ``(seq, floor, blocks, pending)`` where ``blocks`` is the
checkpoint block directory (entries ``[name, 0, meta]``) and ``pending`` is
the sequence of ``(channel, time, seq, value)`` revisions replayed from the
published WAL interval.  The service's live :class:`~temporal_chunk_store.store.Store`
and the lock-free read-only :class:`~temporal_chunk_store.inspect.Inspector`
both page through this same engine, so inspection and service scans share the
channel, time-range and row-order semantics exactly.
"""
from collections import defaultdict

from .format import HIGH, LOW, channel, decode_block, integer
from .errors import accept


def validate_scan_args(channels, start, end, limit):
    accept(channels is None or (isinstance(channels, list) and len(channels) <= 64
           and all(map(channel, channels))), 'invalid channel set')
    accept((start is None or integer(start)) and (end is None or integer(end))
           and (start is None or end is None or start <= end), 'invalid time range')
    accept(integer(limit, 1, 256), 'invalid page size')


def scan_snapshot(directory, *, seq, floor, blocks, pending, channels=None,
                  start=None, end=None, limit=256, after=None):
    """Return ``(rows, has_more, block_reads)`` for one snapshot.

    ``after`` is an optional ``(channel, time)`` cursor (the last emitted
    row); the caller owns continuation tokens.  Rows are ``[channel, time,
    value]`` lists in the store's canonical order: channel name, then
    timestamp ascending, with the winning revision (highest commit seq).
    """
    validate_scan_args(channels, start, end, limit)
    lower = max(floor, LOW if start is None else start)
    upper = HIGH + 1 if end is None else end
    if lower >= upper:
        return [], False, 0
    selected = None if channels is None else set(channels)

    def wanted(name, lo, hi):
        return ((selected is None or name in selected) and lo < upper and hi >= lower
                and (after is None or (name, hi) > after))

    groups = defaultdict(lambda: ([], []))
    for name, _, meta in blocks:
        ch, win, _, lo, hi, *_ = meta
        if wanted(ch, lo, hi):
            groups[ch, win][0].append((name, meta))
    for ch, time, seq_value, value in pending:
        if wanted(ch, time, time):
            groups[ch, time // 1024][1].append((time, seq_value, value))
    output = []
    reads = 0
    for ch, win in sorted(groups):
        block_entries, pending_rows = groups[ch, win]
        latest = {}

        def merge(rows):
            for time, revision, value in rows:
                if (lower <= time < upper and revision <= seq and
                        (after is None or (ch, time) > after) and
                        (time not in latest or latest[time][0] < revision)):
                    latest[time] = (revision, value)

        for name, meta in block_entries:
            reads += 1
            merge(decode_block(directory / name, meta))
        merge(pending_rows)
        for time in sorted(latest):
            value = latest[time][1]
            if value is not None:
                if len(output) == limit:
                    return output, True, reads
                output.append([ch, time, value])
    return output, False, reads
