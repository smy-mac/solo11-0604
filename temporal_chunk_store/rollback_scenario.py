"""Canonical deterministic revocable-batch drill (seed 20261208).

This module is the single executable specification of the long rollback
exercise: the exact signed-64-bit Random workload, the marked fifth batch, the
sixth batch that touches two of its points, the retention advance and the
reference row sets that the offline regression and the online acceptance
drill compare against.

The reference model here is intentionally a plain dict replay: it shares no
merge/compaction code with :mod:`temporal_chunk_store.store`, so agreement is
an independent oracle check.
"""
import random

from .format import HIGH, LOW

SEED = 20261208
CHANNEL = 'a'
OTHER_CHANNEL = 'b'
FLOOR = 0

# Commit sequences in the canonical setup (each write/retention is one seq).
PRELOAD_BATCH_SEQS = (1, 2, 3, 4)
MARKED_SEQ = 5
SIXTH_SEQ = 6
RETENTION_SEQ = 7
B_FIRST_SEQ = 8   # b@0 = 7, written after the first restart
B_SECOND_SEQ = 9  # b@0 = 8, written while the checkpoint is paused
ROLLBACK_SEQ = 10

MARK_VALUE_NEG_ONE = 81
MARK_VALUE_ONE = 82
MARK_VALUE_TWO = 83
MARK_VALUE_600 = 84
SIXTH_VALUE_ONE = 82
B_FIRST_VALUE = 7
B_SECOND_VALUE = 8
BACKFILL_TIME = 2
BACKFILL_VALUE = 20261208

#: Fifth batch, in the exact order given by the exercise.
MARK_ITEMS = [
    {'op': 'put', 'channel': CHANNEL, 'time': -1, 'value': MARK_VALUE_NEG_ONE},
    {'op': 'delete', 'channel': CHANNEL, 'time': 0},
    {'op': 'put', 'channel': CHANNEL, 'time': 1, 'value': MARK_VALUE_ONE},
    {'op': 'put', 'channel': CHANNEL, 'time': 2, 'value': MARK_VALUE_TWO},
    {'op': 'put', 'channel': CHANNEL, 'time': 600, 'value': MARK_VALUE_600},
]

#: Sixth batch: same-value rewrite of time 1 and a later delete of time 2.
SIXTH_ITEMS = [
    {'op': 'put', 'channel': CHANNEL, 'time': 1, 'value': SIXTH_VALUE_ONE},
    {'op': 'delete', 'channel': CHANNEL, 'time': 2},
]


def generate_preload(rng=None):
    """512 values for channel ``a`` at timestamps -16..495.

    One ``random.Random(20261208)`` instance calls ``randint`` once per
    timestamp in increasing order, with the full signed-64-bit range as the
    argument range.
    """
    rng = rng or random.Random(SEED)
    return {time: rng.randint(LOW, HIGH) for time in range(-16, 496)}


def preload_batches(pre):
    """Four time-increasing batches of exactly 128 points each."""
    times = list(range(-16, 496))
    return [[{'op': 'put', 'channel': CHANNEL, 'time': t, 'value': pre[t]}
             for t in times[offset:offset + 128]]
            for offset in range(0, len(times), 128)]


def apply_items(state, items):
    for item in items:
        key = (item['channel'], item['time'])
        if item['op'] == 'put':
            state[key] = item['value']
        else:
            state.pop(key, None)
    return state


def setup_state(pre):
    """Logical samples after batches 1-6; retention is applied at scan time."""
    state = {(CHANNEL, t): value for t, value in pre.items()}
    apply_items(state, MARK_ITEMS)   # sequence 5, the revocable batch
    apply_items(state, SIXTH_ITEMS)  # sequence 6
    return state


def rows_for(state, floor=FLOOR):
    """Sorted ``[channel, time, value]`` scan rows at a retention floor."""
    return [[channel, time, value]
            for (channel, time), value in sorted(state.items())
            if time >= floor]


def old_view_rows(pre):
    """What the post-restart view opened at seq 7 / floor 0 must contain."""
    return rows_for(setup_state(pre))


def rollback_plan(pre):
    """The restore entries the seq-10 rollback must emit.

    Returns ``(restores, touched, later)`` where each restore is
    ``(channel, time, pre_image)`` with ``pre_image=None`` meaning the point
    did not exist before the marked batch. Points below the current retention
    floor or touched by a later successful write batch are excluded.
    """
    pre_image = {(CHANNEL, t): pre[t] for t in range(-16, 496)}
    touched = [(CHANNEL, -1), (CHANNEL, 0), (CHANNEL, 1),
               (CHANNEL, 2), (CHANNEL, 600)]
    # Batch 6 (seq 6) and the two b@0 writes (seq 8/9) are later successful
    # write batches. Only the a-points matter for this rollback.
    later = {(CHANNEL, 1), (CHANNEL, 2), (OTHER_CHANNEL, 0)}
    restores = []
    for key in touched:
        channel, time = key
        if time < FLOOR or key in later:
            continue
        restores.append((channel, time, pre_image.get(key)))
    return restores, touched, later


def new_view_rows(pre):
    """What a view opened after the seq-10 rollback must contain."""
    state = setup_state(pre)
    restores, _, _ = rollback_plan(pre)
    for channel, time, pre_value in restores:
        key = (channel, time)
        if pre_value is None:
            state.pop(key, None)
        else:
            state[key] = pre_value
    # Seq 9 is the last write to b@0 (seq 8 wrote 7 first).
    state[(OTHER_CHANNEL, 0)] = B_SECOND_VALUE
    return rows_for(state)


def backfill_rows_after_restart(pre):
    """Expected a-channel rows after the continuation backfill + maintenance."""
    state = dict(new_view_state(pre))
    state[(CHANNEL, BACKFILL_TIME)] = BACKFILL_VALUE
    return rows_for(state)


def new_view_state(pre):
    state = setup_state(pre)
    restores, _, _ = rollback_plan(pre)
    for channel, time, pre_value in restores:
        key = (channel, time)
        if pre_value is None:
            state.pop(key, None)
        else:
            state[key] = pre_value
    state[(OTHER_CHANNEL, 0)] = B_SECOND_VALUE
    return state
