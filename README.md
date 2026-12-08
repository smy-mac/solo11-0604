# Temporal Chunk Store

Temporal Chunk Store saves exact integer samples on a local filesystem. It provides a Python library and a loopback TCP service using the Python 3.11 standard library. A write batch changes one commit sequence, and scans return the samples visible at one commit sequence and one retention boundary.

## Start, write, scan and restart

Start the service in a terminal. Keep the shell and `DATA` directory for the restart.

```sh
DATA=$(mktemp -d)
python3 -B -m temporal_chunk_store serve --dir "$DATA" --port 0
```

The service prints one JSON readiness record with its PID and chosen port. In a second terminal set `PORT` to the printed port and send two JSON lines on one connection.

```sh
read -r PORT
python3 -B -m temporal_chunk_store client --port "$PORT" <<'EOF'
{"op":"write","expect":0,"items":[{"op":"put","channel":"outside","time":10,"value":42},{"op":"put","channel":"outside","time":-5,"value":-3}]}
{"op":"status"}
EOF
```

The client accepts `--file PATH` in place of stdin. Scan handles stay on the connection that opened them. The following uses the library client to keep the handle across requests and polls each maintenance task before requesting the next.

```sh
python3 -B - "$PORT" <<'PY'
import sys
import time
from temporal_chunk_store.protocol import Client

with Client(int(sys.argv[1])) as client:
    def request(op, **fields):
        result = client.request(dict(op=op, **fields))
        if not result['ok']:
            raise RuntimeError(result)
        return result

    def maintain(op, **fields):
        task = request(op, **fields)
        assert not task.get('busy'), task
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            state = request('status')['task']
            if state and state['id'] == task['task']:
                assert state['state'] == 'done', state
                return state
            time.sleep(0.02)
        raise TimeoutError(op)

    maintain('checkpoint')
    old = request('open_view')['view']
    request('write', expect=1, items=[dict(op='put', channel='outside', time=10, value=43)])
    maintain('checkpoint')
    print(maintain('compact', partition=['outside', 0]))
    request('advance_retention', expect=2, time=0)
    print(maintain('compact', partition=['outside', -1]))
    for handle in (old, request('open_view')['view']):
        token = None
        while True:
            page = request('scan', view=handle, next=token, limit=1)
            print(page['rows'])
            token = page['next']
            if token is None:
                break
        request('close_view', view=handle)
PY
```

The old view returns `outside` samples `(-5, -3)` and `(10, 42)`. The new view returns `(10, 43)`. Stop the server with Ctrl-C and re-run the original `serve` command with the same `DATA`. Connect to the newly printed port and request `status` to verify sequence `3` and retention `0`. A fresh `open_view` and `scan` recover `["outside", 10, 43]`.

## Protocol and limits

Messages use a four-byte unsigned big-endian length followed by a UTF-8 JSON object. A response has `ok: true` or `ok: false` with an `error` code and message. The listener binds `127.0.0.1` and assumes trusted local callers. It has no authentication layer.

| Operation | Arguments and behavior |
| --- | --- |
| `write` | `expect`, `items` with 1–128 ordered operations. A `put` has `channel`, `time`, `value`. A `delete` has `channel`, `time`. The last operation for a point wins within the batch. Adding `"revocable": true` marks the committed batch as the directory's single pending rollback batch; the reply adds `rollback`, the batch's commit sequence. |
| `rollback` | `batch` (the marked batch's commit sequence) and `expect` (the current sequence). Restores the eligible points of that batch and commits one new sequence that consumes the rollback slot. Stale `expect` returns `conflict`; no matching pending batch returns `no_rollback`. |
| `advance_retention` | `expect`, `time`. The floor strictly increases. Each advance is its own transaction. The floor point itself remains visible. |
| `open_view` | Returns `view`, `seq`, `retention`. The handle pins immutable block references and pending records. |
| `scan` | `view`, optional `channels`, optional `start` and `end`, optional `limit`, optional `next`. Bounds form `[start,end)`. Omit `end` to include the maximum signed timestamp. Use the returned token with the same handle and conditions. `next: null` ends pagination. |
| `close_view` | `view`. Disconnect and idle timeout also release connection-owned views. |
| `checkpoint` | Returns a `task` ID. A checkpoint freezes pending records and rotates the WAL while preserving later commits. |
| `compact` | Optional `partition: [channel, window_index]`. With no selection, the worker chooses an eligible partition. `window_index` is `timestamp // 1024`. |
| `status` | Reports the sequence, retention floor, generation, current block count, committed WAL bytes, managed bytes, open views, scan block reads and maintenance/reclamation counters, plus `rollback` (`null` or `{batch, points, later}` for the pending revocable batch). `busy` identifies an active job and `task` reports the most recent completion. Pass `task` as a request field to look up one of the last 32 completions. |

A stale `expect` returns `conflict`. After a lost response, inspect `status` and scan the affected points before deciding how to proceed. A full budget returns `capacity`. Maintenance can return `busy: true` with the active task ID. Task results and view handles are scoped to one server process.

- Channel names are 1–48 ASCII letters, digits, underscores or hyphens. Up to 64 distinct committed channel names are allocated per store. Timestamps and values are signed 64-bit integers.
- A service admits 16 simultaneous connections and 8 active views, including pins held by already-running scans. Incoming frame reads have a 10-second deadline and writes to a client have a 10-second timeout. Each frame is at most 64 KiB and each scan page is at most 256 points.
- The committed WAL is at most 8 MiB. A checkpoint is automatically scheduled at 1024 pending revisions when maintenance is idle, and the pending limit is 8192 revisions. Checkpoints split partitions into blocks of at most 1024 records and 64 KiB of payload.
- The directory budget is 256 MiB of managed logical file length, with up to 2048 block files including blocks pinned by readers and in-flight candidates. Maintenance reserves candidate space, and publishing reserves space for metadata. Reservations may reject work conservatively. Release old views and use `checkpoint` or `compact` to reclaim space.
- Scans use directory metadata to filter candidates and resolve at most 1024 distinct timestamps at once per partition. Capture and release of reader references are synchronized. Block I/O and decoding take place outside the publication lock.
- Library callers can use `Store` as a context manager, call `write`, `open_view`, `scan`, `close_view`, and use `submit` with `status` for maintenance. `Store.scan` returns `(rows, has_more)` and accepts an `after=(channel, time)` cursor. Library callers supply their own connection-independent view lifetimes.

## Revocable batches and rollback

A `write` may carry `"revocable": true`. The batch commits exactly like an ordinary batch (one commit sequence; the last operation for a point wins inside the batch) and becomes the data directory's one pending rollback batch, identified by its commit sequence. The server persists a checksummed `TRB1` rollback record naming the batch sequence, every point the batch touched with its pre-batch image (the resolved value, or `null` when the point did not exist), and the cumulative set of keys touched by later successful write batches.

Each directory holds at most one pending rollback. While one exists, another revocable write is explicitly rejected with `rollback_pending`; ordinary writes and `advance_retention` are still accepted and extend the later-touch set. A rollback request is `{"op":"rollback","batch":<marked sequence>,"expect":<current sequence>}`. A stale `expect` returns `conflict`; when no pending record matches `batch` (a different batch number, or the slot already consumed), the reply is `no_rollback`. All of these rejections leave the sequence, samples and rollback eligibility untouched.

A successful rollback commits exactly one new sequence and restores, as one atomic transaction that a freshly opened view sees in full, only points that were all of:

- touched by the marked batch;
- not touched by any later successful write batch — a later `put`, a same-value rewrite or a `delete` all count as touches, and the durable touch set keeps this true even after checkpoint/compaction folds a delete marker out of the blocks;
- still at or above the current retention floor (`time >= floor`).

Each restored point returns to its state before the marked batch committed; a point that did not exist then is restored as a tombstone. Points skipped because of the retention floor or a later touch keep their current state. The rollback consumes the slot and occupies a sequence even when no point needs restoration; the reply contains `restored` (the number of restore rows emitted, including tombstones). Views opened before the rollback keep reading their pinned snapshots.

The rollback state survives disconnects, service restarts (including SIGKILL) and checkpoint/compaction because the `TRB1` document is named by the authoritative `CURRENT` record and updated atomically with each later touching write. A rollback killed after its WAL frame is synced but before `CURRENT` is published is discarded with the unpublished WAL tail on recovery, so the original request can be retried; a kill after publication leaves the completed sequence and consumed slot durable, and a repeated rollback of the same batch is rejected with `no_rollback`.

```sh
python3 -B -m temporal_chunk_store client --port "$PORT" <<'EOF'
{"op":"write","expect":4,"revocable":true,"items":[{"op":"put","channel":"a","time":-1,"value":81},{"op":"delete","channel":"a","time":0},{"op":"put","channel":"a","time":1,"value":82},{"op":"put","channel":"a","time":2,"value":83},{"op":"put","channel":"a","time":600,"value":84}]}
{"op":"rollback","batch":5,"expect":9}
EOF
```

Library callers use `Store.write(expect, items, revocable=True)` and `Store.rollback(expect, batch)`; the JSON `Client` and the JSON-lines CLI accept the same fields.

The deterministic acceptance exercise (seed `20261208`, the 512 signed-64-bit preload values for channel `a` at timestamps -16..495, four 128-point batches, marked batch 5, batch 6, retention 0, checkpoint and compaction of `a` window 0, restart, the paused-checkpoint seq-9/seq-10 interleaving, and both SIGKILL replays) is encoded in `temporal_chunk_store/rollback_scenario.py`, `tests/test_rollback.py` and `tools/verify_rollback.py`.

## Disk format and recovery

`CURRENT` is the sole authoritative publication record. `TCP1`, `TCK1`, `TCW1`, `TCB1` and `TRB1` denote the first format version of publication, checkpoint, WAL, block and rollback-record frames. Each frame has a four-byte signature, big-endian unsigned body length and CRC32 of the body. Publication, checkpoint and rollback bodies are JSON. `CURRENT` names the checkpoint and WAL and records the generation, checkpoint sequence, exact committed WAL byte offset, sequence and retention floor; it also carries `rollback`, the name of the current `rollback-<hex>` `TRB1` document or `null` (publications written by older builds omit the field and open as having no pending rollback). A `TRB1` record stores the marked batch sequence, its touched points with pre-batch images and the cumulative later-touch key set. A checkpoint stores its generation, base sequence, base retention floor, channel registry and block directory. A block occupies one immutable file at offset zero. Its directory entry includes its channel, window index, record count, min/max timestamp and min/max commit sequence. The block body repeats these bounds in a length-prefixed header.

Block rows are sorted by timestamp and revision. The first timestamp uses ZigZag followed by unsigned LEB128. Consecutive timestamps use unsigned LEB128 deltas. Each revision then uses an unsigned LEB128 commit sequence and one marker byte (`0` tombstone, `1` value). A live value is ZigZag encoded and stored with unsigned LEB128. The winning operation within a write batch has the batch's single commit sequence. This preserves insertion order semantics without persisting intermediate revisions of one point in the same batch.

A WAL frame contains one JSON transaction with its commit sequence and all requested operations, one retention advance, or one rollback carrying its restore rows. Each write validates all operations and capacity before appending. The server syncs the WAL, syncs a temporary publication record, atomically replaces `CURRENT`, and syncs the directory before acknowledging. Checkpoints use the same publication process after syncing the new blocks and checkpoint and creating a WAL with the committed suffix beyond the frozen endpoint. Compaction replaces all checkpoint blocks in one partition and retains the current WAL chain. Removing a tombstone from that partition is safe because all older block inputs it could mask are replaced together. In-process views keep their former blocks alive until their final reference ends. A single writer process holds an exclusive `LOCK` for the directory.

At restart, the server validates the referenced checkpoint and blocks and replays the exact published WAL interval. Any invalid referenced data or sequence inconsistency aborts recovery before truncation or reclamation. A complete unpublished frame and a torn unpublished frame are both discarded beyond the published end. The server then removes unreferenced managed files. Errors with uncertain durability stop the service so that the next startup can select the durable state. Keep each store in a dedicated local directory on a filesystem that honors `fsync`, atomic same-directory rename and advisory `flock`. The crash tests cover process death with `SIGKILL` and restart on the same filesystem.

## Offline validation

```sh
python3 -B -m unittest discover -s tests
python3 -B -m unittest tests.test_rollback -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_rollback.py
```

The baseline compiles into a temporary directory, runs the tests, and then runs one warmup and three measured rounds. The last line is a `systems-baseline-v1` JSON report with raw test stdout/stderr, workload digest, per-round results, runtime metadata and RSS method. Child process logs are emitted to stdout, so redirect the full output if keeping a capture. The runner uses loopback TCP where permitted. When socket creation is blocked, the test adapter uses inherited Unix socketpairs with the same framing, request handler and storage engine. The report identifies the transport so the timings can be interpreted in the environment where they were taken.

`tests/test_rollback.py` adds the offline regression for the revocable-batch state machine: duplicate-mark and rollback rejection codes and their no-mutation guarantees, the restore rule across later puts/same-value rewrites/deletes and the retention floor, zero-restore consumption, atomic view snapshots, old-schema directory opening, the deterministic paused-checkpoint seq-9/seq-10 interleaving with exact oracle row sets, and both SIGKILL recovery points with the final backfill/compact/restart cycle.

`tools/verify_rollback.py` is the online acceptance drill. It first runs the full discovery suite, verifies the cgroup envelope (2 CPU quota, 2048 MiB memory, 128 PIDs; the container already sets these), then runs one warmup and three formal rounds in independent directories. Each round opens at most three client connections, drives the exact `20261208` scenario and records per-round whether the seq-9 commit reply, the seq-10 rollback reply and the old/new view scan completions all arrived before the checkpoint pause is released, together with exact row checks, budget accounting (managed logical bytes ≤ 256 MiB, block files ≤ 2048, committed WAL ≤ 8 MiB) and a restart re-verification. It then replays the rollback in two further independent directories with SIGKILL before publication and after publication/before reply, asserting the seq-9 confirmation survives, the two different restart outcomes (eligibility retained and the original request retried; or seq 10 already complete and the batch rejected with `no_rollback`), and the shared backfill/checkpoint/compact/restart continuation that never restores the consumed eligibility. Its last stdout line is `ROLLBACK-REPORT` with a `systems-rollback-v1` JSON report (also written to `/tmp/rollback_verification_report.json` by default); the process exits nonzero if any gate fails.
