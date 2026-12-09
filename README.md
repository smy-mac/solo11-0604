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
| `write` | `expect`, `items` with 1–128 ordered operations. A `put` has `channel`, `time`, `value`. A `delete` has `channel`, `time`. The last operation for a point wins within the batch. |
| `rename` | `expect`, `from`, `to`. One durable transaction that occupies the next commit sequence while leaving the retention floor and every sample value untouched. The source channel's whole visible history becomes readable under the new name; the old name reads no samples and may be re-registered by an ordinary `write` for a fresh, independent channel. Rejects with `invalid` when `from` is unregistered, `to` is already registered (even with no visible samples), the names are equal or illegal, and with `conflict` when `expect` is stale. A rejected rename changes no sequence, name or sample. |
| `advance_retention` | `expect`, `time`. The floor strictly increases. Each advance is its own transaction. The floor point itself remains visible. |
| `open_view` | Returns `view`, `seq`, `retention`. The handle pins immutable block references and pending records. |
| `scan` | `view`, optional `channels`, optional `start` and `end`, optional `limit`, optional `next`. Bounds form `[start,end)`. Omit `end` to include the maximum signed timestamp. Use the returned token with the same handle and conditions. `next: null` ends pagination. |
| `close_view` | `view`. Disconnect and idle timeout also release connection-owned views. |
| `checkpoint` | Returns a `task` ID. A checkpoint freezes pending records and rotates the WAL while preserving later commits. |
| `compact` | Optional `partition: [channel, window_index]`. With no selection, the worker chooses an eligible partition. `window_index` is `timestamp // 1024`. |
| `status` | Reports the sequence, retention floor, generation, current block count, committed WAL bytes, managed bytes, open views, scan block reads and maintenance/reclamation counters. `busy` identifies an active job and `task` reports the most recent completion. Pass `task` as a request field to look up one of the last 32 completions. |

A stale `expect` returns `conflict`. After a lost response, inspect `status` and scan the affected points before deciding how to proceed. A full budget returns `capacity`. Maintenance can return `busy: true` with the active task ID. Task results and view handles are scoped to one server process.

- Channel names are 1–48 ASCII letters, digits, underscores or hyphens. Up to 64 distinct committed channel names are allocated per store. Timestamps and values are signed 64-bit integers.
- A service admits 16 simultaneous connections and 8 active views, including pins held by already-running scans. Incoming frame reads have a 10-second deadline and writes to a client have a 10-second timeout. Each frame is at most 64 KiB and each scan page is at most 256 points.
- The committed WAL is at most 8 MiB. A checkpoint is automatically scheduled at 1024 pending revisions when maintenance is idle, and the pending limit is 8192 revisions. Checkpoints split partitions into blocks of at most 1024 records and 64 KiB of payload.
- The directory budget is 256 MiB of managed logical file length, with up to 2048 block files including blocks pinned by readers and in-flight candidates. Maintenance reserves candidate space, and publishing reserves space for metadata. Reservations may reject work conservatively. Release old views and use `checkpoint` or `compact` to reclaim space.
- Scans use directory metadata to filter candidates and resolve at most 1024 distinct timestamps at once per partition. Capture and release of reader references are synchronized. Block I/O and decoding take place outside the publication lock.
- Library callers can use `Store` as a context manager, call `write`, `open_view`, `scan`, `close_view`, and use `submit` with `status` for maintenance. `Store.scan` returns `(rows, has_more)` and accepts an `after=(channel, time)` cursor. Library callers supply their own connection-independent view lifetimes.

## Disk format and recovery

`CURRENT` is the sole authoritative publication record. `TCP1`, `TCK1`, `TCW1` and `TCB1` denote the first format version of publication, checkpoint, WAL and block frames. Each frame has a four-byte signature, big-endian unsigned body length and CRC32 of the body. Publication and checkpoint bodies are JSON. A checkpoint names the checkpoint and WAL and records the generation, checkpoint sequence, exact committed WAL byte offset, sequence and retention floor. A checkpoint stores its generation, base sequence, base retention floor, channel registry and block directory. The registry is a list of `[incarnation_id, name]` pairs; a rename keeps the incarnation id and rebinds it to the new name, while reusing a freed old name in a later write allocates a fresh incarnation. Directories written before renames store the registry as a plain list of names and seven-field block metas; both remain readable and are upgraded on the next maintenance publication. A block occupies one immutable file at offset zero. Its directory entry includes its channel, window index, record count, min/max timestamp, min/max commit sequence and, for new blocks, the stable incarnation id as an eighth meta field.

Block rows are sorted by timestamp and revision. The first timestamp uses ZigZag followed by unsigned LEB128. Consecutive timestamps use unsigned LEB128 deltas. Each revision then uses an unsigned LEB128 commit sequence and one marker byte (`0` tombstone, `1` value). A live value is ZigZag encoded and stored with unsigned LEB128. The winning operation within a write batch has the batch's single commit sequence. This preserves insertion order semantics without persisting intermediate revisions of one point in the same batch.

A WAL frame contains one JSON transaction with its commit sequence and all requested operations, one retention advance, or one `["from", "to"]` rename. Each write validates all operations and capacity before appending. The server syncs the WAL, syncs a temporary publication record, atomically replaces `CURRENT`, and syncs the directory before acknowledging. Checkpoints use the same publication process after syncing the new blocks and checkpoint and creating a WAL with the committed suffix beyond the frozen endpoint. Compaction replaces all checkpoint blocks in one partition and retains the current WAL chain. Removing a tombstone from that partition is safe because all older block inputs it could mask are replaced together. In-process views keep their former blocks alive until their final reference ends. A single writer process holds an exclusive `LOCK` for the directory.

At restart, the server validates the referenced checkpoint and blocks and replays the exact published WAL interval. Any invalid referenced data or sequence inconsistency aborts recovery before truncation or reclamation. A complete unpublished frame and a torn unpublished frame are both discarded beyond the published end. The server then removes unreferenced managed files. Errors with uncertain durability stop the service so that the next startup can select the durable state. Keep each store in a dedicated local directory on a filesystem that honors `fsync`, atomic same-directory rename and advisory `flock`. The crash tests cover process death with `SIGKILL` and restart on the same filesystem.

## Offline validation

```sh
python3 -B -m unittest discover -s tests
python3 -B tools/verify_baseline.py
python3 -B tools/verify_rename.py
```

The rename drill runs one warmup and three measured rounds, each in an independent directory with one writer and two reader connections. It seeds the 4,096-point preload, pins an all-channel view, drives the seq-33 batch, a checkpoint paused between build and publication, the `c0` → `z` rename at seq 34, an ordinary two-name batch at seq 35, the paused scans, checkpoint resume, another checkpoint and compaction, and then verifies the pinned view still reads all 4,096 points in order while the current view matches the applied-commit oracle. It also covers both SIGKILL recovery points (before the rename is durable, and after it is durable but before the reply), the rejection matrix and the 256 MiB / 2,048-block / 8 MiB-WAL budgets.

The baseline compiles into a temporary directory, runs the tests, and then runs one warmup and three measured rounds. The last line is a `systems-baseline-v1` JSON report with raw test stdout/stderr, workload digest, per-round results, runtime metadata and RSS method. Child process logs are emitted to stdout, so redirect the full output if keeping a capture. The runner uses loopback TCP where permitted. When socket creation is blocked, the test adapter uses inherited Unix socketpairs with the same framing, request handler and storage engine. The report identifies the transport so the timings can be interpreted in the environment where they were taken.
