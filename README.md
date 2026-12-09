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

## Independent read-only inspection

When a write is stuck halfway through a batch (or the service is paused, stopped or being killed), an on-call inspector still needs the last fully committed samples from the same directory. The `inspect` entry point opens the directory directly in a separate process: it never connects to the service, never takes the writer's exclusive `LOCK`, never advances the commit sequence, never rewrites `CURRENT`/checkpoint/WAL and never truncates the WAL. It works while the writer is running, paused at a fault barrier, or dead.

Persistent JSON-lines session (one JSON request line in, one JSON response line out; the first stdout line is a readiness record):

```sh
python3 -B -m temporal_chunk_store inspect --dir "$DATA"
# {"ok":true,"ready":true,"view":"v1","seq":32,"retention":-9223372036854775808,"blocks":16,...}
```

Requests: `{"op":"scan","view":"v1","channels":["c0"],"limit":47,"next":<token>}` (the same `channels`/`start`/`end`/`next` token rules as the TCP protocol; responses echo the view's fixed `seq` and `retention`), `{"op":"status","view":"v1"}`, `{"op":"open"}` for additional process-local views, and `{"op":"close_view","view":"v1"}` (closing the primary view ends the session with exit 0; closing stdin also exits cleanly). A one-shot mode prints a single result and exits:

```sh
python3 -B -m temporal_chunk_store inspect --dir "$DATA" --once --channels c0 --limit 47
python3 -B -m temporal_chunk_store inspect --dir "$DATA" --once --all --channels c0 \
    --start -256 --end 256
```

The library equivalent is `from temporal_chunk_store import Inspector`; `Inspector(directory).open_view()` returns an `InspectView` with `seq`, `retention`, `blocks`, `pending` and `view.scan(channels=..., start=..., end=..., limit=..., after=...) -> (rows, has_more)`, plus `view.close()` and context-manager support.

At open the inspector performs the same full verification as recovery: it validates `CURRENT` and the named checkpoint document, decodes and checksum-verifies every referenced block, and replays exactly the published WAL interval `[0, CURRENT.end)`. Bytes beyond that offset — a partial WAL write or a complete but unpublished frame — are the uncommitted tail and are ignored. The returned view is a self-contained snapshot: later writes, retention advances, checkpoints and compaction cannot change its pages, and pagination uses the shared scan engine with the service (channel order, `[start,end)` bounds, timestamp order, highest winning revision). If the committed state cannot be verified (missing/torn publication, bad checksum, missing block, sequence mismatch), the inspector raises `InspectionError`/`Corruption` with a clear message, the CLI answers `ok:false` with `error:"corruption"` and exits nonzero, and it creates no pin and changes no data file; a scan that hits a missing block after open likewise errors instead of returning an empty page.

### Reader pins and space retention

An open inspector view writes `readers/pin-<32hex>.json` naming every block file its snapshot references and holds an exclusive `flock` on that pin file for the view's lifetime. The writer's file collection treats pins as additional live references: compaction and checkpoint rotation keep pinned blocks even when no server view names them, and recovery honors pins from inspectors that survived a writer restart. Pinned blocks are ordinary `block-<hex>` files in the directory root, so their length and count remain inside the 256 MiB managed-space and 2048-block budgets (and the WAL limit is unchanged). `Store.status` reports `inspect_pins` and `pinned_blocks`.

On graceful close the pin record is removed. If the inspector is SIGKILLed or crashes, the kernel releases the pin lock; the writer's next collection (recovery, maintenance publication, or a server-view close) probes each pin non-blockingly, reaps the lock-free stale record and deletes blocks that only that ended view retained. The drill and tests cover both graceful close and SIGKILL followed by normal maintenance reclamation. Pin metadata is a small JSON coordination file; inspectors create no data blocks or WAL files of their own.

## Disk format and recovery

`CURRENT` is the sole authoritative publication record. `TCP1`, `TCK1`, `TCW1` and `TCB1` denote the first format version of publication, checkpoint, WAL and block frames. Each frame has a four-byte signature, big-endian unsigned body length and CRC32 of the body. Publication and checkpoint bodies are JSON. `CURRENT` names the checkpoint and WAL and records the generation, checkpoint sequence, exact committed WAL byte offset, sequence and retention floor. A checkpoint stores its generation, base sequence, base retention floor, channel registry and block directory. A block occupies one immutable file at offset zero. Its directory entry includes its channel, window index, record count, min/max timestamp and min/max commit sequence. The block body repeats these bounds in a length-prefixed header.

Block rows are sorted by timestamp and revision. The first timestamp uses ZigZag followed by unsigned LEB128. Consecutive timestamps use unsigned LEB128 deltas. Each revision then uses an unsigned LEB128 commit sequence and one marker byte (`0` tombstone, `1` value). A live value is ZigZag encoded and stored with unsigned LEB128. The winning operation within a write batch has the batch's single commit sequence. This preserves insertion order semantics without persisting intermediate revisions of one point in the same batch.

A WAL frame contains one JSON transaction with its commit sequence and all requested operations, or one retention advance. Each write validates all operations and capacity before appending. The server syncs the WAL, syncs a temporary publication record, atomically replaces `CURRENT`, and syncs the directory before acknowledging. Checkpoints use the same publication process after syncing the new blocks and checkpoint and creating a WAL with the committed suffix beyond the frozen endpoint. Compaction replaces all checkpoint blocks in one partition and retains the current WAL chain. Removing a tombstone from that partition is safe because all older block inputs it could mask are replaced together. In-process views keep their former blocks alive until their final reference ends. A single writer process holds an exclusive `LOCK` for the directory.

At restart, the server validates the referenced checkpoint and blocks and replays the exact published WAL interval. Any invalid referenced data or sequence inconsistency aborts recovery before truncation or reclamation. A complete unpublished frame and a torn unpublished frame are both discarded beyond the published end. The server then removes unreferenced managed files. Errors with uncertain durability stop the service so that the next startup can select the durable state. Keep each store in a dedicated local directory on a filesystem that honors `fsync`, atomic same-directory rename and advisory `flock`. The crash tests cover process death with `SIGKILL` and restart on the same filesystem.

## Offline validation

```sh
python3 -B -m unittest discover -s tests
python3 -B tools/verify_baseline.py
python3 -B tools/verify_inspection.py [--root DIR] [--keep]
```

The baseline compiles into a temporary directory, runs the tests, and then runs one warmup and three measured rounds. The last line is a `systems-baseline-v1` JSON report with raw test stdout/stderr, workload digest, per-round results, runtime metadata and RSS method. Child process logs are emitted to stdout, so redirect the full output if keeping a capture. The runner uses loopback TCP where permitted. When socket creation is blocked, the test adapter uses inherited Unix socketpairs with the same framing, request handler and storage engine. The report identifies the transport so the timings can be interpreted in the environment where they were taken.

`tests/test_inspect.py` adds the inspection regressions: independent-process pagination, the exact seed-32 / 47-row-first-page scenario, SIGSTOP stability across retention/checkpoint/compaction, writer SIGKILL at both WAL barriers with cross-restart paging, inspector graceful-close and SIGKILL pin reclamation, four committed-corruption kinds with scene preservation, concurrent inspectors, and reading a directory seeded by the frozen `ed335b6` baseline. `tools/verify_inspection.py` is the standalone online drill: one warmup plus three formal runs in independent directories under the fixed 2 CPU / 2048 MiB / 128 PID envelope (it samples cgroup `pids.current` and `memory.current` and best-effort pins affinity to two CPUs), plus the SIGKILL replays, lifecycle/reclamation and corruption phases. Its last line is a `systems-inspection-drill-v1` report and it exits nonzero on any ordering or data mismatch. `tools/verify_baseline.py` runs that drill as an additional gated check and embeds its summary in the baseline report.
