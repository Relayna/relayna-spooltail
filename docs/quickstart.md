# Complete and replay a task

Run one broker with the released Python client. A worker finishes task `T7`, an audit reader commits only the running status, and curl resumes the task over SSE after a restart. At the end both readers can still see the result even though the job has left the queue.

## Start one broker

Use two terminals in the **repository root** on a Unix host. You need Rust and Cargo (tested with 1.95), a C compiler and linker, Python 3.11, uv, curl and network access for dependencies. The dashboard needs a modern browser. No external services or credentials are required.

For the exact release in a new directory, run `git clone --branch v0.0.9 --depth 1 https://github.com/Relayna/relayna-spooltail.git` from its parent, then `cd relayna-spooltail`. You can also use the [tested main revision](index.md#version-and-scope).

Use clean shells without existing `SPOOLTAIL_*` settings. Choose two unused loopback ports. The broker has no authentication. This exercise explicitly disables gRPC TLS and enables a dashboard that can read payloads and requeue work. Keep both listeners on loopback and use synthetic data.

In **terminal 1**, create a new directory for this run. Keep this shell open so you can reuse the directory after stopping the process.

```sh
cargo build --release --locked
./target/release/spooltail --version
demo_data=$(mktemp -d)
start_demo_broker() {
  SPOOLTAIL_DATA="${demo_data:?}" \
    SPOOLTAIL_LISTEN=127.0.0.1:22473 \
    SPOOLTAIL_GRPC_LISTEN=127.0.0.1:22474 \
    SPOOLTAIL_GRPC_TLS=off SPOOLTAIL_DASHBOARD=1 \
    ./target/release/spooltail
}
start_demo_broker
```

The version and startup lines on the fresh volume were as follows.

```text
spooltail 0.0.9
Listening 127.0.0.1:22473 recovered_frames=0
gRPC listening on http://127.0.0.1:22474
```

Check both listening addresses before proceeding. If startup fails, stop. A process already answering on either port may belong to someone else.

## Publish, claim and commit a prefix

In **terminal 2**, run the block once. uv installs the [0.0.9 wheel](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.9) into an isolated environment. Only this example uses the fixed IDs and group names on this empty volume.

```sh
wheel=https://github.com/Relayna/relayna-spooltail/releases/download/v0.0.9/relayna_spooltail-0.0.9-py3-none-any.whl
uv run --no-project --isolated --python 3.11 --with "$wheel" python - <<'PY'
import asyncio
from importlib.metadata import version
from relayna_spooltail import SpooltailClient


async def main():
    print("relayna-spooltail", version("relayna-spooltail"))
    async with SpooltailClient("127.0.0.1:22474", tls=False) as client:
        task = {"task_id": "T7", "event_id": "queued"}
        offset = await client.publish("jobs", task)
        lease = await client.claim("jobs", "workers", wait_ms=5000)
        if lease is None or lease.record.offset != offset:
            raise SystemExit("Expected an unused demo broker. Check the data directory.")
        print("claimed", offset, "generation", lease.generation)
        running = {"task_id": "T7", "event_id": "E41", "status": "running"}
        done = {"task_id": "T7", "event_id": "E42", "status": "completed"}
        await client.publish("status", running)
        print("completed", await client.complete(lease, "status", done))
        print("next claim", await client.claim("jobs", "workers"))

        batch = await client.next_batch("status", "audit")
        print("audit read", [r.event["event_id"] for r in batch.records])
        await client.commit_batch(batch, count=1)
        print("audit committed through", batch.records[0].offset)


asyncio.run(main())
PY
```

The released client printed the following on an empty volume. Offsets can differ if other records are present.

```text
relayna-spooltail 0.0.9
claimed 1 generation 1
completed 3
next claim None
audit read ['E41', 'E42']
audit committed through 2
```

The worker uses `complete` to settle the claim and append the terminal status in one operation. Reading both statuses leaves the checkpoint unchanged. The audit consumer deliberately commits just the first record. A real consumer should make its effects durable before committing.

## Inspect the task

Open [Task explorer](http://127.0.0.1:22473/dashboard/#tasks). Enter `T7` and select **Search**. Read the timeline from the bottom up. The worker leased and settled the original `jobs` record at offset 1. The two newer records are the running and completed statuses.

[![Task explorer for T7 with E42 completed at offset 3, E41 running at 2 and generation 1 leased then settled at 1.](assets/0.0.9/tasks.png)](assets/0.0.9/tasks.png)

*Spooltail 0.0.9, revision `4abd9ac`. The completed result and the settled lease appear on different records. Times use the browser’s time zone.*

Open [Consumers](http://127.0.0.1:22473/dashboard/#consumers). Find `status` and group `audit`. Compare **Checkpoint** and **Latest**.

[![Consumers shows manual group audit on status with checkpoint 2, latest offset 3 and lag 1.](assets/0.0.9/consumers.png)](assets/0.0.9/consumers.png)

*Spooltail 0.0.9, same local run. One status remains uncommitted even though the worker has finished. Lag counts records, so subtracting offsets can mislead on a busier broker.*

In terminal 2, inspect the same task without changing it.

```sh
python3 tools/inspect_task.py T7 --broker http://127.0.0.1:22473 \
  --work-topic jobs --group workers --status-topic status
```

Look for `Queue depth 0`, event IDs `E42`, `E41` and `queued`, and `generation 1 · settled`. The inspector uses UTC and omits raw payloads. See the [operator guide](dashboard.md#read-the-overview) for broker counters and history limits.

## Restart and resume

In **terminal 1**, press Ctrl+C and wait for the shell prompt. Start the same broker again with the saved directory. Do **not** rerun `mktemp`.

```sh
start_demo_broker
```

After both listeners are ready, run these reads in **terminal 2**.

```sh
base=http://127.0.0.1:22473/topics
curl -fsS "$base/jobs/work/workers/stats" | python3 -m json.tool
curl -fsS "$base/status/streams/audit/next" | python3 -m json.tool
curl -fsSN --max-time 10 -H 'Last-Event-ID: E41' "$base/status/tasks/T7/events"
```

The first response included `"queue_depth": 0`. The second response and the SSE stream were as follows.

```text
{
    "event": {
        "event_id": "E42",
        "status": "completed",
        "task_id": "T7"
    },
    "offset": 3
}
event: ready
data: {}

event: status
data: {"event_id":"E42","status":"completed","task_id":"T7"}
id: E42
```

The settled work stays out of the queue. The stream group resumes at E42 from its saved numeric checkpoint. The task stream independently resumes after the supplied event ID and ends at the terminal status. Reading `next` alone does not advance the audit group.

These captures and outputs use synthetic data from the commands above, run on December 13, 2026 with [source revision 4abd9ac](https://github.com/Relayna/relayna-spooltail/commit/4abd9ac38b7d5515f6d2db45aa2f863199c4add6) and the released 0.0.9 wheel. The [version notes](index.md#version-and-scope) identify the corresponding release tags.

## Stop or troubleshoot

Stop the broker with Ctrl+C in terminal 1. Once the process exits, remove only the temporary directory you created if you no longer need it. To repeat the entire exercise, use a fresh directory. Reusing the completed task ID returns its existing publish receipt and leaves no new work to claim.

| Symptom | Action |
| --- | --- |
| Address in use or connection refused | Check terminal 1 for both listeners. Change the port everywhere it appears before retrying. |
| TLS handshake failure | Match `tls=False` to this loopback plaintext broker. For a private service, [configure certificates](clients.md#enable-grpc). |
| No matching claim or unexpected IDs | Stop. Verify the target, data directory and absence of competing workers. Start a fresh isolated run. |
| Stale lease | Stop that attempt. Reclaim eligible work with a new generation. Check processing time and [retry rules](delivery.md#finish-a-job). |
| Missing history, unexpected gap or empty directory after restart | Check that you reopened the original volume. Stop before moving a checkpoint or replacing data. Follow [recovery guidance](delivery.md#recover-with-the-same-volume). |
