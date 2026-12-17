# Worker lifecycle

Use a [work group](delivery.md) to divide records among replicas. Call `settle` with `ack` to finish without a result. Call [complete](#complete-a-claimed-task) if the acknowledgement and a terminal status must succeed together. For the [HTTP requests](api.md#routes) below, substitute the actual topic, task ID, offset and generation from your claim.

## Reclaim an expired lease

[Start one local broker](quickstart.md#start-one-broker) with plaintext gRPC on loopback. In terminal 2 at the repository root, run this drill with uv and Python 3.11. It creates a unique topic, leaves a one-second lease untouched and waits up to five seconds for another claim. Only this test deliberately tries to acknowledge the old generation.

```sh
wheel=https://github.com/Relayna/relayna-spooltail/releases/download/v0.0.9/relayna_spooltail-0.0.9-py3-none-any.whl
uv run --no-project --isolated --python 3.11 --with "$wheel" python - <<'PY'
import asyncio
from uuid import uuid4
from relayna_spooltail import SettlementAction, SpooltailClient, StaleLeaseError


async def main():
    async with SpooltailClient("127.0.0.1:22474", tls=False) as client:
        task = uuid4().hex
        topic = f"lease-demo.{task}"
        await client.publish(topic, {"task_id": task, "event_id": "queued"})
        first = await client.claim(topic, "workers", lease_ms=1000)
        if first is None:
            raise SystemExit("No initial claim")
        second = await client.claim(topic, "workers", wait_ms=5000)
        if second is None or second.record.offset != first.record.offset:
            raise SystemExit("Expected the same work after expiry")
        print("generations", first.generation, second.generation)
        try:
            await client.settle(first, SettlementAction.ACK)
        except StaleLeaseError:
            print("old acknowledgement rejected")
        else:
            raise SystemExit("Unexpected stale acknowledgement")
        await client.settle(second, SettlementAction.ACK)
        print("next claim", await client.claim(topic, "workers"))


asyncio.run(main())
PY
```

The 0.0.9 broker and released wheel produced this output.

```text
generations 1 2
old acknowledgement rejected
next claim None
```

Both attempts point to the same record. The first worker lost authority when its lease expired. The second acknowledgement removes the job from this group’s ready work without publishing a status. In an application, stop the stale attempt and reconcile any external effects. Use a lease long enough for processing and settlement. Stop the demo broker with Ctrl+C when finished.

## Wait for user input

Use broker and Python client 0.1.0 for the following examples. The 0.0.9 restart example above covers lease expiry only. Build the matching client from this checkout with `uv build --wheel python`. Before opening an existing volume, follow the [upgrade procedure](deployment.md#upgrade-to-010).

When a task needs an answer, save enough progress for another worker to resume it. Then send a settlement such as `{"offset":42,"generation":3,"action":"defer","delay_ms":500}` to `POST /topics/inference.tasks/work/workers/settle`. Use a delay of 1 to 3,600,000 milliseconds. The worker immediately releases its lease and service quota slot. Stop processing that attempt.

By default, the record stays delayed until the deadline. Once eligible, any worker in the same group can claim it and check for an answer. Deferring and reclaiming advance the generation once each, just like retrying and reclaiming. Only explicit retries increment retry metrics. Each claim reports `deferrals` for that record and work group, initially zero. The count survives restarts and resets on dead-letter redrive. Redrive keeps generations monotonic so old workers remain fenced.

### Wake on feedback or cancellation

Set `SPOOLTAIL_WAKE_DEFERRED=1` on the broker before workers claim tasks. This applies to every nonempty service prefix. For example, a new record for `T7` on `inference.feedback` or `inference.cancel` makes deferred `T7` work on `inference.tasks` eligible in each group that deferred it. Topic names and task IDs must match exactly. Any producer with write access to those topics can trigger a wake, so restrict access to trusted producers.

Use a blocking claim with `wait_ms` to pick up work promptly. The delay remains a fallback when no input arrives. A control committed during the claim also makes a subsequent deferral immediately eligible, even if the worker already processed it. On every claim, read cancellation and resume feedback from the last applied event ID. Replaying an existing receipt cannot trigger another wake.

Waking leaves active leases and explicit retry delays intact. Normal partition and quota checks still apply. Custom topic layouts and leases claimed before opt-in keep their timers. Leave the setting unset or use `0` for timer-only operation.

### Operate a large waiting queue

Use a small worker pool with blocking claims. A deferred task holds no worker connection. Choose the delay from the next question deadline or a fallback check within one hour. Save the feedback cursor and any question deadline before deferring. Retain the task and its controls through recovery. Keep the opt-in enabled across restarts.

Check `GET /topics/inference.tasks/work/workers/stats` for the actual group. With only parked work, expect `delayed` to equal `queue_depth`, with zero `leased` and `ready`. Explicit retries also count as delayed. A rising `retries_total` or `expired_lease_redeliveries_total` in one process indicates retries or missed lease deadlines. Both totals reset at restart. Repeated deferral can still cause churn without increasing either total. Check for advancing generations and deferral counts without new input, and lengthen short fallback timers where deadlines allow.

If an answer appears stuck, verify its receipt against the task history, service prefix, exact task ID and control topic. Check that the lease was claimed with wakes enabled. Ready work can still wait for a worker, quota or matching partition. When both controls arrive, one claim can cover both. Check cancellation and replay feedback before deciding the outcome. Use the [isolated wake test](verify.md#deferred-work-at-scale) to verify a build away from live queues.

## Complete a claimed task

Suppose a worker claims task `T7` from `inference.tasks` in group `workers` and receives work offset `42` and generation `3`. To finish it, send one request to `POST /topics/inference.tasks/work/workers/complete`.

```json
{
  "offset": 42,
  "generation": 3,
  "status_topic": "inference.status",
  "event": {"task_id": "T7", "event_id": "T7-final", "status": "completed"}
}
```

Keep the producer’s `task_id` for the life of the task. Choose the terminal `event_id` once and reuse the entire request if the response is lost. The claim’s `generation` identifies the worker’s lease attempt. An exact retry returns the same status offset, even after restart or lease expiry. A stale claim, a different task, or a conflicting use of the same event ID returns HTTP 409. The terminal status can be `completed`, `failed`, or `cancelled`. Each settles the claim and wakes readers of the status topic. The broker commits the terminal event submitted by the active lease. External effects performed by a worker still need their own idempotency guarantees.

## Request task cancellation

Use `RequestCancellation` or the HTTP cancel route with the service's work, status, and cancellation topics. Use a distinct cancellation topic per service and retain its records while work can still run or be retried. The broker checks for retained work and a terminal result under the same write lock it uses to accept the intent. It saves an event with the task ID and `event_id: "cancel"`, the format Relayna workers already read. Unknown work returns HTTP 404 or gRPC `NOT_FOUND`. A first request after a retained terminal result returns HTTP 409 or `FAILED_PRECONDITION`. While the work is retained, retrying an accepted intent returns the original offset even if the worker has since finished.

Cancellation is cooperative. A worker checks the cancellation topic before starting work and while the handler runs. When cancellation wins, the worker cleans up and calls `Complete` with `status: "cancelled"`. A worker may still finish normally after the broker accepts an intent. Read the status topic for the final outcome.

## Inspect and redrive dead letters

After a worker settles a lease as `dead-letter`, operators can use `ListDeadLetters`, `GetDeadLetter`, and `RedriveDeadLetter` over gRPC or the equivalent HTTP routes. The list returns `offset`, `task_id`, `event_id`, `generation`, the task's current work partition and the optional failure `reason` for that generation. It reads index metadata and returns up to 32 entries by default, with a limit of 1 to 64. Pass the last offset as `after` to continue in ascending order. Each page reflects the group's current state. Restart the scan to find work dead-lettered at an earlier offset while paging.

Use the detail route to inspect the original payload. Redrive puts the original record back in the same group's ready queue at its original offset, using the task's current partition. The next claim gets a new lease generation. Existing status history, stream offsets, and other work groups keep their own state.

Keep the offset and dead-letter generation from the inspection response for retries. The requeue and its receipt commit together. Repeating a successful request after restart or after the record is dead-lettered again returns success without requeueing the newer generation. Other unmatched generations return HTTP 409 or gRPC `FAILED_PRECONDITION`.

## Send feedback to a running task

On the same WebSocket that watches the task's status, send a `send_control` command using the service's work, status, and feedback topics. Use three distinct topics and keep the entire WebSocket message within 8 KiB.

```json
{
  "op": "send_control",
  "task_topic": "translation.tasks",
  "status_topic": "translation.status",
  "control_topic": "translation.feedback",
  "task_id": "T7",
  "feedback_id": "F1",
  "payload": {"glossary": {"book": "livre"}}
}
```

After recording the feedback durably, Spooltail sends a `control_accepted` receipt. Feed events can arrive before or after this reply. The `data` field includes `partition` for a nonzero partition.

```json
{"type":"control_accepted","topic":"translation.feedback","task_id":"T7","feedback_id":"F1","data":{"offset":42}}
```

The worker reads the feedback topic for `T7` through `Subscribe` or history using its existing transport. Each record holds `task_id`, `event_id` (the `feedback_id`), and `payload`. A replacement worker can resume after the last applied event ID. The service defines how to apply feedback and can report an applied or rejected outcome containing the same feedback ID through its normal status feed.

Retry the same command if the connection drops before the receipt arrives. The same ID and payload return the original position, including after completion while the work record and receipt remain available. Changing the payload for that ID or sending new feedback after a retained terminal status returns a WebSocket `error` with `status: 409`. An unknown task on the supplied work topic returns `404`. Errors for parsed feedback commands echo the control topic, task ID, and feedback ID.

For browser writes, the WebSocket upgrade's `Origin` authority must match its `Host` header. Native clients can connect without an `Origin` header. The listener uses the same trusted deployment boundary as the broker's HTTP append API. Deployments exposing the WebSocket to end users should authenticate them and enforce task and topic access at their gateway.

## Seal feedback before publishing artifacts

A worker can call `SealFeedback` once it has applied or rejected every feedback update through the supplied exclusive history cursor. Omit `after` if the task has received no feedback. The broker checks the active work lease and compares the cursor to the feedback tail while serializing with new feedback writes. If feedback wins the race, HTTP returns `409` with `code: "feedback_pending"`. The Python client raises `FeedbackPendingError`. Replay more feedback and retry the seal under the same lease.

A successful seal closes admission for new feedback IDs. Retrying a previously accepted ID still returns its original receipt. The seal survives broker restarts and returns the same finalization ID to a replacement work lease with the same cursor. Use that ID as the basis of idempotency keys for external outputs. Include it with a successful `Complete` request. A stale lease cannot seal feedback or publish a new terminal result.

Retain the task's feedback history through finalization and any recovery attempt. If retention makes the history incomplete, the seal fails with a cursor gap. Tasks that do not call `SealFeedback` keep the existing completion behavior. The Python API for sealing requires client 0.0.7 or later and a broker that supports `SealFeedback`.
