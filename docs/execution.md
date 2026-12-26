# Durable Python tasks

A monthly report needs a render, a delay, a decision and one publication. If the worker stops after publication, its replacement must look up the provider receipt before it can report success. Spooltail 1.4.0 supplies an async task runner for this pattern.

## Try the recovery example

Use a fresh volume. In terminal 1 follow [Start a disposable TLS broker](bridge.md#start-a-disposable-tls-broker) from this checkout. In terminal 2 set `DEMO` to the printed directory and run the example from the repository root.

```sh
export DEMO=/replace/with/the/printed/directory
export SPOOLTAIL_TARGET=localhost:22476
uv run --project python --locked python examples/durable_task.py
```

Enter `yes`. The example saves a report receipt in a local file outside the broker volume and simulates a lost response. The next attempt looks up the receipt and completes with `{"published":"July report"}`. Entering `no` instead ends the task with `failure: rejected` and skips the provider. Run the same command again to inspect the finished task. Use a new demo directory to start over.

## Define and run a task

The example defines an async handler. Only the operation names and the final result need to appear in public status events. Keep secrets out of those values.

```python
from relayna_spooltail import RetryPolicy, task

@task("monthly", version="v1", retry=RetryPolicy(retries=2), timeout_ms=86_400_000)
async def monthly(ctx, request):
    report = await ctx.step("render", render, request)
    await ctx.sleep("cooldown", 1000)
    await ctx.approval("release", timeout_ms=600_000)
    title = await ctx.effect("publish", report, dispatch=publish, reconcile=lookup)
    return {"published": title}
```

Bind the handler to a [TLS client with private checkpoints](clients.md#private-bridge-checkpoints). Keep the client open for the worker's lifetime. Use the same deployment, namespace, version, service, group and retry policy on all replicas.

```python
worker = monthly.bind(
    client, deployment="prod", namespace="reports", token=namespace_token,
    group="workers", lease_ms=30_000, poll_ms=5_000,
)
await worker.submit("july-2026", {"month": "July"})
await worker.run_forever(concurrency=4)
```

Use `await worker.run_once(wait_ms=1000)` to handle one claim. It returns false when no work was available and true for both deferred and terminal attempts. Read `await client.latest(worker.status, task_id)` for the outcome. To cancel, call `await worker.cancel(task_id)`. The handler checks cancellation before executing, before new operations and before success. An in-flight call may still finish. The broker serializes cancellation against effect reservation.

- Give each service a dedicated `<service>.tasks` topic and worker group. Submit once with a unique task ID. Reuse the identical request on an ambiguous reply. The handler version is part of the submission.
- Use 1–64 ASCII letters, numbers, periods, underscores or hyphens for service, deployment, version and operation names. Start with a letter or number. Use JSON data for requests, arguments, results and feedback.
- Use one sequential operation per unique name. On a new claim the handler starts at the beginning. Completed operations return a copy of their saved result. The SDK checks order, names and inputs against the private record. A mismatched version or replay raises `ReplayError` and leaves work unsettled. Drain an old version before changing its handler or use a new service topic.
- Put repeatable I/O inside `ctx.step`. A crash before the result commits can repeat the call. Keep code between operations deterministic. Use async, cancellation-aware functions and avoid blocking the event loop. Do not nest operations, launch them as child tasks or perform external writes in cleanup blocks.
- The worker renews active leases at one third of their duration and cancels the attempt on renewal failure. `run_forever` continues after stale claims and transient gRPC disconnects. Other broker or replay errors surface to the supervisor. Investigate the original task before restarting an incompatible worker.

## Timers, retries and approval

`ctx.sleep` persists an absolute deadline and releases the worker. Long waits use deferrals of at most one hour. Early feedback cannot shorten a timer or retry delay. Keep worker and broker clocks synchronized. The overall task deadline starts at the first execution checkpoint and defaults to 24 hours. It covers retries and waits. A worker must claim expired work to publish a timeout.

Ordinary application exceptions consume a task-wide retry budget. The default allows three retries with a one-second initial delay, doubling up to 60 seconds. Configure `RetryPolicy(retries=3, initial_ms=1000, maximum_ms=60000)`. Exhaustion produces terminal `failed` with `retries_exhausted`. The SDK uses atomic checkpoint deferrals for these waits. The broker counts them as deferrals. Process crashes, timers and provider lookups do not consume application retries.

A trusted application must authenticate the sender and authorize the specific task and action before accepting a decision or provider callback. Grant direct write access to the broker only to trusted services.

| Handler | Trusted application |
| --- | --- |
| `data = await ctx.wait_for_callback("ready", timeout_ms=60000)` | After verifying the provider, call `await worker.callback(task_id, "ready", data, event_id=delivery_id)`. The first matching event wins, including an early callback. |
| `await ctx.approval("release", timeout_ms=600000)` | Read `question_id` from `waiting_for_approval` on `worker.status`. Call `await worker.decide(task_id, question_id, True, event_id=interaction_id)` to approve or pass `False` to refuse. A refusal in the checked prefix wins. |

Use stable delivery and interaction IDs. Retain the complete feedback and cancellation history through recovery. The worker saves each wait's cursor and seals the feedback prefix before continuing past approval. A concurrent reply forces another read. Schedule callbacks before approval. Each task supports one approval and one reserved effect. For prompt wake-ups, enable `SPOOLTAIL_WAKE_DEFERRED=1` or Helm `wakeDeferred: true` before claiming work. Otherwise the worker checks again on the fallback poll. See [wake behavior](workers.md#wake-on-feedback-or-cancellation).

## Reconcile an external write

Supply two async functions to `ctx.effect`. Use a provider that accepts an idempotency key and supports lookup by that key.

| Situation | Worker behavior |
| --- | --- |
| Broker confirms a new reservation | Call `dispatch(request, key)` once. Send the exact request with the supplied key. |
| Lost reservation reply, worker crash after reservation or ambiguous provider error | Only call `reconcile(key)` on recovery. Return the original JSON result when confirmed. A reservation may exist even if no request reached the provider. |
| Provider is still processing or has no definitive answer | Raise `OutcomeUnknown`. The worker defers for `poll_ms` and repeats lookup. Unclassified provider exceptions also follow this path. |
| Provider confirms the write was rejected without taking effect | Raise `EffectRejected` to finish with `provider_rejected`. |
| Deadline expires with an unresolved reservation | Finish with `outcome_unknown`. Use `await worker.effect_key(task_id)` and the provider ledger to investigate. Never automatically dispatch again. |

Provider-side deduplication and reconciliation remain essential. A lease cannot undo external writes. After [restoring an older volume](ha.md#restore-after-primary-disk-loss), reconcile provider records before reopening traffic. The backup can predate a dispatch.

## Storage and visibility

Requests, callback data, decisions, operation names and terminal results are topic data. Intermediate results, input fingerprints, retry counters and the provider key live in the private `relayna:bridge:<deployment>:<service>:<task_id>` checkpoint. Reserve this key for the task runner. Keep the replay log below 880 KiB of serialized JSON and the public return value below 900 KiB. Store large artifacts separately and return references. Oversized records can produce `checkpoint_too_large` or `result_too_large`. An unresolved reservation takes precedence and reports `outcome_unknown`.

The [retention policy](storage.md#reclaim-completed-work) can expire eligible successful checkpoints. Reserved effects keep their evidence. Configure a matching [Bridge profile](clients.md#bridge-service-profiles) to monitor pending approvals, reservations and unknown outcomes. Keep credentials, private state and recovery copies protected.

## Verify a completed execution

For a completed task, bind the original version, deployment, namespace and group to a client with private checkpoint access. Retain the submission and final status. Before deploying a handler change, run the check with the candidate code on a trusted machine.

```python
from relayna_spooltail import ReplayError

try:
    report = await worker.verify_replay("july-2026")
except ReplayError:
    print("Missing history or changed operations")
else:
    print(report.operations, report.matches)
```

The SDK checks the submission and completion against the private log. It supplies recorded results for steps, timers, callbacks, approvals and effects. It never acquires a lease, writes a checkpoint, calls a step function, dispatches a provider request or reconciles a receipt during verification. If the handler changes operation order, inputs or names, adds a call or skips a recorded call, verification raises `ReplayError`. If only the final JSON differs, `matches` is false. Step implementation changes are invisible because the original step results are reused.

**The Python handler itself runs.** Use only trusted orchestration code with all I/O inside context operations. Direct database writes, network requests and other code in the handler still execute, and application exceptions can propagate. For inspection without running any application code, use the [dashboard debugger](dashboard.md#debug-an-execution).
