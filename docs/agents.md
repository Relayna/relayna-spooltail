# Agent workflows

Use [durable Python tasks](execution.md) to divide work across independently leased services. A parent checkpoints the dispatch decision, submits each child with a stable identity and releases its lease while waiting. Workers can process children concurrently even if the parent has just one worker slot.

## Run a batch

Use a TLS broker with private checkpoints as in the [execution example](execution.md#try-the-recovery-example). Define each handler in the worker application.

```python
from relayna_spooltail import Budget, task

@task("score", version="1")
async def score(ctx, text):
    return len(text)

@task("report", version="1", budget=Budget(children=10, tokens=5000, cost_micros=50000))
async def report(ctx, request):
    await ctx.charge("reserve", tokens=request["estimate"], cost_micros=2000)
    await ctx.stream("start", {"phase": "scoring"})
    scores = await ctx.fan_out("scores", score, request["pages"])
    await ctx.stream("progress", {"pages": len(scores)})
    return {"total": sum(scores)}
```

With an open Python client and a token for the reports namespace, start both worker pools. An application can submit the request independently of the workers.

```python
import asyncio

settings = dict(namespace="reports", token=namespace_token, deployment="prod")
parent = report.bind(client, **settings)
child = score.bind(client, **settings)
await parent.submit("report-42", {"pages": ["one", "four"], "estimate": 2})
await asyncio.gather(parent.run_forever(), child.run_forever(concurrency=4))
```

Use `await ctx.child("one", score, text)` for one result. A fan-out accepts 1–128 JSON requests. The parent joins all terminal statuses in request order and fails with `child_failed` if any child failed or was cancelled. Use a dedicated service topic and version for each handler. Retain child work, deduplication receipts and terminal statuses through the parent recovery window. Keep combined results within the [checkpoint limits](execution.md). Polling uses the parent's `poll_ms`.

## Follow progress

Follow `report.status` with the [TypeScript client](typescript.md) or Python subscription. Each `stream` operation commits its named JSON chunk and replay marker together. A new claim skips that operation. Save the event ID after processing each chunk. Keep secrets out of chunks and child requests. The public `waiting_for_children` status includes child IDs. Child submissions identify the parent task, service and operation. Search these IDs in the [debugger](dashboard.md#debug-an-execution).

## Bound spending

The first claim pins the task budget in private state. Omitted limits are unlimited. Reserve nonnegative integer tokens and cost in millionths of your chosen currency before spending them. Named charges count once across retries. Include any expected retry cost in the reservation. Spooltail does not measure provider usage. Child slots include registered compensations. Exceeding any limit stops forward execution with `budget_exceeded`. Limits apply per execution, so give children their own budgets and bound recursion in your application.

## Compensate a completed action

Register an idempotent recovery task with `await ctx.compensate("release", release_inventory, {"order": order_id})`. Design it to tolerate a missing reservation if registered before the action. Failure or cancellation starts a durable reverse-order sequence. The parent awaits each recovery task before starting the next. A failed recovery stops the sequence with `compensation_failed`. A successful parent skips compensation. An unresolved provider reservation requires reconciliation, so `outcome_unknown` suppresses automatic undo.

Children already dispatched can outlive cancellation or timeout of their parent. Protect shared resources with application-level fencing and use explicit cancellation for child work when appropriate. Recovery can continue after the parent's deadline. Monitor `compensating` tasks and keep the recovery workers available. A missing child status can block recovery indefinitely. There is no distributed rollback of external writes.
