# TypeScript and React

Use the HTTP client from a Node.js service or connect a browser through an application gateway. The package includes ESM and TypeScript declarations. React 18 or later is an optional peer for the hooks. [Durable handlers](execution.md) still run in Python.

## Install from source

The SDK release workflow attaches a TypeScript archive to GitHub Releases alongside the Python wheel. To build the archive from this checkout, use Node.js 24 or later.

```sh
(cd typescript && npm ci --ignore-scripts && npm pack)
```

In your application directory run `npm install /path/to/typescript/relayna-spooltail-2.0.0.tgz`, substituting the actual archive path. Use an ES module. For a first read, complete the [local walkthrough](quickstart.md) and leave the broker running on port 22473.

```ts
import { SpooltailClient, replay } from "@relayna/spooltail";

const client = new SpooltailClient("http://127.0.0.1:22473");
const topic = "demo.status";
const task = "example";
await client.publish(topic, { task_id: task, event_id: "start", status: "running" });
await client.publish(topic, { task_id: task, event_id: "end", status: "completed" });

const page = await client.history(topic, task);
for (const frame of replay(page.map(row => ({ ...row, topic })))) {
  console.log(frame.record.offset, frame.record.event.status, frame.changes);
}
```

For a [protected broker](recovery.md#isolate-a-tenant), pass `{ token }` as the second constructor argument on a trusted server using HTTPS. HTTP requires the operator credential. The SDK refuses redirects and cleartext credentials outside loopback. **Never bundle an operator token in browser code.** At the gateway, authenticate the user, authorize each topic, task and action, and add the operator header upstream. Restrict write routes and let SSE responses stream without buffering.

## Submit and follow a task

With the `monthly` worker from [Define and run a task](execution.md#define-and-run-a-task) connected to the same broker, choose a fresh task ID. The handler version must match the submission.

```ts
const id = "july-report-42";
await client.submit("monthly", id, "v1", { month: "July" });
for await (const event of client.watch("monthly.status", id, {
  signal: AbortSignal.timeout(120_000)
})) {
  console.log(event.event_id, event.status);
  if (event.status === "waiting_for_approval") {
    console.log("Approval required", event.question_id);
  }
}
```

From the application handling a verified human decision, call `client.decide("monthly", id, interactionId, questionId, approved)` with the displayed question ID and a stable interaction ID. For a named callback use `client.callback(service, id, eventId, name, input)`. Use `client.cancel(service, id)` to request cancellation. The client never retries writes automatically. After an ambiguous response, reuse the same event ID and identical JSON. Use JSON values and encode large application integers as strings.

## Choose a cursor

| Reader | Progress and recovery |
| --- | --- |
| One task | `latest(topic, id)` returns a record or null. `history(topic, id, { after })` returns a page. `records` iterates pages until caught up. Save the last processed **event ID** per topic and task. |
| Live status | `watch(topic, id, { after, signal })` streams events strictly after that ID. It stops on completed, failed or cancelled status. Transport disconnects resume from the last complete event with up to five consecutive retries by default. Set `retries: 0` to opt out. |
| Manual consumer group | `next(topic, group)` can initialize the checkpoint and returns a record or null. Persist your downstream result before `commit(topic, group, record.offset)`. |
| Competing worker | `claim(topic, group, { leaseMs, waitMs })` returns a lease or null. Pass the original lease to `settle(lease, { action: "ack" })` or `complete(lease, statusTopic, terminalEvent)`. For feedback, use `sealFeedback(lease, statusTopic, controlTopic, { after })` and pass the returned ID as the fourth completion argument. |

Handle [broker errors](api.md) by `SpooltailError.code`. For `cursor_gap`, report the missing history, then explicitly choose whether to rebuild from retained data or reconcile against an external snapshot. `earliestEventId` can identify the oldest retained event. Using it as `after` skips that event. For `stale_lease`, stop working on that delivery. See [delivery guarantees](delivery.md) before saving progress.

## Render live status

Create a stable client once in browser code. Here the application gateway forwards authorized requests under `/spooltail/`.

```tsx
import { SpooltailClient } from "@relayna/spooltail";
import { useTask, useTaskHistory } from "@relayna/spooltail/react";

const broker = new SpooltailClient(new URL("/spooltail/", window.location.origin));

export function Report({ id }: { id: string }) {
  const live = useTask(broker, "monthly.status", id);
  const history = useTaskHistory(broker, "monthly.status", id);
  if (live.error || history.error) return <p role="alert">Could not load status.</p>;
  if (live.loading || history.loading) return <p>Loading…</p>;
  return <p>{live.data?.status ?? "Waiting"} · {history.data.length} events at load</p>;
}
```

Both hooks accept an optional fourth argument, the previous event ID. By default `useTask` starts from the latest event and follows new statuses. `useTaskHistory` fetches one page per input change. Pass its last event ID to fetch another page. Changing clients, topics, tasks or cursors cancels prior requests. Unmounting closes the subscription.

## Inspect without executing

`replay(rows)` works offline on one task's records tagged with their topic. It sorts by journal offset, rejects mixed task IDs and duplicate offsets, and compares top-level fields with the previous captured record on the same topic. It excludes the event and task IDs from the diff. It cannot recover expired history. Use the [dashboard debugger](dashboard.md#debug-an-execution) to capture multiple topics or [verify a completed Python execution](execution.md#verify-a-completed-execution) to check handler behavior.
