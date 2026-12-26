# Spooltail operator dashboard

The broker can serve a local dashboard at [http://127.0.0.1:7474/dashboard/](http://127.0.0.1:7474/dashboard/). For a populated dashboard on port 22473, follow [Complete and replay a task](quickstart.md). To inspect a separate, empty broker on the default port, run the following from the repository root with Rust 1.95 and a C toolchain. Stop it with Ctrl+C.

```sh
cargo build --release --locked
SPOOLTAIL_DATA="$(mktemp -d)" \
SPOOLTAIL_LISTEN=127.0.0.1:7474 \
SPOOLTAIL_DASHBOARD=1 \
./target/release/spooltail
```

The dashboard is off by default. The HTML, styles, JavaScript and icons ship in the broker binary. It requires a modern browser with JavaScript enabled. The browser uses the same HTTP origin for all requests.

**Keep the listener on a trusted network.** Operators can read event payloads and requeue dead letters. On a [protected broker](recovery.md#isolate-a-tenant), use an authenticated HTTPS gateway to supply the operator header after authorizing the browser user. If you use a gateway, restrict both the dashboard and the underlying HTTP routes. A read-only operator needs the dashboard pages and APIs, plus GET access to work statistics and dead-letter detail. Grant POST access to the [redrive route](workers.md#inspect-and-redrive-dead-letters) only to operators who should requeue work.

## Monitor Bridge services

Enable [Bridge service profiles](clients.md#bridge-service-profiles) on the broker. Overview then shows **Bridge services** with current leases, rolling claim and webhook usage, and counts of polling jobs, streams, approvals, reservations and unknown outcomes. Usage at its configured limit is highlighted. A saturated group can have ready work even when workers cannot claim another task.

**Open operations** links up to five tasks per service to Task explorer. Unknown outcomes come first, then reservations, then other open tasks ordered by deadline. For a reserved effect or an unknown outcome, reconcile with the provider before retrying. A reservation alone cannot tell you whether the provider acted.

Task explorer shows the current checkpoint phase, deadline, next poll, progress or stream sequence for an exact task ID. These fields can be newer than a historical event on the timeline. Only a retained work record on the same service can provide a task link. Counts summarize matching checkpoints and can outlive topic retention. The projection is rebuilt at startup from configured namespaces and updated on each write. It excludes raw checkpoint values, keys, provider handles, request keys, partial text and results. Ordinary event payloads remain visible to dashboard users.

## Filter a dashboard tab

Use the search field and selector for a quick filter. Open **Filters** for more options, then choose **Apply** or **Search**. All conditions must match. Remove one chip or choose **Clear all** to start over. Applied conditions appear in the URL and survive refreshes. They can contain sensitive identifiers, so review them before sharing a link.

| Tab | Available filters |
| --- | --- |
| Queues | Topic or group text, exact topic and group, delivery state and inclusive message count range. The percentage denominator covers all matching queues. Storage is broker-wide. |
| Task explorer | Exact task ID, partial task or event ID, activity, work group, event status including custom values, topic, partition and inclusive offset range. Status belongs to each event. An exact task ID opens its timeline. |
| Dead letters | Search reason, task, event, topic or group. Filter by presence of a reason, topic, group, partition and inclusive offset range. |
| Consumers | Search topic, group or member. Filter stream assignments by topic, group, partition, assignment state, progress and minimum lag. A topic also scopes the chart. Other conditions leave retained message counts unchanged. |

Filters run before pagination. A new query starts on page one. Task explorer uses an on-disk status index to find matching offsets before reading the events. When the dashboard starts on an existing volume, the broker indexes previously unindexed hot events in batches before accepting connections. This can lengthen the first startup. New events are searchable immediately. Later restarts only need to catch up on events written with the dashboard off or recovered from the journal, plus any unfinished partitioned batch (up to 1,023 events). The index stores a fingerprint of each status and verifies matches against the original event.

## Find tasks waiting for input

Select **View tasks** in the Overview banner or **Waiting for input** in Task explorer. Overview counts distinct task IDs across retained work. One task can have several deferred deliveries, including separate groups on the same message. Queue details links to each group’s waiting deliveries under **Delayed**. These deliveries already count toward queue depth. The **Waiting for input** shortcut keeps an exact task ID and starts a fresh activity view. Use **Filters** to narrow that view further.

[![Task explorer lists four deferred tasks with work groups, feedback links and fallback times.](assets/0.2.0/waiting.png)](assets/0.2.0/waiting.png)

*In this demo, three invoices and one review are waiting. Select a task ID for its timeline or **reply-1** for the latest retained feedback. A previous reply can still be visible while a worker waits for another answer.*

A worker signals a wait with [defer](workers.md#wait-for-user-input). This is the broker’s evidence of a wait. It cannot confirm that someone saw a question. An ordinary retry, a claimed task, an expired delay or an earlier deferral alone does not qualify. The timeline keeps the original event status and records deferrals and early wakes separately. The waiting list shows the current work groups, their cumulative deferrals and local eligibility times. For a message with more than 32 waiting groups, filter by group to inspect the rest.

**Feedback or cancellation** means a matching control can make the work eligible before the fallback time. **Timer only** means the current deferral has no active control wake. Receipt of a control does not guarantee a worker has claimed the task, applied the feedback or completed a cancellation. Inspect the latest feedback link, **Feedback** or **Cancellation requests** to see retained events and payloads on the matching `.feedback` and `.cancel` topics. The dashboard uses the service naming convention for these shortcuts. Look up custom control topics using **All events** and the topic filter.

On upgrade the broker adds a current-deferral flag to the lease table. Existing waits with a saved control boundary are recognized. Older timer-only deferrals cannot be distinguished reliably from retries, so they remain in **Delayed** until the next explicit deferral.

## Investigate a stuck task

1. In **Queues**, locate the work topic and group. Check the oldest ready age and the counts for ready, leased, delayed and dead-lettered work. Queue depth includes the first three counts. A ready task may still wait for service quota. Click a topic for expired leases and retry totals. **Inspect queue** also accepts an explicit topic and work group before that group has any leases or waiting claims.
2. In **Task explorer**, select a recent event or enter an exact task ID. Events from all topics appear in descending offset order, including status updates and available lease history. **Payload** shows the original event as formatted JSON. Times use the browser’s local time zone.
3. In **Dead letters**, locate the task and select **Inspect**. Check the work group, failure reason, event and generation. An HTTP, gRPC or Python worker can supply an optional `reason` with a `dead-letter` settlement. Older records or other workers may have no reason. Avoid putting credentials or private data in the reason.
4. Once the underlying issue is resolved, select **Redrive…** and **Confirm redrive**. A worker can immediately claim the record at its original offset. The browser sends the inspected generation. If the result is ambiguous, check the queue or retry that generation. A changed generation requires a fresh inspection. A successful receipt means that generation was requeued, even if another worker has already picked it up.
5. If downstream processing is behind, open **Consumers**. Compare each stream group's checkpoint, latest retained offset, lag and partition owner. Lag counts retained records beyond the checkpoint. A retention gap means the group lost access to some unprocessed records. Check the consumer’s recovery policy before changing its progress. Managed groups show active member assignments and lease expiries. Manual readers maintain their own assignments.

## Debug an execution

Open **Task explorer**, search for an exact task ID and choose **Debug execution** on its timeline. The debugger reads retained pages for that ID across all topics, ignoring the list filters. It captures the newest 256 events or 8,388,608 serialized JSON characters, whichever limit comes first. A message marks a truncated capture. Events already removed by retention may be absent even in a short capture.

Start at the oldest captured offset. Use **Next**, **Previous** or the slider to find an operation. Expand a field to compare it with the preceding event on that topic. Delivery attempts summarize the captured lease history for the offset. They can include changes recorded after that event.

**Play** advances through the local capture. Close and reopen to include new events. Playback makes no writes, runs no handlers and requires no private checkpoint credentials. For a comparison with actual handler output, see [Verify a completed execution](execution.md#verify-a-completed-execution).

## Monitor queues in a terminal

Build the [native CLI](cli.md#get-started). Monitor all discoverable queues or select exact topic and work group pairs.

```sh
spooltailctl monitor --once
spooltailctl monitor --queue jobs workers
spooltailctl monitor --broker http://127.0.0.1:22473 --queue jobs workers --queue mail senders --interval 1
```

The default broker is `http://127.0.0.1:7474`. Monitoring refreshes every two seconds until Ctrl+C. Without the dashboard, automatic discovery covers explicitly registered queues on the updated broker. With the dashboard enabled, it includes groups with leases or waiting workers. Explicit pairs work in both modes and on older brokers.

**Depth** includes ready, leased and delayed deliveries. **Dead** counts dead letters separately. **Retry/m** counts retries in the last minute. **Oldest** shows the age of the oldest ready delivery, with a dash when no age is available. Free disk is measured before the configured reserve. The monitor never opens the broker data directory, receives payloads or claims work.

## Inspect from a terminal

With the dashboard enabled, use the CLI to read cross-topic events and lease transitions for an exact task ID.

```sh
spooltailctl --broker http://127.0.0.1:22473 task inspect T7
```

The human summary omits raw payloads and reasons. Use `--json` for complete data in a trusted environment. Without the dashboard, use `spooltailctl task show status T7` or `spooltailctl task history status T7` on a specific topic.

## Read the overview

Follow the [publish and claim example](quickstart.md#publish-claim-and-commit-a-prefix) once. Before restarting, open [Overview](http://127.0.0.1:22473/dashboard/) on that broker. Check **Broker details** for the version and publication count. The running status, terminal status and work record account for three publications. The completed worker left no active lease.

[![Overview with four tasks waiting, storage utilization, six queue shares and a minute of publish and claim traffic.](assets/0.2.0/overview.png)](assets/0.2.0/overview.png)

*Spooltail 0.2.0 on a separate local broker with synthetic traffic. The dispatch group holds 432 of 730 outstanding deliveries (59.18%). All six queues share one volume, which is 74.25% used. The four deferred deliveries already count toward the backlog. Disk space and latency reflect this run.*

- **Storage utilization** on Overview and Queues measures the share of usable volume space already occupied or reserved for in-flight writes. Usable space is the volume size minus the configured [disk reserve](storage.md#limit-disk-pressure). At 100%, no space remains above reservations for new messages. Other files on the volume contribute to usage. If the reserve leaves no usable volume, the dashboard shows no percentage. **Free disk before reserve** shows the filesystem’s free bytes before broker reservations.
- **Queue distribution** shows each queue’s count and share of all outstanding deliveries on a 0–100% scale. Overview includes all known queues. Select **View queues** for the breakdown by state. The Queues chart shows the same rows as the table and uses the total across all pages. A full tube means one queue holds all outstanding deliveries. There is no fixed message limit. When all queues are empty, a dash replaces the percentage. The ripple stops when you pause refresh or enable reduced motion.
- Each queue represents a topic and work group. Counts include ready, leased and delayed deliveries. A message counts once for each group that still needs to process it. A group appears after [registration](cli.md#register-a-queue-and-submit-a-message), after its first lease or while a claim is waiting. Completed work and dead letters are excluded.
- **Partition distribution** in Consumers counts retained stream records, including records already read or committed. Choose a **Topic** to see each partition’s count and share of that topic’s retained messages, or choose **All topics** for the broker-wide distribution. The filter includes topics without subscribers and stays selected across refreshes and assignment pages. It leaves the assignments table unchanged. Each tube uses a 0–100% scale. A dash means there are no retained messages to divide among partitions. Only the ripple moves, and it stops when you pause refresh or enable reduced motion. Consumer groups, offsets and lag do not determine these counts.
- **Message placement** is exclusive. Each message, identified by topic, task ID and event ID, has one original journal partition. [Moving a task](partitions.md#add-partitions-and-move-tasks) can spread its history across partitions without copying a message. Spooltail does not measure matching payloads published under different identities.
- **Publish and claim rates** average successful operations over up to 60 completed one-second intervals. Idle intervals count toward the elapsed window. Mean latency weights each interval by its operation count. Claim timing measures successful acquisition and excludes time parked waiting for work. The broker measures these times internally. Network and client overhead are separate.
- **Traffic** switches between rate and mean latency. A missing latency sample means there were no measured operations in that interval. **View data** opens the underlying measurements as a table. Process counters and traffic history restart with the broker.
- **Active leases** counts outstanding, unexpired claims. The waiting count measures blocked claim requests. One worker may hold several leases or issue several requests. The broker does not track unique worker IDs.
- **Journal storage** covers raw and packed journal files. SQLite, temporary files and other users of the same volume also consume space. Compare free disk space with the configured [disk reserve](storage.md#limit-disk-pressure).

## Refresh and history limits

The current view polls every five seconds while visible. On Overview and Queues, choose a shared refresh interval of 1, 5 or 15 seconds. The timer starts when the previous request finishes. Faster polling increases the work the broker does to measure queue depths. Select **Live** to pause, **Paused** to resume or the refresh button to reload once. Dialogs show the requested snapshot. A failed update leaves the last successful page visible with a warning. For a changing list, return to the first page to see new entries. The browser uses the broker's pagination cursors.

Task explorer reads retained events from the hot history window. Enabling the dashboard also records up to 32 recent lease transitions per work offset. Events from earlier volumes can lack acceptance timestamps. A lease from a period when history collection was off can show only its current state with an unknown time. The lease timeline is a troubleshooting aid. Use [audit history](storage.md#configure-audit-input-retention) for archived inputs.

The browser rejects unsafe integer offsets or generations for redrive. For topic or group names equal to `.` or `..`, use a client such as gRPC that transmits these identifiers outside the URL path.

## Developer checks

The web UI uses Svelte 5, [shadcn-svelte](https://www.shadcn-svelte.com/docs) and Tailwind CSS 4. The broker embeds the assets directly. Building and running it from a checkout requires no JavaScript toolchain.

The dashboard and chart labels use Relayna Gateway’s Manrope 4.505 variable font. The broker serves the font and its SIL Open Font License (`/dashboard/fonts/Manrope-OFL.txt`) locally.

Use Bun 1.4.5 to edit the dashboard. Pages and charts live in `dashboard/`, and the shared shadcn-svelte components live in `dashboard/ui/`. Edit Relayna theme colors, responsive layouts and water animation in `dashboard/dashboard.css`. The SVG symbols live in `src/dashboard/index.html`. From the repository root, run the following commands before rebuilding the broker.

```sh
(cd dashboard && bun install --frozen-lockfile --ignore-scripts && bun run build && bun run test)
python3 -m unittest discover -s tests -p 'test_*.py'
```

Keep the generated `src/dashboard/app.js` and `src/dashboard/style.css` with their source changes. CI rebuilds both files and checks for differences. The tests exercise the compiled app in jsdom with local fixtures. Verify visual layout and keyboard access against a running broker when changing the templates. The bundled icons are from Lucide v0.468.0. Its ISC license is included in [index.html](https://github.com/Relayna/relayna-spooltail/blob/main/src/dashboard/index.html).
