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

**Keep the listener on a trusted network.** Operators can read event payloads and requeue dead letters. The broker has no built-in authentication. If you use a gateway, restrict both the dashboard and the underlying HTTP routes. A read-only operator needs the dashboard pages and APIs, plus GET access to work statistics and dead-letter detail. Grant POST access to the [redrive route](workers.md#inspect-and-redrive-dead-letters) only to operators who should requeue work.

## Investigate a stuck task

1. In **Queues**, locate the work topic and group. Check the oldest ready age and the counts for ready, leased, delayed and dead-lettered work. Queue depth includes the first three counts. A ready task may still wait for service quota. Click a topic for expired leases and retry totals. **Inspect queue** also accepts an explicit topic and work group before that group has any leases or waiting claims.
2. In **Task explorer**, select a recent event or enter an exact task ID. Events from all topics appear in descending offset order, including status updates and available lease history. **Payload** shows the original event as formatted JSON. Times use the browser’s local time zone.
3. In **Dead letters**, locate the task and select **Inspect**. Check the work group, failure reason, event and generation. An HTTP, gRPC or Python worker can supply an optional `reason` with a `dead-letter` settlement. Older records or other workers may have no reason. Avoid putting credentials or private data in the reason.
4. Once the underlying issue is resolved, select **Redrive…** and **Confirm redrive**. A worker can immediately claim the record at its original offset. The browser sends the inspected generation. If the result is ambiguous, check the queue or retry that generation. A changed generation requires a fresh inspection. A successful receipt means that generation was requeued, even if another worker has already picked it up.
5. If downstream processing is behind, open **Consumers**. Compare each stream group's checkpoint, latest retained offset, lag and partition owner. Lag counts retained records beyond the checkpoint. A retention gap means the group lost access to some unprocessed records. Check the consumer’s recovery policy before changing its progress. Managed groups show active member assignments and lease expiries. Manual readers maintain their own assignments.

## Inspect from a terminal

The [task inspector](https://github.com/Relayna/relayna-spooltail/blob/main/tools/inspect_task.py) uses Python 3.11 or newer. After the [local walkthrough](quickstart.md#publish-claim-and-commit-a-prefix), run this from the repository root while the dashboard is enabled. For other tasks, substitute the broker address, task ID, topics and group.

```sh
python3 tools/inspect_task.py T7 --broker http://127.0.0.1:22473 \
  --work-topic jobs --group workers --status-topic status
```

The command reads the queue summary and walks the retained event pages for this ID. It prints events and lease transitions in reverse order with UTC timestamps. It makes only GET requests. The broker returns full events, but the command omits raw payloads and hides failure reasons unless you pass `--show-reasons`. Use a trusted terminal for sensitive identifiers or reasons.

For the [HTTP worker example](https://github.com/Relayna/relayna-spooltail/blob/main/examples/worker.py), set `task` to the printed task ID and use the matching broker address.

```sh
task=YOUR_PRINTED_TASK_ID
python3 tools/inspect_task.py "$task" --broker http://127.0.0.1:22473 \
  --work-topic "demo.tasks.$task" --group workers --status-topic demo.status
```

Omit `--status-topic` to include statuses across topics. Use `--broker` to override the default `http://127.0.0.1:7474`. Exit code 0 means at least one matching retained event, 1 means no match and 2 indicates invalid arguments or a request failure.

## Read the overview

Follow the [publish and claim example](quickstart.md#publish-claim-and-commit-a-prefix) once. Before restarting, open [Overview](http://127.0.0.1:22473/dashboard/) on that broker. Check **Broker details** for the version and publication count. The running status, terminal status and work record account for three publications. The completed worker left no active lease.

[![Spooltail Overview with broker version 0.0.9, three published records, zero active leases and one partition.](assets/0.0.9/overview.png)](assets/0.0.9/overview.png)

*Spooltail 0.0.9 at `4abd9ac`, captured during the local T7 walkthrough. The brief traffic spike moves out of view after a minute. Disk space and latency reflect this machine and run.*

- **Publish and claim rates** average successful operations over up to 60 completed one-second intervals. Idle intervals count toward the elapsed window. Mean latency weights each interval by its operation count. Claim timing measures successful acquisition and excludes time parked waiting for work. The broker measures these times internally. Network and client overhead are separate.
- **Traffic** switches between rate and mean latency. A missing latency sample means there were no measured operations in that interval. **View data** opens the underlying measurements as a table. Process counters and traffic history restart with the broker.
- **Active leases** counts outstanding, unexpired claims. The waiting count measures blocked claim requests. One worker may hold several leases or issue several requests. The broker does not track unique worker IDs.
- **Journal storage** covers raw and packed journal files. SQLite, temporary files and other users of the same volume also consume space. Compare free disk space with the configured [disk reserve](storage.md#limit-disk-pressure).

## Refresh and history limits

The current view refreshes every five seconds while visible. Select **Live** to pause, **Paused** to resume or the refresh button to reload once. Dialogs show the requested snapshot. A failed update leaves the last successful page visible with a warning. For a changing list, return to the first page to see new entries. The browser uses the broker's pagination cursors.

Task explorer reads retained events from the hot history window. Enabling the dashboard also records up to 32 recent lease transitions per work offset. Events from earlier volumes can lack acceptance timestamps. A lease from a period when history collection was off can show only its current state with an unknown time. The lease timeline is a troubleshooting aid. Use [audit history](storage.md#configure-audit-input-retention) for archived inputs.

The browser rejects unsafe integer offsets or generations for redrive. For topic or group names equal to `.` or `..`, use a client such as gRPC that transmits these identifiers outside the URL path.

## Developer checks

Run the dependency-free client tests with Node.js 20 or newer.

```sh
node --test --experimental-test-coverage tests/dashboard.test.js
```

The tests exercise view logic and API requests with local fixtures. Verify visual layout and keyboard access against a running broker when changing the templates. The bundled icons are from Lucide v0.468.0. Its ISC license is included in [index.html](https://github.com/Relayna/relayna-spooltail/blob/main/src/dashboard/index.html).
