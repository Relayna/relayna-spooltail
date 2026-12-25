# Changelog

## 2.0.0 - 2026-12-26

[Run a three-voter cluster](docs/cluster.md) with one logical writer, majority persistence, automatic failover and catch-up. Cluster replication streams changed blocks without a fixed state size ceiling. A stalled third voter can catch up while a healthy pair serves traffic. The earlier preview requires a coordinated offline upgrade. The existing standalone and HA startup modes remain available. The broker, SDKs, CLI and chart move to 2.0.0.

- [Deploy on Kubernetes](docs/kubernetes.md) with three retained PVCs, stable peer DNS, per-voter certificates and a single Service for HTTP and gRPC. Use the Helm overlay or plain YAML.
- Inspect voter versions and accepted state with `cluster-status`. Check sync and capacity through the protected `/cluster` route.
- Fence old work and stream ownership on election. Preserve consumer offsets and private provider reservations.
- [Review deployment limits and upgrade requirements](docs/deployment.md#upgrade-to-200) before changing any installation.

## 1.6.0 - 2026-12-26

[Coordinate agent workflows](docs/agents.md) with the durable Python runner. The broker, CLI, chart and SDKs move to 1.6.0 without a storage or wire migration.

- Submit children with stable IDs, join in input order and replay completed batches without dispatch.
- Publish named output chunks, reserve tokens and cost, and limit child work across attempts.
- Run registered compensation tasks in reverse order after failure or cancellation.

## 1.5.0 - 2026-12-26

[Build TypeScript services and React views](docs/typescript.md) with the new `@relayna/spooltail` package. The broker, CLI, Python packages and Helm chart move to 1.5.0. Storage and the wire protocol are unchanged.

- Submit and control durable tasks, stream status over SSE, process leased work and checkpoint manual groups over HTTP.
- [Debug an execution](docs/dashboard.md#debug-an-execution) by stepping through a read-only capture. Compare changes on each topic without sending events.
- [Verify a completed Python execution](docs/execution.md#verify-a-completed-execution) against recorded operation inputs and results. Run only trusted handlers with I/O confined to context operations.

## 1.4.0 - 2026-12-25

[Run durable Python tasks](docs/execution.md) with versioned handlers, persisted step results, automatic lease renewal and capped exponential retries. The broker, CLI, Python packages and chart move to 1.4.0.

- Release workers during timers, callbacks and approval waits. Enable early feedback and cancellation wakes with Helm `wakeDeferred`.
- Reserve one external effect per task and reconcile an uncertain result using the original provider key. The broker checks that the private execution log stays unchanged across reservation.
- [Upgrade the broker first](docs/deployment.md#upgrade-to-140). Existing v1 effects and the gRPC wire contract remain compatible.

## 1.3.0 - 2026-12-25

[Recover one writer on a replicated PVC](docs/ha.md) and keep verified full copies on independent storage. HA is opt-in. The broker, CLI, Python packages and Helm chart move to 1.3.0. The client wire contract is unchanged.

- Enroll a protected volume offline. After the storage provider fences a failed host, the replacement recovers the journals, advances the writer epoch and invalidates stale work and stream ownership.
- Track copy age, offset lag, failures and recovery duration through `GET /ha`, Prometheus and Grafana. Rotation preserves manual copies.
- Restore into a new directory with a pinned digest, cluster and age checks, fresh keys and explicit source fencing. [Review the upgrade procedure](docs/deployment.md#upgrade-to-130) before changing an existing PVC.

## 1.2.0 - 2026-12-24

[Bound storage growth](docs/storage.md#reclaim-completed-work) with opt-in work retirement, metadata expiry and a volume admission limit. The broker, CLI, Python packages and Helm chart move to 1.2.0.

- Reclaim sealed, packed payloads and completed lease history once every declared work group has settled and audit retention has passed. Configure optional fingerprint and successful native checkpoint windows.
- Inspect admission headroom and reusable coordinator pages over HTTP, gRPC and Prometheus. Forecast capacity with Grafana and the example alert rules.
- Configure storage policies for new or existing PVCs. [Back up the volume before upgrading](docs/deployment.md#upgrade-to-120). Declared work groups persist on disk.

## 1.1.0 - 2026-12-23

Operators can [monitor and drain Spooltail](docs/operations.md) without enabling the dashboard. The broker, CLI, Python packages and Helm chart move to 1.1.0. The 1.0.0 wire contract and volume format are unchanged.

- Scrape operator-protected Prometheus metrics, import a Grafana dashboard and set alerts for disk headroom, stream gaps and unknown Bridge outcomes. Opt into batched OpenTelemetry traces and redacted request logs.
- Probe public, empty `/livez` and `/readyz` responses. SIGINT and SIGTERM drain in-flight calls, stop new claims and close subscriptions.
- [Upgrade the chart and broker together](docs/deployment.md#upgrade-to-110) for the new probes. A production values file requires broker credentials and retains the data PVC.

## 1.0.0 - 2026-12-20

Spooltail can now keep Relayna SDK 1.19.0 Bridge state on the same volume as work and event history. A worker can recover a provider job after a restart without a separate Redis checkpoint store. [Try the recovery walkthrough](docs/bridge.md).

### Bridge workers

- Use [private checkpoints](docs/clients.md#private-bridge-checkpoints) for jobs, external effects, stream cursors and MCP ownership. Compare-and-set writes require TLS and a namespace key. `GetCapabilities` reports which features are enabled.
- Publish progress under a live lease. Native workers can [save a checkpoint and defer, publish progress or complete](docs/clients.md#atomic-bridge-transitions) in one operation. Exact retries return the original receipt.
- [Reserve a dispatch](docs/clients.md#reserve-an-external-effect) under a valid lease and check sealed approval where required. Reconcile an uncertain provider response before retrying. The portable SDK adapter uses ordinary checkpoint reads and conditional writes.

### Operations and recovery

- [Wake deferred jobs](docs/clients.md#signed-job-wake-ups) with signed, deduplicated callbacks. Set concurrency, claim and wake limits per service. [Monitor polling and unknown outcomes](docs/dashboard.md#monitor-bridge-services) without exposing private handles.
- [Bind a volume to one tenant](docs/recovery.md#isolate-a-tenant) and separate operator and worker credentials. The Python client supports SDK-created channels and the CLI reads operator credentials from a file.
- [Run a local standby](docs/recovery.md#start-a-local-standby) that waits for the writer lock, recovers committed work and fences stale workers and stream owners. [Copy a live snapshot](docs/recovery.md#create-an-online-replica) to independent storage. Restore verifies checksums and requires new broker keys. Changes after capture require reconciliation.

### Upgrade from 0.2.0

- [Back up the entire offline volume](docs/deployment.md#upgrade-to-100) before starting the new writer. Existing Redis state stays in Redis. Drain or reconcile outstanding work before switching stores.
- The broker, CLI, Python client, optional native decoder and Helm chart move to 1.0.0. The chart supports a separate replica PVC. Authentication, private checkpoints, service profiles and snapshots are opt-in.

## 0.2.0 - 2026-12-19

- Compare queue backlogs, storage utilization and partition shares in the redesigned [operator dashboard](docs/dashboard.md). Filter queues, task events, dead letters and consumer assignments. The broker serves the compiled Svelte UI without a JavaScript runtime.
- Find [tasks waiting for input](docs/dashboard.md#find-tasks-waiting-for-input) from Overview or a queue. Inspect fallback times, feedback and cancellation requests in Task explorer. The waiting count excludes ordinary retries.
- Use [spooltailctl](docs/cli.md) to register queues, publish messages, monitor work and inspect tasks. Scripts can request JSON output and preview writes with a dry run.
- [Back up the volume](docs/deployment.md#upgrade-to-020) before starting 0.2.0. The broker adds an active deferral flag to leases. Older timer-only deferrals remain under Delayed until the next explicit deferral. The first dashboard startup builds a status index over retained events before accepting connections.
- The broker, CLI and Python packages use 0.2.0. Helm chart 0.3.0 selects this broker by default.

## 0.1.0 - 2026-12-17

- Pair broker 0.1.0 with the 0.1.0 Python client for deferred work. Helm chart 0.2.0 selects this broker by default.
- Exercise restart recovery, idle delivery and stale settlement with the [deferred wake benchmark](docs/verify.md#deferred-work-at-scale).

- Add [voluntary deferral](docs/workers.md#wait-for-user-input) over HTTP, gRPC and Python. Claims report the record's durable `deferrals` count for the work group. Deferred work releases lease capacity without increasing retry metrics.
- Optionally [wake deferred work on feedback or cancellation](docs/workers.md#wake-on-feedback-or-cancellation) with `SPOOLTAIL_WAKE_DEFERRED=1`. The default remains timer-only.
- Back up the entire offline volume before upgrading. The broker adds a `deferrals` column with a default of zero and a nullable `wake_after` offset to existing lease tables. Older brokers use positional lease inserts and cannot claim work on the upgraded volume.

## 0.0.9 - 2026-12-12

### Performance and correctness

- Start leases after selecting and reading the record. An attempt that expires during commit returns a stale lease error and can be reclaimed.
- Skip previously leased prefixes in worker claims and queue statistics. Consider expired leases and due retries in offset order. The first lookup after restart can still scan acknowledged history.
- Wake waiting workers by group and partition. Handle competing workers, cancellations, quota release, lease deadlines and atomic completion across groups. Add a [work history benchmark](benchmarks/README.md#claims-after-a-long-work-history).

### Operator tools and usability

- Enable the embedded [operator dashboard](docs/dashboard.md) with `SPOOLTAIL_DASHBOARD=1`. Inspect traffic, disk, queues, task timelines, dead letters and consumer lag. Confirm a generation before requeuing dead letters. The [terminal inspector](tools/inspect_task.py) is read-only.
- Preserve an optional dead-letter reason across restarts for the current generation. HTTP, gRPC and the Python SDK support it.
- Display CLI help and validate arguments before creating storage. Update the architecture guide, [worker quickstart](examples/worker.py) and [browser reconnect example](examples/watch-task.md).
- Add Helm retention and existing-claim options, startup and readiness checks, and an optional [AKS recovery profile](docs/aks-recovery.md) using zone-redundant disk storage. Chart 0.1.3 still runs a single broker.

### Compatibility and upgrade

- Back up the entire offline volume before updating. The dashboard is disabled by default. Enabling it creates additional indexes and records up to 32 recent lease transitions per work offset. Protect the listener and API because the broker has no built-in authentication.
- Invalid JSON field types now return HTTP 400 instead of 422. HTTP errors include a stable `code`. gRPC reports stale leases in trailing metadata, and the updated Python client also recognizes older brokers' lease errors.
- Upgrade the broker and client together to use failure reasons. Older entries can lack reasons and earlier lease transitions. Existing blocking claims and generation checks remain supported.
- Preserve your existing PVC on upgrade. The AKS profile is for new volumes. Reattaching a replicated disk can cause downtime.

## 0.0.8 - 2026-12-04

### Added

- Wait for work with the `WaitClaim` gRPC method, HTTP `wait_ms`, or the Python client's `claim(..., wait_ms=...)`. Claims wake when work becomes eligible or the wait expires, up to 30 seconds. Delayed retries, lease expiry, and service quotas apply while waiting.
- Publish broker images to GitHub Container Registry from `broker-v` tags.

### Compatibility

- Immediate claims continue to use the original request and response. Use the 0.0.8 broker and Python client together before enabling blocking claims. The new client receives gRPC `UNIMPLEMENTED` when it requests a blocking claim from an older broker.

## 0.0.7 - 2026-12-02

### Added

- Cancel queued and leased tasks through a durable cancellation request. The worker reports the final outcome.
- Inspect dead-lettered work and redrive it into its original work group.
- Configure per-service quotas and fair scheduling. Inspect queue depth, oldest ready age, expired leases, retry rates, and stream consumer lag.
- Use broker-managed stream group membership and partition rebalancing. Checkpoints from a previous owner are fenced after reassignment.
- Send feedback and watch status on a single WebSocket. The broker keeps durable feedback receipts and replays the original receipt for an identical retry.
- Seal feedback before publishing a result. If a newer update wins the race, the worker resolves it and retries the seal. The finalization ID survives broker restart and lease reassignment.

### Compatibility

- Use the 0.0.7 broker and Python client to access feedback sealing. Existing work that never seals feedback can continue to use ordinary completion.
- Keep feedback history available for the lifetime of a steerable task, including replacement worker attempts. A retention gap prevents sealing.
- External stores can deduplicate output writes using the finalization ID as an idempotency key.
