# Changelog

## Unreleased

### 1.0.0

- [Bind each protected volume to a tenant](docs/recovery.md#isolate-a-tenant). Use separate worker and operator keys, plus per-namespace checkpoint credentials. The Python client supports SDK-created channels and the CLI reads operator credentials from a file.
- [Run a local standby](docs/recovery.md#start-a-local-standby) that waits for exclusive access, recovers committed work and fences stale workers and stream owners.
- Create [point-in-time replicas](docs/recovery.md#create-an-online-replica) from a live broker. Verify checksums and rotate broker keys when restoring to a new directory. Reconcile changes newer than the snapshot.
- [Back up before upgrading](docs/deployment.md#upgrade-to-100). Helm chart 1.0.0 selects broker 1.0.0 and supports a separate replica PVC. The default deployment still has one writer and anonymous access.

### 0.5.0

- [Wake deferred SDK jobs](docs/clients.md#signed-job-wake-ups) with a signed hint. The broker remembers delivery IDs and advances the next poll under a new lease.
- Set concurrent lease, rolling claim and webhook limits per service. [Monitor Bridge operations](docs/dashboard.md#monitor-bridge-services) without publishing provider handles or checkpoint values.
- [Back up the volume](docs/deployment.md#upgrade-to-050) before upgrading. Chart 0.6.0 selects broker 0.5.0. Profiles and wake endpoints are disabled by default.

### 0.4.0

- [Commit private Bridge state](docs/clients.md#atomic-bridge-transitions) with a counted deferral, progress event or terminal settlement. Exact retries recover their original receipts.
- [Reserve an external effect](docs/clients.md#reserve-an-external-effect) once under a live work lease. Verify sealed approval when required and serialize reservations with cancellation. Reconcile unknown outcomes with the provider.
- [Back up the volume](docs/deployment.md#upgrade-to-040) before upgrading. Chart 0.5.0 selects broker 0.4.0. The new methods require explicit adoption by native workers.

### 0.3.0

- Store [private Bridge checkpoints](docs/clients.md#private-bridge-checkpoints) over TLS in authenticated namespaces. Pass `SpooltailCheckpointStore` to Relayna SDK 1.19.0 for jobs, external effects, streams or MCP task ownership.
- Discover broker features with `GetCapabilities`. Publish nonterminal updates with `PublishProgress` to reject stale worker generations without settling the lease.
- [Back up the volume](docs/deployment.md#upgrade-to-030) before starting 0.3.0. The broker adds a coordinator table. Chart 0.4.0 supports an optional existing Secret for checkpoint credentials and TLS.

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
