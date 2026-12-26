# Relayna Spooltail

Spooltail is a single-writer Rust broker for durable work queues and replayable topics. Workers share jobs through leases. A status reader can follow one task after a disconnect, while an audit consumer processes every retained status at its own pace.

[Complete and replay a task](docs/quickstart.md) · [Documentation site](https://relayna.github.io/relayna-spooltail/) · [Delivery and recovery](docs/delivery.md) · [Native CLI](docs/cli.md) · [Python client](python/README.md) · [HTTP API](docs/api.md) · [Operator dashboard](docs/dashboard.md) · [Guide index](docs/index.md)

## What's new in 2.0.0

[Run a three-member cluster](docs/cluster.md) with majority commits, automatic leader election and mutual TLS. Voters stream changed blocks and automatically catch up after a restart. There is no fixed replication image size limit. [Deploy replication with Helm or kubectl](docs/kubernetes.md) using three independent PVCs. Standalone and storage-fenced HA remain available.

## Agent workflows in 1.6.0

[Run agent workflows](docs/agents.md) with child tasks, concurrent fan-out, resumable output chunks, spending limits and reverse-order compensation.

## Developer tools in 1.5.0

[Build a TypeScript client or React status view](docs/typescript.md). Follow a task across disconnects, send an approval and [step through its recorded history](docs/dashboard.md#debug-an-execution). For trusted Python handlers, [check the completed result](docs/execution.md#verify-a-completed-execution) using saved step and provider responses.

## Durable execution in 1.4.0

[Write a durable Python task](docs/execution.md) with `@task`. Resume saved steps after a restart, wait for a timer or human approval without holding a lease, and look up uncertain provider writes by request key. [Try the runnable report example](examples/durable_task.py).

## High availability in 1.3.0

[Run one writer on a replicated Kubernetes PVC](docs/ha.md) with automatic recovery after storage fencing. Keep rotating, verified copies on a separate volume, monitor their age and restore onto a new disk with a trusted digest and fresh credentials.

## Bounded storage in 1.2.0

[Reclaim completed work](docs/storage.md#reclaim-completed-work) after every declared group settles it. Set a volume usage limit, [forecast disk pressure](docs/operations.md#forecast-disk-pressure) and configure retention on a [Kubernetes PVC](docs/deployment.md#use-a-kubernetes-pvc). Reclamation is opt-in.

## Production operations in 1.1.0

[Monitor and drain a broker](docs/operations.md) with Prometheus metrics, OpenTelemetry traces, JSON request logs and separate liveness and readiness probes. SIGTERM and Ctrl+C drain HTTP and gRPC requests and close live subscriptions. [Deploy the production profile](docs/deployment.md#install-the-production-profile) with protected access, disk headroom and a retained volume.

## Bridge recovery in 1.0.0

A Relayna SDK 1.19.0 worker can now save a provider job ID in Spooltail, release its lease, and resume polling after a restart. The job ID stays out of public event history. [Run the Bridge walkthrough](docs/bridge.md) or [upgrade from 0.2.0](docs/deployment.md#upgrade-to-100).

- [Use private checkpoints](docs/clients.md#private-bridge-checkpoints) without Redis. Native workers can [commit a checkpoint with a work transition](docs/clients.md#atomic-bridge-transitions) and [reserve an external effect](docs/clients.md#reserve-an-external-effect).
- [Wake jobs with signed callbacks](docs/clients.md#signed-job-wake-ups), cap claim rates and [inspect Bridge operations](docs/dashboard.md#monitor-bridge-services).
- [Protect each tenant](docs/recovery.md#isolate-a-tenant) with separate worker and operator keys. A [local standby](docs/recovery.md#start-a-local-standby) handles process exit on the same volume. A [verified snapshot](docs/recovery.md#create-an-online-replica) restores state through the time of capture.

Build from this checkout for 2.0.0. Authentication is opt-in. Keep the listeners private and use TLS for service credentials.

[![Spooltail Overview showing four tasks waiting for input, storage utilization and the backlog across six queues.](docs/assets/0.2.0/summary.png)](docs/dashboard.md#read-the-overview)

*Local demo with synthetic work. Each tube shows a queue’s share of outstanding deliveries. Storage utilization shows how much space the broker has left. Select **View tasks** to [inspect deferred work](docs/dashboard.md#find-tasks-waiting-for-input).*

## Run one task locally

Use two terminals at the repository root on a Unix host with Rust 1.95 and a C toolchain. This example uses the native CLI from this checkout. It needs no external database, credentials or Relayna services.

**Terminal 1** builds the broker and starts it on loopback with disposable storage. Use a clean shell without existing `SPOOLTAIL_*` settings.

```sh
cargo build --release --locked
./target/release/spooltail --version
demo_data=$(mktemp -d)
SPOOLTAIL_DATA="${demo_data:?}" SPOOLTAIL_LISTEN=127.0.0.1:22473 \
  SPOOLTAIL_DASHBOARD=1 ./target/release/spooltail
```

Wait for `Listening 127.0.0.1:22473`. If the bind fails, stop and choose an unused port in both terminals. Never send this example to an unknown listener.

**Terminal 2** builds the [CLI](docs/cli.md), registers a queue and submits a job. The PATH change applies only to this shell.

```sh
cargo build --release --locked --manifest-path cli/Cargo.toml
export PATH="$PWD/cli/target/release:$PATH"
export SPOOLTAIL_BROKER=http://127.0.0.1:22473
spooltailctl doctor
spooltailctl queue create jobs workers
spooltailctl publish jobs --task-id T7 --event-id queued --message 'Resize image'
spooltailctl monitor --once
spooltailctl --json work claim jobs workers --lease-ms 60000
```

On a fresh directory the claim has offset 1 and generation 1. Verify these values before completing the example job within the lease.

```sh
spooltailctl work complete jobs workers --offset 1 --generation 1 --status-topic status \
  '{"task_id":"T7","event_id":"done","status":"completed"}'
spooltailctl task inspect T7
spooltailctl --json queue show jobs workers
```

Look for the completed event and a queue depth of zero. Open [Task explorer](http://127.0.0.1:22473/dashboard/#tasks) to inspect T7. Stop the broker with Ctrl+C in terminal 1. Keep the directory for a restart or remove only that temporary directory after the writer exits. The [Python worker example](examples/worker.py) also demonstrates SSE replay.

## What survives a restart?

![A worker completes a jobs lease and appends E42. The audit group and browser each resume independently on status.](docs/assets/delivery.svg)

| Reader | Durable progress | Recovery |
| --- | --- | --- |
| Worker | A lease generation and settlement per work group and record | An expired lease can be reclaimed. Stop the stale worker and deduplicate external effects. |
| Stream consumer | A numeric checkpoint per topic and group, optionally per partition | Commit a consecutive prefix after applying its effects. Uncommitted records can repeat. |
| Task view | The client saves an event ID for one topic and task | Replay strictly after that ID. Resolve a history gap before advancing. |

The [illustrated walkthrough](docs/quickstart.md) uses the Python client from this checkout, stops and restarts the broker, and checks the same result over HTTP and SSE. For recovery, keep the entire offline directory. The journal alone cannot restore all SQLite lease and checkpoint state.

## Find the right guide

- **Build a client** with [gRPC, SSE or WebSocket](docs/clients.md), [the Protobuf contract](proto/spooltail/v1/spooltail.proto) and [the worker lifecycle](docs/workers.md).
- **Monitor queues** in a [terminal](docs/dashboard.md#monitor-queues-in-a-terminal) with `spooltailctl monitor --queue jobs workers` or use the [Svelte dashboard](docs/dashboard.md).
- **Operate the broker** with [partition placement](docs/partitions.md), [retention and disk limits](docs/storage.md), [Docker and Helm](docs/deployment.md) or [AKS recovery](docs/aks-recovery.md).
- **Evaluate Spooltail** with [storage design](docs/design.md), [acceptance criteria](docs/expectations.md), [benchmarks](benchmarks/README.md) and the [changelog](CHANGELOG.md).
- **Integrate with Relayna** through the [SDK task service](https://github.com/Relayna/relayna-sdk), [Gateway](https://github.com/Relayna/relayna-gateway) and [Studio](https://github.com/Relayna/relayna-studio). The [Relayna map](https://github.com/Relayna/relayna) covers the complete stack.

## Verify

Run the strict documentation build from the repository root with uv. See [verification](docs/verify.md) for local preview, broker tests, SDK checks and recovery suites.

```sh
uv run --no-project --python 3.11 --with-requirements requirements-docs.txt mkdocs build --strict
```
