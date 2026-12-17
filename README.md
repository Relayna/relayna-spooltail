# Relayna Spooltail

Spooltail is a single-node Rust broker for durable work queues and replayable topics. Workers share jobs through leases. A status reader can follow one task after a disconnect, while an audit consumer processes every retained status at its own pace.

[Complete and replay a task](docs/quickstart.md) · [Documentation site](https://relayna.github.io/relayna-spooltail/) · [Delivery and recovery](docs/delivery.md) · [Python client](python/README.md) · [HTTP API](docs/api.md) · [Operator dashboard](docs/dashboard.md) · [Guide index](docs/index.md)

**Source version 0.1.0** adds [deferred claims and control messages](docs/workers.md#wait-for-user-input). [Back up the volume](docs/deployment.md#upgrade-to-010) before the first start. The broker migrates the lease table on open.

**[Release 0.0.9](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.9)** includes the Python wheel, optional native decoder source, Linux amd64 broker image archive and Helm chart 0.1.3. The broker remains a prototype. It has one writer per data directory, no built-in authentication, no broker replication and no automatic failover. Keep both listeners private.

## Run one task locally

Use two terminals at the repository root on a Unix host with Rust 1.95, a C toolchain and Python 3.11+. This HTTP example uses the Python standard library. It needs no external database, credentials or Relayna services.

**Terminal 1** builds the broker and starts it on loopback with disposable storage. Use a clean shell without existing `SPOOLTAIL_*` settings.

```sh
cargo build --release --locked
./target/release/spooltail --version
demo_data=$(mktemp -d)
SPOOLTAIL_DATA="${demo_data:?}" SPOOLTAIL_LISTEN=127.0.0.1:22473 \
  SPOOLTAIL_DASHBOARD=1 ./target/release/spooltail
```

Wait for `Listening 127.0.0.1:22473`. If the bind fails, stop and choose an unused port in both terminals. Never send this example to an unknown listener.

**Terminal 2** runs the [example worker](examples/worker.py).

```sh
python3 examples/worker.py http://127.0.0.1:22473
```

Look for a claim with a generated task ID, a completion offset, then `event: ready` and one `event: status` with `id: done`. The worker published a running status, acknowledged its lease and published the result atomically, then resumed over SSE after `started`. Open [Task explorer](http://127.0.0.1:22473/dashboard/#tasks) to find the ID. Stop the broker with Ctrl+C in terminal 1. Keep the directory for a restart or remove only that temporary directory after the writer exits.

## What survives a restart?

![A worker completes a jobs lease and appends E42. The audit group and browser each resume independently on status.](docs/assets/delivery.svg)

| Reader | Durable progress | Recovery |
| --- | --- | --- |
| Worker | A lease generation and settlement per work group and record | An expired lease can be reclaimed. Stop the stale worker and deduplicate external effects. |
| Stream consumer | A numeric checkpoint per topic and group, optionally per partition | Commit a consecutive prefix after applying its effects. Uncommitted records can repeat. |
| Task view | The client saves an event ID for one topic and task | Replay strictly after that ID. Resolve a history gap before advancing. |

The [illustrated walkthrough](docs/quickstart.md) uses the released gRPC wheel, stops and restarts the broker, and checks the same result over HTTP and SSE. For recovery, keep the entire offline directory. The journal alone cannot restore all SQLite lease and checkpoint state.

[![Spooltail Task explorer showing the completed and running statuses for T7 and its settled worker lease.](docs/assets/0.0.9/tasks.png)](docs/quickstart.md#inspect-the-task)

*Spooltail 0.0.9, local gRPC walkthrough at `4abd9ac`. The fixed task T7 makes the lease and status offsets easy to compare. The HTTP example above generates a new ID each time.*

## Find the right guide

- **Build a client** with [gRPC, SSE or WebSocket](docs/clients.md), [the Protobuf contract](proto/spooltail/v1/spooltail.proto) and [the worker lifecycle](docs/workers.md).
- **Operate the broker** with [queue inspection](docs/dashboard.md), [partition placement](docs/partitions.md), [retention and disk limits](docs/storage.md), [Docker and Helm](docs/deployment.md) or [AKS recovery](docs/aks-recovery.md).
- **Evaluate the prototype** with [storage design](docs/design.md), [acceptance criteria](docs/expectations.md), [benchmarks](benchmarks/README.md) and the [changelog](CHANGELOG.md).
- **Integrate with Relayna** through the [SDK task service](https://github.com/Relayna/relayna-sdk), [Gateway](https://github.com/Relayna/relayna-gateway) and [Studio](https://github.com/Relayna/relayna-studio). The [Relayna map](https://github.com/Relayna/relayna) covers the complete stack.

## Verify

Run the strict documentation build from the repository root with uv. See [verification](docs/verify.md) for local preview, broker tests, SDK checks and recovery suites.

```sh
uv run --no-project --python 3.11 --with-requirements requirements-docs.txt mkdocs build --strict
```
