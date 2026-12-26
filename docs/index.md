# Relayna Spooltail

Spooltail uses one writer with local, storage-fenced or replicated state. A pool of workers can share a queue while other readers replay status independently. Start with [one task from publish to restart](quickstart.md) or [choose a delivery model](delivery.md).

[![Spooltail Overview with six queues, a storage meter and four tasks waiting for input.](assets/0.2.0/summary.png)](dashboard.md#read-the-overview)

*The [operator dashboard](dashboard.md) shows which queues hold the most work and which tasks need a response. This local demo uses synthetic messages.*

## Where to start

| Goal | Guide |
| --- | --- |
| Coordinate agent tasks | [Fan-out, streaming, budgets and recovery](agents.md) |
| Build a web application | [TypeScript and React](typescript.md) · [Debug an execution](dashboard.md#debug-an-execution) |
| Run a durable Python handler | [Tasks, timers, approvals and provider recovery](execution.md) · [Upgrade to 1.4.0](deployment.md#upgrade-to-140) |
| Resume a Bridge job after a restart | [Bridge walkthrough](bridge.md) · [SDK integration](clients.md#private-bridge-checkpoints) |
| Operate three independent voters | [Quorum commits and rolling upgrades](cluster.md) |
| Recover after a host or disk failure | [Single-writer high availability](ha.md) · [Upgrade to 1.3.0](deployment.md#upgrade-to-130) |
| Protect tenant data and recover a broker | [Access, standby and snapshots](recovery.md) · [Upgrade to 1.0.0](deployment.md#upgrade-to-100) |
| Operate queues without a browser | [Native CLI and JSON output](cli.md) |
| Run a worker and see its result | [Local walkthrough](quickstart.md) · [Python client](clients.md#python-client) |
| Resume a browser or service | [SSE and WebSocket](clients.md#try-replay-with-curl-or-websocket) · [gRPC](clients.md#enable-grpc) · [HTTP routes and errors](api.md) |
| Settle work or handle cancellation | [Worker lifecycle](workers.md) · [Leases and retries](delivery.md#finish-a-job) |
| Troubleshoot a stalled task | [Dashboard and read-only inspector](dashboard.md) · [Stream lag and service quotas](partitions.md) |
| Plan storage and recovery | [Retention and packing](storage.md) · [Docker and Helm](deployment.md) · [AKS recovery](aks-recovery.md) |
| Understand or change the implementation | [Interactive architecture](spooltail-architecture.html) · [Storage design](design.md) · [Acceptance plan](expectations.md) · [Run checks](verify.md) |

When reading the repository directly, open the interactive HTML file locally. To run the searchable site, follow [Build the documentation](verify.md#build-the-documentation).

## Version and scope

The walkthrough uses **2.0.0 from source**. The [0.1.0 release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.1.0) includes the Python wheel, native decoder source, broker archive and Helm chart 0.2.0. For Bridge support, build the broker and Python client from this checkout.

| Version | What to check |
| --- | --- |
| Broker, CLI and SDKs 2.0.0 | [Three-member replication](cluster.md) · [Upgrade](deployment.md#upgrade-to-200) |
| Broker, CLI and SDKs 1.6.0 | [Run agent workflows](agents.md) · [Upgrade](deployment.md#upgrade-to-160) |
| Broker, CLI and SDKs 1.5.0 | [Follow a task in React](typescript.md#render-live-status) or [check a completed execution](execution.md#verify-a-completed-execution). |
| Broker, CLI and Python client 1.4.0 | [Run durable Python tasks and recover uncertain writes](execution.md). |
| Broker, CLI and Python client 1.3.0 | [Recover a fenced writer, monitor recovery copies and restore a lost disk](ha.md). |
| Broker, CLI and Python client 1.2.0 | [Reclaim completed work](storage.md#reclaim-completed-work) and [forecast disk pressure](operations.md#forecast-disk-pressure). |
| Broker, CLI and Python client 1.1.0 | [Monitor requests, configure traces and drain the broker](operations.md). |
| Broker, CLI and Python client 1.0.0 | [Protect a tenant, start a standby and verify replicas](recovery.md). |
| Broker, CLI and Python client 0.5.0 | [Configure limits and webhook wake-ups](clients.md#bridge-service-profiles) and [monitor Bridge operations](dashboard.md#monitor-bridge-services). |
| Broker, CLI and Python client 0.4.0 | [Upgrade the volume](deployment.md#upgrade-to-040) before using [atomic Bridge transitions](clients.md#atomic-bridge-transitions). |
| Broker and Python client 0.3.0 | [Configure private checkpoints](clients.md#private-bridge-checkpoints) over TLS. |
| Broker, CLI and Python client 0.2.0 | [Back up the volume](deployment.md#upgrade-to-020). Allow time for the first dashboard startup to index retained events. |
| Broker and Python client 0.1.0 | Workers can [defer work and wake on feedback](workers.md#wait-for-user-input). |
| Broker and Python client 0.0.9 | The dashboard is opt-in. Upgrade both for dead-letter reasons. Earlier events can lack reasons or lease history. |
| 0.0.8 | Blocking claims require `WaitClaim`. Use an immediate claim with older brokers. |
| 0.0.7 | Feedback sealing needs support on both sides. Keep the feedback history through finalization. |
| Helm chart 2.0.0 | The chart in this checkout defaults to broker 2.0.0. Supply a locally built image until that version is published. |

See the [changelog](https://github.com/Relayna/relayna-spooltail/blob/main/CHANGELOG.md) for upgrade details. The `spooltail.v1` schema names the gRPC service contract. The portable `relayna-spooltail` wheel provides the async client. The optional native decoder accelerates selected replay reads.

**Deployment limits.** Run one writer per data directory. Broker authentication is opt-in. Restrict access to the HTTP API, dashboard and gRPC listener. The dashboard can expose payloads and requeue work. Disk replication still requires a single broker and downtime during reattachment. The standby handles local process failure only. Snapshot recovery can lose later writes.

## Where Relayna fits

The [Relayna SDK](https://github.com/Relayna/relayna-sdk) owns task envelopes, HTTP task services and worker integration. [Gateway](https://github.com/Relayna/relayna-gateway) governs service access and [Studio](https://github.com/Relayna/relayna-studio) supports investigation across services. Use [Relayna Deploy](https://github.com/Relayna/relayna-deploy) for stack profiles and [Relayna Examples](https://github.com/Relayna/relayna-examples) for integrated examples. The [component map](https://github.com/Relayna/relayna) describes the wider system.
