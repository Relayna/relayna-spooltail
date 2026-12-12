# Relayna Spooltail

Spooltail is a standalone Rust broker for durable task queues and replayable topics. A worker can lease the next task, an audit service can replay the topic from its own cursor, and a browser can resume one task’s history over SSE or WebSocket.

## Prototype status

The [architecture guide](docs/spooltail-architecture.html) follows a task through the broker, storage and reconnect flow. Open the HTML file locally to explore each step.

The single-node prototype runs one broker process with one persistent directory. It stores events in per-partition journal segments and keeps the shared index, worker leases, and consumer checkpoints in embedded SQLite.

- **Task replay.** Clients resumed from SSE to WebSocket and from WebSocket to SSE across broker restarts. With 800,000 events indexed, the broker replayed zero journal frames at startup and read one event payload to return the selected task’s first missed status.
- **Worker recovery.** A second worker reclaimed an expired lease. The broker rejected the first worker’s late acknowledgement, and an independent audit subscriber resumed from its own checkpoint.
- **Publish recovery.** When the broker stopped after the journal write and before the index commit, it recovered the event on restart. Retrying the publish with the same event ID left one history entry.
- **Atomic task completion.** A worker can acknowledge its claim and publish a terminal status in one request. After a crash, retrying the same completion returns the original status offset.
- **Service and browser listeners.** A broker can serve gRPC over TLS and HTTP/SSE at the same time, using the same journal, leases, cursors, and live notifications.

The [native Python client](#python-client) is distributed through GitHub Releases. Multi-broker replication, automatic broker failover, general work-topic payload reclamation and an adapter for the existing Relayna SDK remain open. The optional [AKS profile](docs/aks-recovery.md) replicates the disk across zones and still runs a single writer. [Audit-only topics](#retire-expired-audit-only-payloads) support payload retirement. The [local RabbitMQ and Redis benchmark](benchmarks/README.md) compares status recovery and task completion with the Relayna SDK. A [random-read benchmark](benchmarks/random-reads.md) measures latest status and recent history by task ID. AKS measurements remain open. See the [acceptance cases and benchmark plan](docs/expectations.md).

## Run the prototype

Use a Unix host with a Rust toolchain (tested with 1.95). Build and start the broker from this checkout.

```sh
cargo build --release --locked
./target/release/spooltail --help
SPOOLTAIL_DATA=./data SPOOLTAIL_LISTEN=127.0.0.1:7474 ./target/release/spooltail
```

### Inspect the broker

Set `SPOOLTAIL_DASHBOARD=1` when starting the broker, then open
[the dashboard](http://127.0.0.1:7474/dashboard/) to inspect traffic, queue
depth, task history, dead letters and stream consumers. To try it locally,
run the worker example below against the same process. The dashboard is off
by default. Keep it on loopback or behind an authenticated gateway that also
protects the broker API. Operators can see task payloads and redrive work.

The [operator guide](docs/dashboard.md) covers filtering, timing, history limits
and how to investigate a stuck task. Workers on HTTP, gRPC or the Python SDK
can include a short `reason` when dead-lettering a task.

### Run a worker and resume its task

In another terminal in this checkout, run the [worker example](examples/worker.py) with Python 3.11 or later. It uses HTTP and the Python standard library.

```sh
python3 examples/worker.py
```

Each run publishes a task to an isolated demo topic, waits up to five seconds for a claim, publishes a running status and atomically completes the lease with the result. The example reconnects over SSE with the last seen event ID, `started`. Expect the claim and completion offsets followed by `event: ready` and one `event: status` with `id: done`. For an async gRPC worker, see the [Python SDK example](python/README.md#use-the-client).

With the dashboard enabled, replace the value of `task` with the ID printed by the example. The [read-only inspector](docs/dashboard.md#inspect-from-a-terminal) prints the same task’s queue health, event IDs and lease history.

```sh
task=YOUR_PRINTED_TASK_ID
python3 tools/inspect_task.py "$task" --work-topic "demo.tasks.$task" --group workers --status-topic demo.status
```

### Try replay with curl or WebSocket

Publish two records and resume after the first. The terminal status closes this subscription.

```sh
curl -sS -H 'Content-Type: application/json' http://127.0.0.1:7474/topics/status/records \
  -d '{"task_id":"T7","event_id":"E41","status":"running"}'
curl -sS -H 'Content-Type: application/json' http://127.0.0.1:7474/topics/status/records \
  -d '{"task_id":"T7","event_id":"E42","status":"completed"}'
curl -N -H 'Last-Event-ID: E41' http://127.0.0.1:7474/topics/status/tasks/T7/events
```

For the same replay over WebSocket, connect to `ws://127.0.0.1:7474/ws` and send this JSON text frame.

```json
{"op":"subscribe","topic":"status","task_id":"T7","after":"E41"}
```

Both transports send `ready` and then the original `E42` payload. A WebSocket wraps it as `{"type":"status","topic":"status","task_id":"T7","data":{...}}`. A terminal event ends that task’s subscription. Other subscriptions on the socket continue. Resuming from the latest retained event written by atomic task completion returns `ready` and ends the subscription without repeating the result. Clients can read latest status to recover the terminal result. A browser SSE client should close its EventSource after a terminal event or an explicit gap. If a saved cursor may already point to the terminal event, read `/latest` before reopening the stream. After a gap, fetch `/history` without a cursor to include the earliest retained event. Resume from the last event you processed.

The [browser example](examples/watch-task.md) runs this replay with EventSource and handles disconnects, terminal cursors and gaps.

### Send feedback to a running task

On the same WebSocket that watches the task's status, send a `send_control` command using the service's work, status, and feedback topics. Use three distinct topics and keep the entire WebSocket message within 8 KiB.

```json
{
  "op": "send_control",
  "task_topic": "translation.tasks",
  "status_topic": "translation.status",
  "control_topic": "translation.feedback",
  "task_id": "T7",
  "feedback_id": "F1",
  "payload": {"glossary": {"book": "livre"}}
}
```

After recording the feedback durably, Spooltail sends a `control_accepted` receipt. Feed events can arrive before or after this reply. The `data` field includes `partition` for a nonzero partition.

```json
{"type":"control_accepted","topic":"translation.feedback","task_id":"T7","feedback_id":"F1","data":{"offset":42}}
```

The worker reads the feedback topic for `T7` through `Subscribe` or history using its existing transport. Each record holds `task_id`, `event_id` (the `feedback_id`), and `payload`. A replacement worker can resume after the last applied event ID. The service defines how to apply feedback and can report an applied or rejected outcome containing the same feedback ID through its normal status feed.

Retry the same command if the connection drops before the receipt arrives. The same ID and payload return the original position, including after completion while the work record and receipt remain available. Changing the payload for that ID or sending new feedback after a retained terminal status returns a WebSocket `error` with `status: 409`. An unknown task on the supplied work topic returns `404`. Errors for parsed feedback commands echo the control topic, task ID, and feedback ID.

For browser writes, the WebSocket upgrade's `Origin` authority must match its `Host` header. Native clients can connect without an `Origin` header. The listener uses the same trusted deployment boundary as the broker's HTTP append API. Deployments exposing the WebSocket to end users should authenticate them and enforce task and topic access at their gateway.

### Run the broker in Docker

After the 0.0.9 image is published, pull the Linux amd64 broker from GitHub Container Registry and use a named volume for its journal and SQLite index. For an unreleased checkout, build locally with `docker build -t spooltail:local .` and use that image in the run command.

```sh
docker pull ghcr.io/relayna/relayna-spooltail:0.0.9
docker run --rm --name spooltail \
  --mount type=volume,source=spooltail-data,target=/data \
  -p 127.0.0.1:7474:7474 -p 127.0.0.1:7443:7443 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 -e SPOOLTAIL_GRPC_TLS=off \
  ghcr.io/relayna/relayna-spooltail:0.0.9
```

The image runs as UID/GID 10001. If you bind-mount a directory at `/data`, give that user write access. Use `docker run --rm ghcr.io/relayna/relayna-spooltail:0.0.9 --version` to check the broker version. See the [changelog](CHANGELOG.md) for the matching release notes.

The [Helm chart](deploy/helm/spooltail) uses one broker, one PVC, and an internal service with plaintext gRPC on port 7443 for a trusted local cluster. The chart pins the broker tag via its app version. SDK services in the same namespace can connect to `spooltail:7443`. Configure `persistence.storageClassName` if the cluster has no default. Helm uninstall removes the chart-managed PVC by default. Set `persistence.keep=true` to retain it, or use `persistence.existingClaim` for an exclusive existing claim. See the [AKS recovery guide](docs/aks-recovery.md) for optional zone-redundant storage, safe upgrades, backup and failover drills.

```sh
helm upgrade --install spooltail deploy/helm/spooltail \
  --set image.repository=ghcr.io/relayna/relayna-spooltail
```

The [broker build workflow](.github/workflows/broker-build.yml) publishes the tested image to GHCR on `broker-v<version>` tag pushes. It publishes the full version, updates the major.minor tag for the newest patch in that series, and updates `latest` for the newest broker version. To publish an existing tag, run the workflow from the default branch with the `broker_tag` input. After the first push, set the package visibility to Public for anonymous pulls. Python SDK releases use separate `v<version>` tags.

The workflow also uploads the image archive and Helm chart as Actions artifacts. For offline use, load the archive with `docker load -i spooltail-broker-0.0.9-linux-amd64.tar.gz` and use the local image tag `relayna-spooltail:0.0.9`. Run the workflow without a tag input to package the selected ref.

### Enable gRPC

Set `SPOOLTAIL_GRPC_LISTEN` to enable the TCP listener. TLS is on by default and can be selected explicitly with `SPOOLTAIL_GRPC_TLS=on`. Set `SPOOLTAIL_GRPC_TLS_CERT` to a PEM certificate chain whose leaf covers the broker hostname and `SPOOLTAIL_GRPC_TLS_KEY` to its PEM private key. The browser HTTP listener uses `SPOOLTAIL_LISTEN` independently.

```sh
SPOOLTAIL_DATA=./data \
  SPOOLTAIL_LISTEN=127.0.0.1:7474 \
  SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 \
  SPOOLTAIL_GRPC_TLS_CERT=./server.pem \
  SPOOLTAIL_GRPC_TLS_KEY=./server-key.pem \
  ./target/release/spooltail

grpcurl -cacert ./ca.pem -import-path proto/spooltail/v1 -proto spooltail.proto \
  -d '{}' localhost:7443 spooltail.v1.Spooltail/Ping
```

For plaintext gRPC, set `SPOOLTAIL_GRPC_TLS=off` and leave both certificate settings unset. Use a plaintext client channel, such as `grpc.aio.insecure_channel` or `grpcurl -plaintext`.

```sh
SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 SPOOLTAIL_GRPC_TLS=off \
  ./target/release/spooltail
```

Generate client stubs from the [Spooltail v1 Protobuf schema](proto/spooltail/v1/spooltail.proto). Service clients use `Append`, `Latest`, `History`, `Subscribe`, `Claim`, `Settle`, `SealFeedback`, `Complete`, and `RequestCancellation`. Stream groups can use `Next` and `Commit` for one record at a time, or `NextBatch` and `CommitBatch` for a page. `Ping` checks the connection and `Stats` reports broker counters. Event fields retain their JSON encoding inside the Protobuf messages. `Claim` and `Next` return an absent record when there is nothing to deliver.

`NextBatch` returns the group's saved checkpoint and up to 32 records by default. Request 1 to 64 records. Each encoded response is capped at 2 MiB, so a page can contain fewer records than requested. After processing a consecutive prefix, pass the returned checkpoint as `after`, the last processed record's offset as `through`, and the number of processed records as `count` to `CommitBatch`. The broker advances the checkpoint durably in its embedded SQLite database. A retry succeeds while the checkpoint is still at `through`. Fetch again after a checkpoint conflict. An empty page needs no commit.

Batch operations share the same replay checkpoints and partition scope as single-record operations. The application assigns one logical reader per checkpoint and applies downstream effects durably before committing. A crash between applying effects and checkpointing can redeliver records. Use stable event IDs for idempotent effects.

`ReadAfterBatch` reads a bounded page in topic offset order for consumers that persist their own cursors. Omit `after` to start at the first retained record. An explicit offset behind the retention floor returns a failed precondition. The RPC uses the same page bounds as `NextBatch`, with replay progress owned by the caller. The [Python SDK audit timeline](python/README.md#audit-a-task) uses this operation to save consumer outcomes and replay progress together in local SQLite.

`AuditHistory` reads a task's original inputs across the journal and the Zstd archive. Omit `through` on the first page to capture the latest retained offset. Pass that offset and the last event ID as `through` and `after` for each subsequent page. Responses contain up to 64 records and at most 2 MiB. An expired event ID returns the same gap metadata as `History`. The Python SDK uses this RPC to join inputs with local outcomes.

History and subscriptions take the same exclusive event ID cursor as HTTP/SSE. A unary history gap returns `FAILED_PRECONDITION` with `spooltail-earliest-event-id-bin` trailing metadata when a retained event exists. The metadata value is the UTF-8 event ID. A streaming gap carries `earliest_event_id` in its JSON body. The TLS listener authenticates the broker to its clients.

## Python client

Install the `relayna-spooltail` wheel from [GitHub Releases](https://github.com/Relayna/relayna-spooltail/releases). The [Python SDK quickstart](python/README.md) shows how to install it into a Relayna environment and use the native client to publish and complete work. For saved-offset consumers, see [when to use the native decoder or a numeric projection](python/README.md#choosing-a-replay-reader).

### Relayna task services

Configure a work topic, a status topic, and one shared worker group per task service. The SDK task service owns the task envelope and exposes client-facing submit, status, history, and events routes. Gateway and Studio can use those routes while Spooltail durably stores the work and status events.

The SDK publishes a single work event for each task ID. Concurrent publishes of identical content return the same offset. If a retry uses a new server-generated timestamp, the broker reports a content conflict. A service using a single work event per task can use `Latest` on the work topic to compare the original request with the stored event. When a worker loses its lease, another worker in the same group can reclaim the work. The broker fences stale completion and writes the active claim's terminal result atomically.

## Broker operations

| Method and path | Behavior |
| --- | --- |
| `POST /topics/{topic}/records` | Append a JSON object with string `task_id` and `event_id`. Returns its offset after durable append and index commit. |
| `GET /topics/{topic}/tasks/{task}/latest` | Return `{offset,event}` or HTTP 404. |
| `GET /topics/{topic}/tasks/{task}/history?after=E41` | Return up to 64 retained records in order. For the next page, pass the last record’s event ID. An empty array means caught up. |
| `GET /topics/{topic}/tasks/{task}/events` | SSE, with an exclusive `Last-Event-ID` cursor or an initial `?after=` value. The header takes precedence. |
| `POST /topics/{work_topic}/tasks/{task}/cancel` | Send `{"status_topic":"status","cancel_topic":"control"}`. Returns HTTP 202 and the durable cancellation intent offset. |
| `GET /ws` | WebSocket upgrade. Send `subscribe` or `unsubscribe` for up to 32 task subscriptions per socket. Send `send_control` to record durable feedback for a task. |
| `GET /topics/{topic}/streams/{group}/next` | Read one record after this group’s durable checkpoint. Returns JSON `null` when caught up. |
| `POST /topics/{topic}/streams/{group}/commit` | Send `{"offset":42}` after processing. Advances through consecutive records of this topic. |
| `POST /topics/{topic}/work/{group}/claim` | Send `{"lease_ms":30000}`. Returns `{record,generation,lease_until_ms}` or JSON `null`. |
| `GET /topics/{topic}/work/{group}/stats` | Inspect queue depth, oldest ready age, expired leases, and retry rates. Optionally filter by `partition` and `owner_service`. |
| `GET /topics/{topic}/streams/{group}/lag` | Count retained records behind a group checkpoint. Pass `partition` for a partition-scoped group. |
| `POST /topics/{topic}/streams/{group}/members` | Join a managed stream group with `member_id` and `lease_ms`. Returns the member epoch, deadline, and assigned partitions. |
| `POST /topics/{topic}/streams/{group}/members/{member_epoch}/heartbeat` | Renew membership and return the current partition assignments. |
| `DELETE /topics/{topic}/streams/{group}/members/{member_epoch}` | Leave the group and redistribute the member's partitions. |
| `POST /topics/{topic}/work/{group}/settle` | Send the claimed `offset`, `generation`, and an `action` of `ack`, `renew`, `retry`, or `dead-letter`. Set `delay_ms` for renewal or delayed retry. Only `dead-letter` accepts an optional nonblank `reason` of up to 1,024 UTF-8 bytes. Stale settlements return HTTP 409. |
| `GET /topics/{topic}/work/{group}/dead-letters` | List summaries for the group's dead-lettered work. Use optional `after` and `limit` query parameters. |
| `GET /topics/{topic}/work/{group}/dead-letters/{offset}` | Read the original record and dead-letter generation. Returns HTTP 404 if the entry is absent. |
| `POST /topics/{topic}/work/{group}/dead-letters/{offset}/redrive` | Send `{"generation":3}` for the dead-letter generation to requeue. Returns `{"ok":true}` after durable acceptance. |
| `POST /topics/{topic}/work/{group}/seal-feedback` | Close feedback admission before finalizing. Send the lease `offset` and `generation`, `status_topic`, `control_topic`, and the last resolved feedback ID as `after`. Returns a durable `finalization_id`. |
| `POST /topics/{topic}/work/{group}/complete` | Acknowledge the claim and append its terminal event to `status_topic` atomically. Include `finalization_id` for successful completion of a sealed task. Returns the status record’s `offset`. |
| `GET /stats` | Process counters and journal storage statistics. |

Long-running workers can pass `wait_ms` (0–30,000) in the HTTP claim body or
use the gRPC `WaitClaim` RPC. An empty claim sleeps until work changes, a
lease or retry becomes eligible, or the wait expires. Timeouts return the
normal empty claim. Partition selection, quotas, and generation fencing apply
on every acquisition. Omitting the wait keeps one-shot HTTP and gRPC claims
immediate.

The lease starts after selection and payload retrieval. If it expires during the database commit, the broker reports `stale_lease` and the work is eligible for a new claim. Allow for commit, network, processing and settlement time. A short wait bounds parking time and cannot cap total request latency. See [claim measurements and first-use costs](benchmarks/README.md#claims-after-a-long-work-history).

Without a cursor, history starts at the first retained event for the task. Streaming clients receive a `gap` with `earliest_event_id` if an ID is unknown or outside retention. An empty retained history gives a null earliest ID. For the offline retention experiment, stop the broker and run `SPOOLTAIL_DATA=./data ./target/release/spooltail expire-before status 42`. This sets a logical floor for readers. Lease state and physical bytes are retained.

Identifiers are scoped by topic and task. Retrying an unchanged JSON event with the same ID returns its original offset. Reusing that ID with a different payload returns HTTP 409. This prototype’s HTTP routes are experimental. Use loopback and synthetic inputs while it lacks authentication and a released SDK adapter.

### Handle request errors

HTTP errors carry a stable `code` and a human-readable `error`. For example, a failed acknowledgement can return HTTP 409 with `{"code":"stale_lease","error":"lease expired, settled or superseded"}`. Branch on the code. Message wording may change.

| Status | Code | Recovery |
| --- | --- | --- |
| 400 | `invalid_argument` | Check the request body, path and query parameters. Both JSON type errors and out-of-range values use 400. |
| 404 / 405 | `not_found` / `method_not_allowed` | Check the resource, route and HTTP method. |
| 409 | `stale_lease` | Stop work on that lease. Only an active lease can settle the task. |
| 409 | `feedback_pending` | Resolve newer feedback before sealing again. |
| 409 | `conflict` | Check the event payload, generation or checkpoint before retrying. |
| 410 | `cursor_gap` | Read `earliest_event_id` and recover from retained history. It can be null. |
| 413 / 415 | `payload_too_large` / `unsupported_media_type` | Keep the HTTP body within 1 MiB and send JSON with `Content-Type: application/json`. |
| 429 | `service_quota` | Back off and retry when the service has capacity. |
| 500 / 503 | `storage_failure` / `disk_capacity` | Inspect storage and free disk space before retrying with the same event ID. |

gRPC lease failures use `FAILED_PRECONDITION` with `spooltail-conflict: stale-lease` trailing metadata. The Python client raises `StaleLeaseError`, including with older brokers that send only the original lease error messages.

### Configure audit input retention

The broker can archive a topic's inputs before advancing its hot history floor. Configure the policy at broker startup with `SPOOLTAIL_RETENTION`.

```sh
SPOOLTAIL_RETENTION='{"status":{"hot_for":"7d","retain_for":"90d"}}' \
  ./target/release/spooltail
```

| Setting | Meaning |
| --- | --- |
| `hot_for` | Age at which an input becomes eligible to move out of ordinary history and replay. Set this above the expected consumer lag. |
| `retain_for` | Total age at which an archived input becomes eligible to expire from audit reads. It must be at least `hot_for`. |
| `paused` | Optional boolean. Set it to `true` to pause archiving and expiry at the current floors. Resume with `false`. |

Durations are positive integers followed by `s`, `m`, `h`, or `d`. Both windows use the broker's acceptance time. Older journal records that lack an acceptance timestamp use the time the topic policy was first configured. Automatic retention is opt-in per topic. The broker persists each supplied policy, and omitted topics keep their saved settings. On configured topics, the automatic policy owns the hot floor. Topics without a policy can still use the offline `expire-before` command. Existing floors define the starting point for archiving.

Background sweeps process consecutive prefixes in topic order. They compress inputs with Zstd level 1 in blocks targeting 64 KiB, with larger inputs stored individually. The broker commits the block, its index, and the updated hot floor together in `index.sqlite`. A failed archive write leaves the hot floor at its previous offset. Expiry is asynchronous and may lag during backlog or downtime. Reducing a window can make existing records eligible on the next sweep.

`AuditHistory` spans both tiers. `History`, `Latest`, subscriptions, and consumer replay use the hot window. A consumer that falls behind hot retention receives a gap. Archive expiry applies to original inputs. The consumer manages its outcome database separately.

Audit expiry removes archive rows and makes their SQLite pages reusable. The packed journal retirement policy below can also reclaim payload files. Back up the broker volume and the consumer's outcome SQLite separately to preserve a full audit timeline.

### Reclaim space from sealed journals

Enable background packing with `SPOOLTAIL_PACK_SEALED=1`. By default a sealed segment becomes eligible one hour after its last write. Set `SPOOLTAIL_PACK_MIN_AGE_SECS` to adjust that delay. The broker works through older segments first and starts at most one pack per second. The active journal in each partition stays raw.

Spooltail packs complete journal frames in seekable Zstd blocks at level 1. It keeps a raw segment when packing would increase its size. For each replacement it syncs the packed file and directory, commits the manifest in SQLite, then removes the raw file. A restart can clean up an interrupted switch. The packer needs free disk space for one temporary replacement.

Packed frames retain their original offsets and completion receipts. Replay, work claims, publish retries, index recovery, and audit reads can all use them. Auditing a packed input shares its journal payload. When all references to an old archive BLOB move to packed frames, SQLite can reuse the freed pages.

Disabling packing stops new replacements. Existing packed volumes require a broker that supports this format. Archive expiry removes inputs from audit history. Packed frames can still serve work claims and publish retries.

### Limit disk pressure

Set `SPOOLTAIL_DISK_RESERVE_BYTES` to protect free space for work already in flight. The default of `0` disables admission checks. Below the configured headroom, Spooltail rejects new appends and work claims with HTTP 503 or gRPC `RESOURCE_EXHAUSTED` before writing a journal frame. Exact publish retries can still return their saved receipt. Settlement and completion can use the reserve. Completion still requires enough room for its frame and index updates.

The packer checks and reserves room for a replacement before starting. Packing and archive BLOB writes retry when enough space is available. Admission accounts for broker writes in flight and uses the volume's current free space. Other writers and filesystem allocation overhead can still cause I/O failures.

The HTTP and gRPC stats report free bytes, the configured reserve, raw and packed journal file bytes, and the number of packing checks paused by low space. `archive_pending_records` counts unarchived records on configured topics, including records still inside their hot window. `retired_segments` counts durable segment retirement markers.

### Retire expired audit-only payloads

Set `SPOOLTAIL_RETIRE_AUDIT_TOPICS='["status"]'` to declare that a topic is used for replay and audit. The broker persists this declaration and rejects claims on the topic. Each named topic needs a retention policy and must have no existing work leases. Enable journal packing to make sealed raw segments eligible for retirement.

A packed file can be removed once every frame in it belongs to an audit-only topic, is past total retention, and has left both hot replay and the audit index. A paused policy or a record from a work topic pins the file. Spooltail commits segment markers, original offsets, completion receipts, and SHA-256 event fingerprints before unlinking the file. These receipts persist for the life of the volume so exact retries retain their original offsets and conflicting retries fail. Payload bytes can be reclaimed while deduplication and index metadata continue to grow.

### Add partitions and move tasks

The broker starts with partition `0`. Existing volumes open as partition `0` with their original offsets. New partitions can be added while the broker is running. Each new task gets a durable assignment based on its task ID and the available partitions at first publish. The assignment applies across all topics in this broker's namespace.

```sh
curl -fsS -X PUT http://127.0.0.1:7474/partitions/1
curl -fsS http://127.0.0.1:7474/partitions
curl -fsS http://127.0.0.1:7474/tasks/T7/partition
curl -fsS -X POST -H 'Content-Type: application/json' \
  http://127.0.0.1:7474/tasks/T7/move \
  -d '{"from_partition":0,"to_partition":1}'
```

Creating the same partition ID again is safe. A move changes where future events are appended and which partition can claim the task's work. It waits for the current source append to finish. Active leases can still settle or complete using their original offsets and generations. Historical records stay on their original partition and can still be replayed by event ID. Append, completion, and record responses include the original partition as `partition`; HTTP omits partition zero for compatibility. A claim's outer `partition` identifies its current placement.

| Operation | Select a partition |
| --- | --- |
| Claim work | Include `"partition":1` in the claim body to claim tasks currently assigned there. Omit it to claim across all partitions. |
| Read or commit stream progress | Add `?partition=1` to both the `next` and `commit` paths. The group keeps a separate checkpoint for each partition. |
| Call from gRPC | Use `ListPartitions`, `EnsurePartition`, `TaskPartition`, and `MoveTask`. `Claim`, `Next`, `Commit`, and both batch replay operations accept an optional `partition`. |

Unscoped stream groups continue to read in broker-wide offset order across all partitions. Stop the unscoped reader before switching its group to partition-scoped reads. The first scoped read uses the saved unscoped checkpoint as its starting point, then that group uses scoped operations. With manual assignment, assign one logical reader per partition and poll all partitions. Managed groups receive assignments from the broker. After a task move, a destination reader waits until its group commits the task's preceding record on the source partition.

Each partition has its own journal writer. All writers share the broker process and SQLite index. Moving tasks redistributes future journal writes and partition-scoped claims. Historical reads still use the original journal. The offline `expire-before` command continues to set one logical floor per topic. Use the partition-aware broker binary for subsequent restarts of a partitioned volume.

### Assign partitions by owner service

Set `SPOOLTAIL_SERVICE_PARTITIONS` to a JSON object mapping each owner service to a partition ID or an array of partition IDs. Each partition can belong to one service pool. On startup the broker creates any missing partitions named by the rules.

```sh
SPOOLTAIL_SERVICE_PARTITIONS='{"urgent":2,"billing":4}' ./target/release/spooltail
curl -fsS -H 'Content-Type: application/json' \
  'http://127.0.0.1:7474/topics/work/records?owner_service=urgent' \
  -d '{"task_id":"T42","event_id":"queued"}'
```

Send `owner_service` on the first publish. HTTP uses the query parameter above, gRPC uses the optional `Publish.owner_service` field, and the Python SDK accepts `publish(..., owner_service="urgent")`. The broker saves the selected partition for that task ID across all topics. Another service can publish a status update using the same task ID, with or without a different service hint. A service publishing the first event on behalf of another service should send the task owner's name.

New tasks without a matching rule hash across unreserved partitions. If every partition is reserved, a new task needs a matching rule until you add a general partition. Restarting with changed rules keeps saved placements. An operator move or opt-in dynamic placement can change an existing assignment.

The owner-service field is a publisher-supplied routing hint. Dedicated placement provides queue separation when workers claim by partition. Access control and resource scheduling are separate broker concerns.

### Enable dynamic task ownership

```sh
SPOOLTAIL_SERVICE_PARTITIONS='{"urgent":[2,3],"billing":4}' SPOOLTAIL_DYNAMIC_PLACEMENT=1 ./target/release/spooltail
```

With dynamic placement enabled, a new task goes to the eligible partition with the fewest outstanding publish requests. Hashing breaks ties. On a later publish, the broker can move an idle task within its pool when the current partition has at least four outstanding publishes and another has at most half as many. A task has a five-second cooldown after an automatic move. General tasks use the unreserved pool. A service with a single partition keeps its dedicated placement.

The route update persists a new ownership version. Queued publishes recheck their version before writing. The broker lets an in-flight append finish before it can move that task. Existing events stay in their original journals, and existing leases can still complete. The HTTP `/stats` response reports `automatic_task_moves`.

### Limit and schedule work by service

```sh
SPOOLTAIL_SERVICE_QUOTAS='{"billing":{"max_in_flight":20,"max_pending_publishes":8}}' \
SPOOLTAIL_SERVICE_FAIRNESS=1 ./target/release/spooltail
```

Supply `owner_service` on the first publish for a task. Spooltail saves that owner across topics, including on a single-partition broker. Tasks already stored without an owner remain in the default lane. Quotas use the stored owner and apply across its topics and work groups. The publish hint assumes trusted producers.

- `max_in_flight` caps the service's unexpired work leases. A claim skips a service at its limit and can still serve other eligible work. Acknowledgement, retry, completion, and expiry release capacity.
- `max_pending_publishes` caps the service's concurrent append requests waiting for or using the journal. Excess requests receive HTTP 429 or gRPC `RESOURCE_EXHAUSTED`. Exact retries of committed events, cancellation requests, and lease completion can still proceed.
- Omit a limit for unlimited capacity of that kind. Fairness is opt-in. Each claim scope, defined by topic, work group, and optional partition, serves the least recently served eligible owner with the oldest ready offset within that owner's lane. Unowned tasks share one lane. Turns survive restart. With fairness off, claims use offset order among eligible work.

### Inspect work and stream lag

Use the HTTP routes above or the gRPC `GetWorkStats` and `GetStreamLag` operations. Work stats count ready, leased, and delayed records in `queue_depth` and report dead letters separately. The ready count reflects visibility deadlines before service quota checks. `oldest_ready_age_ms` measures the time since the earliest ready offset was accepted. It is null for an empty ready queue or a legacy record without an acceptance time.

`expired_leases` counts leases that have expired and can be reclaimed. `expired_lease_redeliveries_total` counts successful claims of expired leases since startup. `retries_total` counts accepted explicit retry settlements, and `retries_per_minute` counts them over the last 60 one-second buckets. Those counters reset on restart and are attributed to the service and work partition at the time of the operation.

Stream lag counts retained, uncommitted records after the group's checkpoint, even when offsets are sparse. `retention_gap` indicates that retention removed unprocessed records. A lag query never creates or advances a checkpoint. Match the consumer's partition scope to inspect its lag.

### Manage stream consumer groups

Use `JoinStreamGroup` over gRPC or the HTTP members route to enable managed assignment for one topic and stream group. Use a unique `member_id` per running consumer instance and reuse it when retrying a join. A repeat join for a live member returns its membership. Heartbeats renew its lease and return the full current assignment. Send heartbeats regularly during processing, for example every third of the lease duration. An expired member must join again to obtain a new membership.

Spooltail balances all registered journal partitions across live members. Joins, leaves, and heartbeats redistribute partitions after membership changes. A surviving member picks up an expired member's partitions on heartbeat. Newly registered partitions are assigned on the next join or heartbeat. Checkpoints remain attached to partitions and the broker preserves assignments that can stay in place. Memberships and their deadlines survive broker restart.

For HTTP `next` and `commit`, pass `partition`, `member_epoch`, and `assignment_epoch` as query parameters. For gRPC `Next`, `Commit`, `NextBatch`, and `CommitBatch`, pass the partition and `ownership`. Keep the token from the original fetch when committing. Revoked, expired, or missing ownership is rejected with HTTP 409 or gRPC `FAILED_PRECONDITION`. Stop processing a partition when it leaves your assignment or its token is rejected. Delivery remains at least once, so downstream effects still need idempotency.

Joining turns that group into a managed partitioned group and retains its saved progress. Existing partition checkpoints take precedence. An existing unscoped checkpoint becomes the starting point for every partition when switching from unscoped mode. Stop manual readers before the switch, and use a broker version that supports managed groups on that volume afterward.

### Use a SQLite index per partition

Set `SPOOLTAIL_INDEX_MODE=partitioned` on startup to give each partition its own SQLite index. The setting is saved on the volume. An existing volume retains its offsets, tasks, leases, checkpoints, and journal files. Keep using a partition-aware binary with that volume. Fresh volumes use the shared index by default, or you can select it explicitly with `SPOOLTAIL_INDEX_MODE=shared`.

Partitioned mode keeps the registry, task placements, leases, and checkpoints in `index.sqlite`. Each new record is synced to its partition journal before it is indexed in `partition-indexes/<id>.sqlite`. The journal contains the assigned offset and any completion receipt. Partition indexes use WAL with `synchronous=NORMAL` to avoid a second sync on every append. Startup replays any index entries lost after a power failure from the synced journal. The coordinator still uses full synchronous commits. The broker publishes records in global offset order, so an unscoped replay reader can still checkpoint a contiguous prefix. A slow earlier write can delay later acknowledgements.

Startup rebuilds the in-memory replay index from the SQLite files and recovers only journal suffixes. The original index provides the history that predates the upgrade. Rebuilding the replay index adds startup work and uses memory proportional to retained index rows. A backup needs a consistent snapshot of the entire data directory.

#### Batch partition index updates

Set `SPOOLTAIL_INDEX_BATCH_SIZE=32` with partitioned indexes to enable one background index writer per partition. The default size of `1` uses inline index updates. A worker commits up to the configured number of rows at once and flushes a partial batch after about 10 ms. Each queue is bounded, so sustained index stalls apply backpressure.

In this mode, up to 16 queued publishes on a partition can share a journal sync. A writer gathers requests that are already waiting, with no batching timer on the journal path. After sync, the partition can start its next write while durable records wait for their turn in global replay order.

The broker syncs the event journal before acknowledging the append. Global replay uses the in-memory index, and completion settlement still commits to the coordinator before acknowledgement. After a crash, startup can replay a longer journal suffix while rebuilding index rows that were still queued.

### Seal feedback before publishing artifacts

A worker can call `SealFeedback` once it has applied or rejected every feedback update through the supplied exclusive history cursor. Omit `after` if the task has received no feedback. The broker checks the active work lease and compares the cursor to the feedback tail while serializing with new feedback writes. If feedback wins the race, HTTP returns `409` with `code: "feedback_pending"`. The Python client raises `FeedbackPendingError`. Replay more feedback and retry the seal under the same lease.

A successful seal closes admission for new feedback IDs. Retrying a previously accepted ID still returns its original receipt. The seal survives broker restarts and returns the same finalization ID to a replacement work lease with the same cursor. Use that ID as the basis of idempotency keys for external outputs. Include it with a successful `Complete` request. A stale lease cannot seal feedback or publish a new terminal result.

Retain the task's feedback history through finalization and any recovery attempt. If retention makes the history incomplete, the seal fails with a cursor gap. Tasks that do not call `SealFeedback` keep the existing completion behavior. The Python API for sealing requires the 0.0.7 client and a broker that supports `SealFeedback`.

### Complete a claimed task

Suppose a worker claims task `T7` from `inference.tasks` in group `workers` and receives work offset `42` and generation `3`. To finish it, send one request to `POST /topics/inference.tasks/work/workers/complete`.

```json
{
  "offset": 42,
  "generation": 3,
  "status_topic": "inference.status",
  "event": {"task_id": "T7", "event_id": "T7-final", "status": "completed"}
}
```

Keep the producer’s `task_id` for the life of the task. Choose the terminal `event_id` once and reuse the entire request if the response is lost. The claim’s `generation` identifies the worker’s lease attempt. An exact retry returns the same status offset, even after restart or lease expiry. A stale claim, a different task, or a conflicting use of the same event ID returns HTTP 409. The terminal status can be `completed`, `failed`, or `cancelled`. Each settles the claim and wakes readers of the status topic. The broker commits the terminal event submitted by the active lease. External effects performed by a worker still need their own idempotency guarantees.

### Request task cancellation

Use `RequestCancellation` or the HTTP cancel route with the service's work, status, and cancellation topics. Use a distinct cancellation topic per service and retain its records while work can still run or be retried. The broker checks for retained work and a terminal result under the same write lock it uses to accept the intent. It saves an event with the task ID and `event_id: "cancel"`, the format Relayna workers already read. Unknown work returns HTTP 404 or gRPC `NOT_FOUND`. A first request after a retained terminal result returns HTTP 409 or `FAILED_PRECONDITION`. While the work is retained, retrying an accepted intent returns the original offset even if the worker has since finished.

Cancellation is cooperative. A worker checks the cancellation topic before starting work and while the handler runs. When cancellation wins, the worker cleans up and calls `Complete` with `status: "cancelled"`. A worker may still finish normally after the broker accepts an intent. Read the status topic for the final outcome.

### Inspect and redrive dead letters

After a worker settles a lease as `dead-letter`, operators can use `ListDeadLetters`, `GetDeadLetter`, and `RedriveDeadLetter` over gRPC or the equivalent HTTP routes. The list returns `offset`, `task_id`, `event_id`, `generation`, the task's current work partition and the optional failure `reason` for that generation. It reads index metadata and returns up to 32 entries by default, with a limit of 1 to 64. Pass the last offset as `after` to continue in ascending order. Each page reflects the group's current state. Restart the scan to find work dead-lettered at an earlier offset while paging.

Use the detail route to inspect the original payload. Redrive puts the original record back in the same group's ready queue at its original offset, using the task's current partition. The next claim gets a new lease generation. Existing status history, stream offsets, and other work groups keep their own state.

Keep the offset and dead-letter generation from the inspection response for retries. The requeue and its receipt commit together. Repeating a successful request after restart or after the record is dead-lettered again returns success without requeueing the newer generation. Other unmatched generations return HTTP 409 or gRPC `FAILED_PRECONDITION`.

## Verify

The [GitHub Actions workflow](.github/workflows/ci.yml) runs these checks on Ubuntu for every pull request and push to `main`. It uses Rust 1.95.0 and uv 0.13.9.

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo build --release --locked
uv run --project python --locked python python/generate_wire.py
git status --short --untracked-files=all -- python/src/relayna_spooltail/_wire
uv build --project python
uv run --python 3.11 --script tests/acceptance.py --events 800000
SPOOLTAIL_INDEX_MODE=partitioned uv run --python 3.11 --script tests/acceptance.py --events 1000
uv run --python 3.13 --script tests/grpc_acceptance.py
node --test --experimental-test-coverage tests/dashboard.test.js tests/watch-task.test.mjs
python3 -m unittest discover -s tests -p 'test_inspect_task.py'
python3 tests/operator_acceptance.py
uv run --python 3.11 --script tests/helm_deployment.py
uv run --project python --locked --no-editable python tests/replay_sdk_acceptance.py
uv run --project python --locked --no-editable python tests/python_sdk_acceptance.py
```

Regenerating the Python gRPC bindings should leave `git status` empty for the `_wire` directory. The acceptance drivers create temporary data directories and start real broker processes on loopback. The gRPC and Python SDK drivers use OpenSSL to create a test identity. The SDK driver checks task completion, replay gaps, and SSE resume after restart. Use `--events 1000` for a quick HTTP acceptance run.

### Packed journal recovery

These suites use a dedicated broker build with fault hooks.

```sh
cargo build --release --locked --features pack-fault-injection
uv run --project python --locked python tests/packed_journal_acceptance.py
uv run --project python --locked python tests/packed_journal_disk_full.py
uv run --project python --locked python tests/packed_journal_retirement.py
```

CI runs these suites. The disk-full suite creates and fills its own filesystem image. Linux requires `mkfs.ext4`, loop mounting, and root or passwordless sudo for the mount. On macOS the suite uses an APFS disk image. It checks admission, failed pack writes, SQLite manifest commits, and foreground publishes. The ext4 cases also verify truncation of a partially written journal frame. The retirement suite checks interrupted deletion and receipt recovery after removing a partition index.

For the full-VM power-cut suite, build the same fault-injection binary for Linux ARM64. Run the driver on an Apple Silicon Mac with Lima and uv installed.

```sh
uv run --project python --locked python tests/packed_journal_power_cut.py --broker /path/to/linux-arm64/spooltail
```

The driver creates a disposable Ubuntu VM with no host directories mounted. It force-stops the VM at each of the five pack switch points in both index modes, checks the boot ID after restart, and verifies which journal copy the broker recovers. This exercises abrupt guest power loss on ext4.

Read the [architecture draft](docs/design.md) for the durability model and the [prototype expectations](docs/expectations.md) for acceptance criteria, benchmarks, and open decisions.
