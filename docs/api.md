# HTTP API and errors

Use the [local broker](quickstart.md) at `http://127.0.0.1:22473`. Paths below are relative to the HTTP listener. Send JSON bodies with `Content-Type: application/json`. For the gRPC contract and cursor formats, see [Connect clients](clients.md#enable-grpc).

With [broker access enabled](recovery.md#isolate-a-tenant), send the operator key as `Authorization: Bearer <key>` for HTTP, SSE and WebSocket upgrades. Missing, invalid or repeated credentials return HTTP 401. The signed wake route uses its own service secret. The [empty health probes](operations.md) are public. Keep HTTP behind a TLS gateway or on loopback.

In [cluster mode](cluster.md#check-cluster-health), operators can read `GET /cluster` for the current leader, synchronized voters, logical replicated bytes, last transfer size and cumulative sync failures by voter.

## Queue registration

The [native CLI](cli.md) uses the following HTTP routes in this checkout. Restrict discovery and mutation access on the trusted listener. With the dashboard disabled, discovery includes only explicitly registered queues. With it enabled, discovery also includes lease and waiter groups. Counts can represent the same topic record in several independent groups. Registration preserves existing work, checkpoints and lease generations. It is incompatible with audit-only topics.

## Routes

| Method and path | Behavior |
| --- | --- |
| `GET /livez` | Public process liveness. |
| `GET /readyz` | Public write readiness. Returns 503 when unavailable. |
| `GET /metrics` | [Prometheus metrics](operations.md#configure-monitoring) under the operator policy. |
| `GET /ha` | [Operator status](ha.md#monitor-recovery-copies) for an HA writer. Reports epoch, recovery time, copy activity, failures, latest verified receipt, age and offset lag. Returns 404 outside HA mode. |
| `POST /replicas` | [Create a full snapshot](recovery.md#create-an-online-replica) under the configured replica root. Returns `snapshot` and `sha256`. Retry HTTP 409 when the writer is idle. |
| `POST /bridge/v1/wake/{service}` | [Send a signed poll hint](clients.md#signed-job-wake-ups) to a configured service. Disabled by default. |
| `GET /queues` | Discover up to 24 queue summaries, total depth, storage capacity, scope and broker version. Pass the opaque `next` cursor as `after`. |
| `PUT /topics/{topic}/work/{group}` | Register the pair for discovery. Returns `topic`, `group` and whether the registration was `created`. |
| `DELETE /topics/{topic}/work/{group}` | Unregister the pair. Returns `topic`, `group` and whether a registration was `removed`. Leaves messages, leases and progress intact. |
| `POST /topics/{topic}/records` | Append a JSON object with string `task_id` and `event_id`. Returns its offset after durable append. See [background indexing](storage.md#batch-partition-index-updates) for when SQLite catches up. |
| `GET /topics/{topic}/tasks/{task}/latest` | Return `{offset,event}` or HTTP 404. |
| `GET /topics/{topic}/tasks/{task}/history?after=E41` | Return up to 64 retained records in order. For the next page, pass the last record’s event ID. An empty array means caught up. |
| `GET /topics/{topic}/tasks/{task}/events` | SSE, with an exclusive `Last-Event-ID` cursor or an initial `?after=` value. The header takes precedence. |
| `POST /topics/{work_topic}/tasks/{task}/cancel` | Send `{"status_topic":"status","cancel_topic":"control"}`. Returns HTTP 202 and the durable cancellation intent offset. |
| `GET /ws` | WebSocket upgrade. Send `subscribe` or `unsubscribe` for up to 32 task subscriptions per socket. Send `send_control` to record durable feedback for a task. |
| `GET /topics/{topic}/streams/{group}/next` | Read one record after this group’s durable checkpoint. Returns JSON `null` when caught up. |
| `POST /topics/{topic}/streams/{group}/commit` | Send `{"offset":42}` after processing. Advances through consecutive records of this topic. |
| `POST /topics/{topic}/work/{group}/claim` | Send `{"lease_ms":30000}`. Returns `{record,generation,lease_until_ms,deferrals}` with an optional nonzero `partition`, or JSON `null`. |
| `GET /topics/{topic}/work/{group}/stats` | Inspect queue depth, oldest ready age, expired leases, and retry rates. `waiting_input` counts retained, currently deferred deliveries within `delayed`. Optionally filter by `partition` and `owner_service`. |
| `GET /topics/{topic}/streams/{group}/lag` | Count retained records behind a group checkpoint. Pass `partition` for a partition-scoped group. |
| `POST /topics/{topic}/streams/{group}/members` | Join a managed stream group with `member_id` and `lease_ms`. Returns the member epoch, deadline, and assigned partitions. |
| `POST /topics/{topic}/streams/{group}/members/{member_epoch}/heartbeat` | Renew membership and return the current partition assignments. |
| `DELETE /topics/{topic}/streams/{group}/members/{member_epoch}` | Leave the group and redistribute the member's partitions. |
| `POST /topics/{topic}/work/{group}/settle` | Send the claimed `offset`, `generation`, and an `action` of `ack`, `renew`, `retry`, [`defer`](workers.md#wait-for-user-input), or `dead-letter`. Set `delay_ms` to 1–3,600,000 for renewal or deferral. Retry also accepts zero, the default. Only `dead-letter` accepts an optional nonblank `reason` of up to 1,024 UTF-8 bytes. Stale settlements return HTTP 409. |
| `GET /topics/{topic}/work/{group}/dead-letters` | List summaries for the group's dead-lettered work. Use optional `after` and `limit` query parameters. |
| `GET /topics/{topic}/work/{group}/dead-letters/{offset}` | Read the original record and dead-letter generation. Returns HTTP 404 if the entry is absent. |
| `POST /topics/{topic}/work/{group}/dead-letters/{offset}/redrive` | Send `{"generation":3}` for the dead-letter generation to requeue. Returns `{"ok":true}` after durable acceptance. |
| `POST /topics/{topic}/work/{group}/seal-feedback` | Close feedback admission before finalizing. Send the lease `offset` and `generation`, `status_topic`, `control_topic`, and the last resolved feedback ID as `after`. Returns a durable `finalization_id`. |
| `POST /topics/{topic}/work/{group}/complete` | Acknowledge the claim and append its terminal event to `status_topic` atomically. Include `finalization_id` for successful completion of a sealed task. Returns the status record’s `offset`. |
| `GET /partitions` | List registered partition IDs. A new broker starts with partition 0. |
| `PUT /partitions/{id}` | Ensure a partition exists. Repeating the same ID is safe. |
| `GET /tasks/{task}/partition` | Look up a task’s current placement. |
| `POST /tasks/{task}/move` | Supply `from_partition` and `to_partition`. Check [placement and checkpoint behavior](partitions.md#add-partitions-and-move-tasks) first. |
| `GET /stats` | Process counters, journal sizes, [disk admission headroom and reusable coordinator pages](storage.md#limit-disk-pressure). |

The optional [dashboard API](design.md#operator-data) is available only with `SPOOLTAIL_DASHBOARD=1`.

## Claim and replay behavior

Long-running workers can pass `wait_ms` (0–30,000) in the HTTP claim body or
use the gRPC `WaitClaim` RPC. An empty claim sleeps until work changes, a
lease expires, delayed work becomes eligible, or the wait expires. Timeouts return the
normal empty claim. Partition selection, quotas, and generation fencing apply
on every acquisition. Omitting the wait keeps one-shot HTTP and gRPC claims
immediate.

The lease starts after selection and payload retrieval. If it expires during the database commit, the broker reports `stale_lease` and the work is eligible for a new claim. Allow for commit, network, processing and settlement time. A short wait bounds parking time and cannot cap total request latency. See [claim measurements and first-use costs](https://github.com/Relayna/relayna-spooltail/blob/main/benchmarks/README.md#claims-after-a-long-work-history).

Without a cursor, history starts at the first retained event for the task. Streaming clients receive a `gap` with `earliest_event_id` if an ID is unknown or outside retention. An empty retained history gives a null earliest ID. Only on a disposable test volume, stop the broker and run `SPOOLTAIL_DATA="${demo_data:?}" ./target/release/spooltail expire-before status 42` from the repository root. Advancing a floor can permanently remove reader access. This sets a logical floor for readers. Lease state and physical bytes are retained.

Identifiers are scoped by topic and task. Retrying an unchanged JSON event with the same ID returns its original offset. Reusing that ID with a different payload returns HTTP 409. This prototype’s HTTP routes are experimental. Use loopback and synthetic inputs for anonymous examples.

## Handle request errors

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
