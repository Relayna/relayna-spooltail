# Partitions and consumers

These examples change placement or scheduling. Use a disposable broker, started from the repository root on the default HTTP port 7474. For launch examples, stop the previous process with Ctrl+C first. Run HTTP commands in a second terminal. Start with a [release build](quickstart.md#start-one-broker) and an empty volume.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_LISTEN=127.0.0.1:7474 ./target/release/spooltail
```

Wait for `Listening 127.0.0.1:7474`. If the bind fails, stop before issuing any writes.

## Add partitions and move tasks

The broker starts with partition `0`. Existing volumes open as partition `0` with their original offsets. New partitions can be added while the broker is running. Each new task gets a durable assignment based on its task ID and the available partitions at first publish. The assignment applies across all topics in this broker's namespace.

```sh
curl -fsS -H 'Content-Type: application/json' http://127.0.0.1:7474/topics/work/records \
  -d '{"task_id":"T7","event_id":"queued"}'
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

## Assign partitions by owner service

Set `SPOOLTAIL_SERVICE_PARTITIONS` to a JSON object mapping each owner service to a partition ID or an array of partition IDs. Each partition can belong to one service pool. On startup the broker creates any missing partitions named by the rules.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_SERVICE_PARTITIONS='{"urgent":2,"billing":4}' ./target/release/spooltail
```

From the second terminal, publish a new task.

```sh
curl -fsS -H 'Content-Type: application/json' \
  'http://127.0.0.1:7474/topics/work/records?owner_service=urgent' \
  -d '{"task_id":"T42","event_id":"queued"}'
```

Send `owner_service` on the first publish. HTTP uses the query parameter above, gRPC uses the optional `Publish.owner_service` field, and the Python SDK accepts `publish(..., owner_service="urgent")`. The broker saves the selected partition for that task ID across all topics. Another service can publish a status update using the same task ID, with or without a different service hint. A service publishing the first event on behalf of another service should send the task owner's name.

New tasks without a matching rule hash across unreserved partitions. If every partition is reserved, a new task needs a matching rule until you add a general partition. Restarting with changed rules keeps saved placements. An operator move or opt-in dynamic placement can change an existing assignment.

The owner-service field is a publisher-supplied routing hint. Dedicated placement provides queue separation when workers claim by partition. Access control and resource scheduling are separate broker concerns.

## Enable dynamic task ownership

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_SERVICE_PARTITIONS='{"urgent":[2,3],"billing":4}' SPOOLTAIL_DYNAMIC_PLACEMENT=1 ./target/release/spooltail
```

With dynamic placement enabled, a new task goes to the eligible partition with the fewest outstanding publish requests. Hashing breaks ties. On a later publish, the broker can move an idle task within its pool when the current partition has at least four outstanding publishes and another has at most half as many. A task has a five-second cooldown after an automatic move. General tasks use the unreserved pool. A service with a single partition keeps its dedicated placement.

The route update persists a new ownership version. Queued publishes recheck their version before writing. The broker lets an in-flight append finish before it can move that task. Existing events stay in their original journals, and existing leases can still complete. The HTTP `/stats` response reports `automatic_task_moves`.

## Limit and schedule work by service

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_SERVICE_QUOTAS='{"billing":{"max_in_flight":20,"max_pending_publishes":8}}' \
SPOOLTAIL_SERVICE_FAIRNESS=1 ./target/release/spooltail
```

Supply `owner_service` on the first publish for a task. Spooltail saves that owner across topics, including on a single-partition broker. Tasks already stored without an owner remain in the default lane. Quotas use the stored owner and apply across its topics and work groups. The publish hint assumes trusted producers.

- `max_in_flight` caps the service's unexpired work leases. A claim skips a service at its limit and can still serve other eligible work. Acknowledgement, retry, deferral, dead-lettering, completion, and expiry release capacity.
- `max_pending_publishes` caps the service's concurrent append requests waiting for or using the journal. Excess requests receive HTTP 429 or gRPC `RESOURCE_EXHAUSTED`. Exact retries of committed events, cancellation requests, and lease completion can still proceed.
- Omit a limit for unlimited capacity of that kind. Fairness is opt-in. Each claim scope, defined by topic, work group, and optional partition, serves the least recently served eligible owner with the oldest ready offset within that owner's lane. Unowned tasks share one lane. Turns survive restart. With fairness off, claims use offset order among eligible work.

## Inspect work and stream lag

Use the [HTTP routes](api.md#routes) or the gRPC `GetWorkStats` and `GetStreamLag` operations. Work stats count ready, leased, and delayed records in `queue_depth` and report dead letters separately. The ready count reflects visibility deadlines before service quota checks. `oldest_ready_age_ms` measures the time since the earliest ready offset was accepted. It is null for an empty ready queue or a legacy record without an acceptance time.

`expired_leases` counts leases that have expired and can be reclaimed. `expired_lease_redeliveries_total` counts successful claims of expired leases since startup. `retries_total` counts accepted explicit retry settlements, and `retries_per_minute` counts them over the last 60 one-second buckets. Those counters reset on restart and are attributed to the service and work partition at the time of the operation. [Voluntary deferrals](workers.md#wait-for-user-input) count as delayed work and leave both retry counters unchanged.

Stream lag counts retained, uncommitted records after the group's checkpoint, even when offsets are sparse. `retention_gap` indicates that retention removed unprocessed records. A lag query never creates or advances a checkpoint. Match the consumer's partition scope to inspect its lag.

## Manage stream consumer groups

Use `JoinStreamGroup` over gRPC or the HTTP members route to enable managed assignment for one topic and stream group. Use a unique `member_id` per running consumer instance and reuse it when retrying a join. A repeat join for a live member returns its membership. Heartbeats renew its lease and return the full current assignment. Send heartbeats regularly during processing, for example every third of the lease duration. An expired member must join again to obtain a new membership.

Spooltail balances all registered journal partitions across live members. Joins, leaves, and heartbeats redistribute partitions after membership changes. A surviving member picks up an expired member's partitions on heartbeat. Newly registered partitions are assigned on the next join or heartbeat. Checkpoints remain attached to partitions and the broker preserves assignments that can stay in place. Memberships and their deadlines survive broker restart.

For HTTP `next` and `commit`, pass `partition`, `member_epoch`, and `assignment_epoch` as query parameters. For gRPC `Next`, `Commit`, `NextBatch`, and `CommitBatch`, pass the partition and `ownership`. Keep the token from the original fetch when committing. Revoked, expired, or missing ownership is rejected with HTTP 409 or gRPC `FAILED_PRECONDITION`. Stop processing a partition when it leaves your assignment or its token is rejected. Delivery remains at least once, so downstream effects still need idempotency.

Joining turns that group into a managed partitioned group and retains its saved progress. Existing partition checkpoints take precedence. An existing unscoped checkpoint becomes the starting point for every partition when switching from unscoped mode. Stop manual readers before the switch, and use a broker version that supports managed groups on that volume afterward.
