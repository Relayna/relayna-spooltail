# Spooltail architecture draft

**Status** · Initial proposal and single-node reference prototype. The original deployment observed over 800,000 retained RabbitMQ statuses, 100% CPU on a service restart using `first`, and normal CPU after switching to `next`. At the time, the SDK hub lacked a durable source checkpoint. These observations establish that the two configurations requested different amounts of replay. They do not attribute CPU to decoding, Redis, the broker, or the number of hub instances.

## Deployment and storage

Spooltail owns the work queue, retained events, task lookup and live subscriptions. The [AKS profile](aks-recovery.md) runs one broker pod with one persistent volume. SDK and API clients connect over the network. Each task routes to one shard within its namespace. A topic names a stream of related records, such as `inference.tasks` or `inference.status`. A broker starts with partition 0 and one shared set of topics. [Tenant isolation](recovery.md#isolate-a-tenant) uses separate deployments. Private Bridge checkpoint namespaces have their own credentials. Numeric offsets establish a global order across topics and partitions, so successive offsets for a task, topic, or partition can be sparse. Event timestamps are producer data.

Service clients connect to the configured gRPC listener over TCP. TLS is the default. The explicit plaintext mode cannot serve authenticated broker access or private checkpoints. The browser HTTP/SSE listener and gRPC listener share one broker process, including the store, lease and checkpoint state, and post-commit notifications. The versioned Protobuf contract carries the original JSON event in a bytes field.

![A single broker serves workers and task readers from one volume holding partition journals and SQLite state.](assets/storage.svg)

Open the [interactive architecture guide](spooltail-architecture.html) to trace a task through publication, recovery and replay.

The segment layout puts one copy of an event on disk. A lookup from `(topic, task_id, event_id)` yields a logical offset. An ordered index on `(topic, task_id, offset)` finds the next matching records. Each index entry names a segment, byte position and frame length. A separate topic/offset index serves service-wide readers. The shared SQLite index uses WAL. On a single-journal volume, a separate SQLite connection indexes plain appends with `synchronous=NORMAL` after the journal sync. If power loss rolls back a suffix of these address rows, recovery assigns the same offsets by scanning the physical journal in order. Completion receipts, consumer checkpoints, and all other metadata commit on the `synchronous=FULL` connection. Registering a second partition durably commits the preceding WAL prefix and switches future shared-index appends to that connection, because offsets can then interleave across journals. Its pages and the filesystem cache accelerate hot reads. An alternative first design stored all event values in an embedded ordered key-value engine. Native segments make the sparse task read, checkpoint and crash boundary directly observable at the cost of maintaining a file format.

Each frame consists of a little-endian 32-bit body length, a little-endian CRC32, and UTF-8 JSON containing `topic` and `event`. The broker rolls files at 8 MiB and caps a frame body at 1 MiB. These are experimental defaults. Segment addresses are private. Clients hold logical event IDs for task subscriptions.

## Commit, crash and restart

This section describes the default shared SQLite index. See [partitioned indexes](#sqlite-indexes-per-partition) for the alternative commit path.

One broker owns the volume. Each partition serializes appends to its own journal and can flush concurrently with other partitions. The shared index serializes SQLite commits. A successful response means the framed payload was flushed and all its index entries committed. The final committed index row also identifies the end of the indexed prefix. If an append meets an uncertain disk failure, further appends require restart. Startup seeks directly to that position, validates suffix frames, indexes them and discards an incomplete final frame. A checksum mismatch on a complete frame stops recovery for inspection. Starting the API does not entail replaying the journal. A missing or damaged volume is a different failure domain.

Suppose `E42` reaches disk, then AKS kills the pod before the index commit or publisher response. Recovery opens the existing index at `E41`, validates the complete `E42` frame and commits its address. The producer retries the same prepared payload and ID and receives the original offset. If the index commit already succeeded, recovery begins after `E42`. Recovery and producer deduplication finish before a new append can pass the missing record.

A worker can complete a claim with one terminal event. Under the single-writer lock, the broker checks the source task, group, lease generation, and deadline. The journal frame contains the public status event and a private `completion` field with the source topic, group, work offset, and generation. One SQLite transaction indexes the event and marks that lease done. Live readers wake after commit. An uncertain write blocks further appends and lease changes until recovery.

A complete suffix frame replays both effects even if the accepted lease has since expired. A torn frame leaves the previous lease state intact. On an exact retry the broker looks up the terminal event and checks its payload and recorded lease identity before returning the original status offset. A plain publish has no completion receipt. Existing volumes open directly in the new broker. Once a volume contains completion frames, use a completion-aware broker for recovery.

Group cursors and leases are authoritative SQLite rows on the same volume. A full backup therefore needs a consistent copy of the index database, its SQLite recovery files, and the journal. Rebuilding only the event index from segments cannot reconstruct worker settlements or consumer progress. The [replica and recovery guide](recovery.md) describes coordinated SQLite backups and pinning a fixed prefix of each journal during an online copy.

## Topics, subscriptions and replay

- A **work subscription** owns leases for one topic and group. Replicas share work. The broker durably assigns a generation per claim. Expired leases can be claimed again, and stale workers cannot renew or settle them. Retry releases the active generation. Dead-letter settlement removes the record from that group’s ready work. External handler effects need an idempotency key.
- A **stream subscription** owns a processed prefix per topic and group. Consumers apply a record before committing its offset. Lost responses or crashes can repeat delivery. Two independent groups can read the same record at different speeds. Groups can use one broker-wide checkpoint or one checkpoint per partition. Managed groups assign partitions to leased members and fence reads and commits with an epoch for each assignment. Manual groups rely on the application to assign one logical reader per checkpoint.
- A **task subscription** reads indexed pages for one task. A fresh reader replays retained history. A resuming reader starts strictly after its event ID. The broker subscribes before reading the first page. After the last short page, readers share committed events from an eight-slot channel for that topic and task. Subscribers discard offsets already replayed. A subscriber that overruns the channel re-reads indexed history from its own offset and checks the hot retention floor. Each journal frame is limited to 1 MiB. The last disconnect releases the channel and its payloads. SSE, WebSocket, and gRPC streams use this reader. A slow reader resumes from its own cursor. A socket write does not establish durable application processing.
- A **retention gap** requires a decision. Task streams expose the earliest available event ID. A group whose next unprocessed record has expired gets a conflict. State-only consumers can use a future snapshot with a watermark. Readers that owe every transition require archived events or explicit loss acceptance. Source retention, deduplication lifetime and task expiry are distinct policies.

## Partition expansion and task moves

The partition registry and task placements live in the shared SQLite index. An existing task without a placement row belongs to partition 0. Adding a partition changes assignment only for first publishes. Each record holds its immutable journal partition and its current work partition. Task moves wait for in-flight appends on that task and update the work partition and task placement in one transaction. The shared lease table still addresses the original record, so an active worker can complete through the move and preserve the original completion receipt. The destination journal contains future events. Pending work changes placement through the index without a second public append.

Service rules define eligible partitions and keep them out of the general pool. The first publish records ownership and placement. Later publishers use the saved owner. Dynamic placement is opt-in. It selects the least-loaded eligible journal for new tasks and checks that pool for a better destination when a publish finds the current journal congested. The move transaction increments a durable routing epoch. Publishers compare it after taking the journal lock, and the coordinator prevents moves once an append is marked in flight.

Task history follows the task index in broker offset order across journals. For partition-scoped stream readers, the first record after a move waits for the group's checkpoint on the preceding record's partition. This preserves per-task delivery order while allowing independent groups to progress separately.

## SQLite indexes per partition

The shared index remains the default for new volumes. The partitioned mode assigns global offsets before writes, records those offsets in the journal frames, and commits record addresses in separate partition databases. Partition databases use WAL with `synchronous=NORMAL`. The partition journal is the durable source for the offset, payload, and completion receipt. Because the journal sync finishes before the SQLite transaction starts, replay can restore any index transactions lost after a power failure. The coordinator keeps full synchronous commits for leases, cursors, and the applied-completion marker. A broker-wide in-memory SQLite projection publishes only in offset order. Readers can therefore use the existing global cursor and per-task history semantics even when physical commits finish out of order. A complete durable frame can be recovered after a lost response. Reservations with an incomplete frame leave a gap if a later offset survives.

Inline SQLite indexing is the default. With background batching, queued writers can share a sync for up to 16 frames in one journal segment. The writer syncs pending frames before rotating segments. After sync, durable writes can wait for global visibility while the next group writes. Index metadata enters the background queue only after journal sync and in FIFO journal order. Each index transaction extends the partition's index checkpoint as a contiguous prefix. The live projection and completion receipts can advance before that checkpoint. Recovery uses the journal to restore any missing rows and applies completion receipts idempotently.

The coordinator SQLite file remains authoritative for routes, leases, and checkpoints. For completion, the destination partition durably records the lease identity with the event. Then one coordinator transaction settles the lease and records that the completion was applied. The broker holds the metadata lock through publication. On restart it reconstructs the replay projection and applies any missing settlements before serving requests. The durable applied marker and lease settlement share one transaction. Recovery does not rely on atomic WAL commits across separate database files.

Enabling the mode first recovers legacy journal tails with the original allocator. The pre-upgrade index becomes the immutable source for old record addresses. Every restart rebuilds the projection from that index and the partition indexes. Task moves still update routing and work ownership together under the coordinator lock. An uncertain publication closes the partitioned request path until the broker can recover.

## Relayna integration boundary

The original Relayna Python SDK defined transport envelopes, aliases, routing, status sanitization, bounded recent history, full stream history, terminal statuses and SSE response shapes. Spooltail accepts explicit opaque JSON events with stable IDs and preserves extra fields. The original compatibility plan called for preserving the SDK’s deterministic ID generation, configured field aliases, metadata filtering, priorities, batching, retry headers, DLQ visibility and latest/history/SSE semantics. In that version, SSE fell back to retained history when an ID was unknown. Spooltail reports a gap. Existing clients need an explicit compatibility policy.

Review the historical v1.14.0 sources for [publisher behavior](https://github.com/Relayna/relayna/blob/v1.14.0/src/relayna/rabbitmq/client.py), [task and retry settlement](https://github.com/Relayna/relayna/blob/v1.14.0/src/relayna/consumer/task_consumer.py), [status ingestion](https://github.com/Relayna/relayna/blob/v1.14.0/src/relayna/status/hub.py), [historical replay](https://github.com/Relayna/relayna/blob/v1.14.0/src/relayna/status/history.py), and [SSE resume](https://github.com/Relayna/relayna/blob/v1.14.0/src/relayna/status/stream.py).

For current task services, see the [Relayna SDK](https://github.com/Relayna/relayna-sdk) and the [integration boundary](clients.md#relayna-task-services). The original assessment of Redis dependencies also covered workflow contract state, child-task lookups, DLQ indexes, observation stores and service feeds. The prototype exercises event delivery, work delivery, and atomic task completion. The single-node prototype lacks replicated commit, automatic failover and authenticated namespaces. [Packing and payload retirement](storage.md) have narrower scope than general work-topic reclamation. Kafka wire compatibility is a separate product decision.

## Blocking claim notifications

When an empty claim opts into a wait, the broker registers it before releasing
the store lock. A single append wakes one waiter per matching topic, group and
partition scope. An unscoped waiter and a partition-specific waiter can race for
the same work. The lease transaction still decides ownership. Distinct groups
remain independent.

A successful claim also updates sleeping workers’ local expiry timers. This
lets another worker reclaim abandoned work without a new publish or an
immediate database query by every waiter. If timer updates overflow, waiters
recheck the database. Changes that can affect several eligibility decisions,
such as a task move, delayed retry or a shared quota release, still wake a
broader set of waiters. A wait deadline limits parking time, and storage and
scheduling latency can extend the total request duration.

With [control-triggered wakes](workers.md#wake-on-feedback-or-cancellation)
enabled, a claim on `<service>.tasks` saves the highest published offset in
`leases.wake_after`. Renewal preserves it. Deferral checks the matching feedback
and cancellation history after that offset in the settlement transaction.
This covers input that arrived between the worker's last read and settlement.
Only deferred rows keep this offset in the retry state.

A later control makes matching deferred rows visible in the same coordinator
transaction that publishes the record. The broker notifies waiting workers
after commit. Startup checks outstanding deferrals against the recovered
record index before accepting claims, so a journal sync that survived a
lost coordinator commit still wakes the task. This offset is internal to
the lease and leaves consumer checkpoints and task replay cursors unchanged.

## Operator data

The optional dashboard uses five read-only endpoints beneath
`/dashboard/api/`. Enable them with `SPOOLTAIL_DASHBOARD=1` only on a trusted
operator listener. The API can enumerate identifiers and read task payloads.
Protect the entire broker at the gateway, including the existing redrive route.

- `overview` returns process and storage statistics. Publish time includes work
  from dispatch through durable commit. Only new records count. Claim time covers
  successful selection and lease creation, excluding parking. Samples represent
  completed one-second intervals over the last minute, with null latency for idle
  intervals. Process counters reset on restart.
- `queues` lists groups that have acquired a lease or have a parked worker.
  `consumers` includes stream lag and partition ownership. Each group’s statistics
  are read independently to allow worker traffic between reads.
- `dead-letters` lists failures across work groups. Workers may send an optional
  nonblank `reason` of up to 1,024 UTF-8 bytes with a dead-letter settlement over
  HTTP or gRPC. Redrive clears the reason. These fields also work with the
  dashboard disabled.
- `tasks` reads retained events newest first, optionally filtered by exact
  `task_id`. The API respects hot retention and caps the sum of journal frame
  bodies per page at 2 MiB. Optional lease tracking uses coordinator-local
  triggers to retain the last 32 observed transitions per work offset. When
  tracking is off, no transitions are added. Current lease states without a
  captured transition have no observation timestamp.

Lists return up to 24 items. Pass the opaque `next` token as `after` to continue,
or as `before` for tasks. A null token ends the listing. The page order is stable
for a fixed data set. These are live views, not point-in-time snapshots.
