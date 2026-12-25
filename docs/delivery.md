# Choose a delivery model

A topic holds records. How you read it determines who sees each record and what survives a disconnect. In the [local walkthrough](quickstart.md), a worker finishes T7 once. A browser and an audit reader can each read its completion independently.

![A jobs lease completes with E42 on status. The audit group saves a numeric checkpoint and the browser resumes after E41.](assets/delivery.svg)

| If you need to… | Read with | Save for recovery |
| --- | --- | --- |
| Share jobs among worker replicas | Claim work in the same topic and work group | The broker tracks each lease, generation and settlement. Keep the lease for this attempt. |
| Apply every retained status to a projection | Read and commit a stream group | The broker saves a numeric offset per topic and group, optionally per partition. |
| Reconnect a single task view | Fetch history or subscribe over SSE, WebSocket or gRPC | The client saves the last processed event ID for that topic and task. |

## Finish a job

1. Publish once with a stable `task_id` and `event_id`. On an ambiguous response, resend the exact payload, including timestamps. Different content under the same identity conflicts.
2. Claim in the intended group. An empty claim means no eligible record was available. Each new group has independent progress, so giving each replica its own group can repeat work.
3. Keep the returned offset and generation. Allow time for processing and settlement. Renew before expiry if needed. A worker that loses its lease must stop. Another worker can reclaim the same offset with a new generation.
4. Use `settle` with `ack` for work that needs no terminal event. Use `complete` to acknowledge the lease and append a terminal status together. A standalone status publish leaves the lease unsettled. For a temporary failure, retry with a delay. To [wait for user input](workers.md#wait-for-user-input), use `defer`. For an operator decision, [dead-letter the record](workers.md#inspect-and-redrive-dead-letters).

On a [topic configured for work retirement](storage.md#reclaim-completed-work), use a declared group. Check the configured retry window before replaying an old publish. After its fingerprint expires the broker rejects the identity, including exact retries.

Try the [lease expiry drill](workers.md#reclaim-an-expired-lease) to see a late acknowledgement rejected.

**A handler can run twice.** A lease fences broker operations. It cannot undo a payment, file write or other external effect that happened before the worker crashed. Deduplicate at the destination with a stable operation ID that survives reassignment. For tasks with feedback, [seal before writing the result](workers.md#seal-feedback-before-publishing-artifacts).

## Resume a reader

Stream consumers commit only the consecutive records whose effects are durable. A crash before commit can repeat those records. Offsets span topics and partitions, so the next matching offset can skip numbers. Use the returned offset. Keep one logical reader per manual checkpoint or use [managed assignments](partitions.md#manage-stream-consumer-groups).

For one task, `Last-Event-ID: E41` excludes E41. Persist the ID after handling the event. If the saved cursor might already be terminal, read `/latest` before reopening a live subscription. A socket write alone proves nothing about application processing.

A gap means the requested cursor is unknown or history has expired. Stop consumers that require every transition until you can recover the missing range or approve a loss policy. A display that can tolerate missing states can fetch retained history **without** a cursor. Passing the earliest retained ID as `after` skips that event. [Audit history](storage.md#configure-audit-input-retention) may extend beyond the hot window when configured.

For a [three-member cluster](cluster.md), reconnect through the leader endpoint. An election fences previous work attempts and managed membership. Reclaim work or rejoin the group while preserving committed offsets and last processed task event IDs.

## Recover with the same volume

| Failure | What to do |
| --- | --- |
| Publish or completion reply lost | Retry the same event. For completion reuse the original lease and terminal event. A committed completion returns the original offset even after expiry. On `stale_lease`, stop that attempt. |
| Broker stopped during a write | Verify the old writer has exited. Restart one compatible binary with the same data directory and settings. A complete journal suffix can be recovered. An incomplete final frame can be discarded. Check the receipt or retry the identical request. |
| Lock held, complete frame corrupt, volume missing or identity uncertain | Stop. Preserve the volume and logs. Never remove a lock to force a second writer or initialize an empty replacement as recovery. Verify fencing and restore a known consistent backup in isolation. |

For process failover on the existing disk or a verified online copy, see [access and recovery](recovery.md).

Back up the **entire offline directory**, including journals, packed files, SQLite indexes and SQLite recovery files. Journals alone cannot restore all settlements and checkpoints. Protect external consumer databases separately. Review the [storage design](design.md#commit-crash-and-restart) and [AKS recovery drill](aks-recovery.md#recovery-drill-and-incident-response) for failure boundaries.
