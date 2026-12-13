# Storage and retention

Run commands from the repository root. Use a fresh test directory for experiments. Back up the entire offline volume before changing retention or index mode. A shorter window can remove events on the next sweep. Stop if a reader still needs that range. See [recovery boundaries](delivery.md#recover-with-the-same-volume) and [AKS recovery](aks-recovery.md) before restoring a volume.

## Configure audit input retention

The broker can archive a topic's inputs before advancing its hot history floor. Configure the policy at broker startup with `SPOOLTAIL_RETENTION`.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_RETENTION='{"status":{"hot_for":"7d","retain_for":"90d"}}' \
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

## Reclaim space from sealed journals

Enable background packing with `SPOOLTAIL_PACK_SEALED=1`. By default a sealed segment becomes eligible one hour after its last write. Set `SPOOLTAIL_PACK_MIN_AGE_SECS` to adjust that delay. The broker works through older segments first and starts at most one pack per second. The active journal in each partition stays raw.

Spooltail packs complete journal frames in seekable Zstd blocks at level 1. It keeps a raw segment when packing would increase its size. For each replacement it syncs the packed file and directory, commits the manifest in SQLite, then removes the raw file. A restart can clean up an interrupted switch. The packer needs free disk space for one temporary replacement.

Packed frames retain their original offsets and completion receipts. Replay, work claims, publish retries, index recovery, and audit reads can all use them. Auditing a packed input shares its journal payload. When all references to an old archive BLOB move to packed frames, SQLite can reuse the freed pages.

Disabling packing stops new replacements. Existing packed volumes require a broker that supports this format. Archive expiry removes inputs from audit history. Packed frames can still serve work claims and publish retries.

## Limit disk pressure

Set `SPOOLTAIL_DISK_RESERVE_BYTES` to protect free space for work already in flight. The default of `0` disables admission checks. Below the configured headroom, Spooltail rejects new appends and work claims with HTTP 503 or gRPC `RESOURCE_EXHAUSTED` before writing a journal frame. Exact publish retries can still return their saved receipt. Settlement and completion can use the reserve. Completion still requires enough room for its frame and index updates.

The packer checks and reserves room for a replacement before starting. Packing and archive BLOB writes retry when enough space is available. Admission accounts for broker writes in flight and uses the volume's current free space. Other writers and filesystem allocation overhead can still cause I/O failures.

The HTTP and gRPC stats report free bytes, the configured reserve, raw and packed journal file bytes, and the number of packing checks paused by low space. `archive_pending_records` counts unarchived records on configured topics, including records still inside their hot window. `retired_segments` counts durable segment retirement markers.

## Retire expired audit-only payloads

Set `SPOOLTAIL_RETIRE_AUDIT_TOPICS='["status"]'` to declare that a topic is used for replay and audit. The broker persists this declaration and rejects claims on the topic. Each named topic needs a retention policy and must have no existing work leases. Enable journal packing to make sealed raw segments eligible for retirement.

A packed file can be removed once every frame in it belongs to an audit-only topic, is past total retention, and has left both hot replay and the audit index. A paused policy or a record from a work topic pins the file. Spooltail commits segment markers, original offsets, completion receipts, and SHA-256 event fingerprints before unlinking the file. These receipts persist for the life of the volume so exact retries retain their original offsets and conflicting retries fail. Payload bytes can be reclaimed while deduplication and index metadata continue to grow.

## Use a SQLite index per partition

Set `SPOOLTAIL_INDEX_MODE=partitioned` on startup to give each partition its own SQLite index. The setting is saved on the volume. An existing volume retains its offsets, tasks, leases, checkpoints, and journal files. Keep using a partition-aware binary with that volume. Fresh volumes use the shared index by default, or you can select it explicitly with `SPOOLTAIL_INDEX_MODE=shared`.

Partitioned mode keeps the registry, task placements, leases, and checkpoints in `index.sqlite`. Each new record is synced to its partition journal before it is indexed in `partition-indexes/<id>.sqlite`. The journal contains the assigned offset and any completion receipt. Partition indexes use WAL with `synchronous=NORMAL` to avoid a second sync on every append. Startup replays any index entries lost after a power failure from the synced journal. The coordinator still uses full synchronous commits. The broker publishes records in global offset order, so an unscoped replay reader can still checkpoint a contiguous prefix. A slow earlier write can delay later acknowledgements.

Startup rebuilds the in-memory replay index from the SQLite files and recovers only journal suffixes. The original index provides the history that predates the upgrade. Rebuilding the replay index adds startup work and uses memory proportional to retained index rows. A backup needs a consistent snapshot of the entire data directory.

### Batch partition index updates

Set `SPOOLTAIL_INDEX_BATCH_SIZE=32` with partitioned indexes to enable one background index writer per partition. The default size of `1` uses inline index updates. A worker commits up to the configured number of rows at once and flushes a partial batch after about 10 ms. Each queue is bounded, so sustained index stalls apply backpressure.

In this mode, up to 16 queued publishes on a partition can share a journal sync. A writer gathers requests that are already waiting, with no batching timer on the journal path. After sync, the partition can start its next write while durable records wait for their turn in global replay order.

The broker syncs the event journal before acknowledging the append. Global replay uses the in-memory index, and completion settlement still commits to the coordinator before acknowledgement. After a crash, startup can replay a longer journal suffix while rebuilding index rows that were still queued.
