# Three-member replication

Spooltail 2.0.0 adds an opt-in replicated mode. One leader serves clients. Three voters keep independent durable state. A write needs two votes. The default broker still uses one volume. For existing Kubernetes PVCs, see [storage-fenced HA](ha.md).

## Choose a deployment

| Mode | Where state lives | Failure behavior |
| --- | --- | --- |
| Standalone | One local volume | Restart the broker on that volume. |
| HA | One replicated, exclusively attached volume | The storage provider fences the old writer before reattachment. |
| Cluster | Three independent voter directories | Two voters can elect a writer and commit without the third. |

Cluster mode uses the shared SQLite index and supports multiple journal partitions. A mutation checkpoints the coordinator and saves changed 64 KiB blocks, journal suffixes, file lengths and removal records. The writer acknowledges after its own durable vote and the first matching peer vote. Each peer has a separate worker with at most one queued request. A slow third voter can skip intermediate versions and catch up from the latest state.

## Size the volumes

There is no fixed replication state size ceiling. The per-record limit and [disk admission policies](storage.md#limit-disk-pressure) still apply. Configure retention and free-space alerts separately on all three volumes. The writer checks admission on its own filesystem. A follower can run out of disk independently. If one falls behind, restore space and verify catch-up before taking another voter offline.

Budget for the voter database on every member, a full working copy on any member that becomes leader, and temporary space for SQLite write-ahead logs and journal maintenance. A full resync can write the entire state in one transaction. A slow outgoing copy can retain additional WAL pages while new writes continue. Deleted pages can remain allocated for reuse. Measure peak usage during catch-up, including a concurrent write burst. Logical replicated bytes alone understate disk requirements.

Startup verifies stored blocks. Failover can require a full network copy, local reconstruction and journal recovery. Rehearse at your expected retention size and peak write rate, including a paused process, a full disk and loss of one failure domain. Measure client reconnect time, write latency and the time to regain three synchronized voters. The standalone throughput figures do not apply to cluster mode.

## Provision three voters

Use separate, durable filesystems on three hosts in independent failure domains. Each needs local locking and reliable file sync. Use stable, directly routable IP addresses or DNS names with IPv4 records. DNS peers listen on all IPv4 interfaces except for localhost, which binds to loopback. The broker resolves each name when connecting and pins the configured name in membership. Keep clocks synchronized for leases and deadlines. For [Kubernetes and Helm](kubernetes.md), use three independent PVCs, per-voter Secrets and the two-phase installation.

Use a dedicated private CA for this cluster. Issue each voter a separate PEM certificate with its configured peer IP or DNS name in the subject alternative names, client and server authentication usages, and a protected private key. The peer port uses mutual TLS. Every identity trusted by this CA has voter authority and can access private checkpoint data. Restrict network access to the three hosts. Keep broker access keys and checkpoint credentials separate from the peer identity.

Create a config outside each data directory. Keep the cluster name and ordered peer addresses identical. Set `node` to the member's zero-based position. This example is for the first member.

```json
{
  "cluster": "reports-prod",
  "node": 0,
  "peers": ["10.1.0.11:7480", "10.1.0.12:7480", "10.1.0.13:7480"],
  "ca": "/etc/spooltail/peers/ca.pem",
  "cert": "/etc/spooltail/peers/member.pem",
  "key": "/etc/spooltail/peers/member.key"
}
```

Set the same [tenant and broker credentials](recovery.md#isolate-a-tenant), service rules, storage policies and [private checkpoint namespaces](clients.md#private-bridge-checkpoints) on all members. Configure each member's HTTP and optional gRPC client listeners behind a private load balancer. Keep plaintext HTTP inside a trusted network. Only the elected writer opens the client ports.

```sh
export SPOOLTAIL_DATA=/var/lib/spooltail/voter
export SPOOLTAIL_ACCESS_FILE=/etc/spooltail/access.json
export SPOOLTAIL_LISTEN=10.1.0.11:7474
spooltail cluster-init /etc/spooltail/member.json
```

Run initialization **once per empty directory for a new cluster**. It pins the cluster, tenant, voter slot and ordered addresses. Do not run it from a restart hook. Run the next command under a process supervisor on each host with the same environment. Restart failed processes with backoff, including exit code 75.

```sh
spooltail cluster /etc/spooltail/member.json
```

Route client traffic to the server answering `GET /readyz` successfully. Followers listen only on the peer port. A failed HTTP readiness probe on a follower is normal. Use process supervision for liveness. A client whose connection breaks should reconnect through the load balancer and follow the [delivery recovery rules](delivery.md).

## Check cluster health

With the member config, peer credentials and access file, query the voters directly.

```sh
spooltail cluster-status /etc/spooltail/member.json
```

The array follows peer order. A null entry means the member could not be verified or reached. Each reply includes its binary version, highest promised ballot and last accepted `stamp` as a ballot and sequence pair. The `ready` field reports recent synchronization with the current ballot. Run `spooltail cluster-ready /etc/spooltail/member.json` to probe the configured slot. An accepted stamp on one member alone does not establish commitment.

On the leader, use the operator credential to read `GET /cluster`. Check `cluster`, `leader`, `ballot` and `sequence` against the direct voter reports. Each direct report includes `image_bytes` for its local copy.

| Leader field | Meaning |
| --- | --- |
| `in_sync` | Slots reporting the current stamp and promise. Expect all three at steady state. |
| `image_bytes` | Logical bytes of the coordinator and retained journal files. |
| `last_transfer_bytes` | Encoded block stream size of the last nonempty transfer that confirmed a quorum, excluding TLS and the control handshake. |
| `sync_failures` | Failed or superseded sync attempts per slot since this leader started. Check sustained increases alongside missing slots. |

Alert if any slot stays out of sync. Check its disk, process, peer connectivity and certificates. Restart it on its **original** volume. When the returning stamp belongs to the current ballot or matches the exact state selected at election, the writer sends the changed blocks since that stamp. Otherwise it streams a full replacement. An interrupted copy rolls back and is retried on a later probe or write. The voter can be unavailable for status requests while receiving a large transfer.

## Upgrade an earlier 2.0.0 preview

Protocol 2 replaces the preview's single compressed image. Both builds may report the same package version. Check the deployed build revision. A preview leader reports `image_limit_bytes` and `admission_limited`. Protocol 2 removes both fields.

1. Drain clients, check all three stamps agree and stop all three preview processes. Disable automatic restarts during the upgrade.
2. Back up each entire stopped voter directory independently. Keep its slot and original configuration. Allow temporary room for both formats and memory to decode one legacy image per voter.
3. Replace all three binaries and run `spooltail cluster` with each original config and data path. The first start converts the local vote transactionally before opening the peer listener. Promises and accepted stamps survive. Never rerun `cluster-init`.
4. Check all three slots are synchronized and verify retained events and checkpoints before restoring traffic. If conversion fails, preserve the original disks and correct the reported problem. Do not downgrade a converted voter or mix protocols.

## Roll a compatible upgrade

1. Verify the replacement release supports the same peer protocol and can both read and write the current voter format. Rehearse with disposable data. Keep access keys, peer addresses and policies unchanged.
2. Check that all three members agree. Stop one follower with SIGTERM, update the binary and restart it on its original directory. Verify its version with `cluster-status` and wait for all three IDs in `in_sync`.
3. Repeat for the second follower. Stop if any member fails to catch up.
4. Drain the leader with SIGTERM. The remaining two elect a replacement. Expect a client interruption. Verify readiness through the load balancer and check the new ballot. Restart the former leader with the updated binary and confirm all three replicas agree.

Only roll back to a version with bidirectional format compatibility. Incompatible domains refuse peer traffic. Membership changes, online conversion from a standalone volume and rolling from a 1.x binary into a cluster are unsupported.

## Commit and recovery boundaries

A candidate first checks whether another voter has also lost contact with the leader. It then obtains durable promises from a majority for a higher ballot. It selects the newest accepted state in that quorum, fetches it if needed, expires pending work attempts, clears managed stream assignments and commits the recovered state before serving. Ballots identify one proposer by voter slot. Within a ballot the writer serializes operations and increments the sequence for each mutation. A voter verifies the transfer checksum and stored byte count. It commits the blocks, block checksums, file metadata, promise and accepted stamp in one synchronous SQLite transaction before acknowledging acceptance.

Replicated state includes journal ordering, lease generations, settlements, stream offsets, private checkpoints, provider reservations, partition placement and retention decisions. Broker reads and live delivery pass through a majority check. A superseded writer or one unable to confirm quorum exits. A lost response can mean an operation was accepted. Reuse the original event ID and bytes. An external provider still needs stable request keys and reconciliation.

The fault model assumes trusted voters, reliable persistent storage and one identity per slot. Never clone a voter, discard a promise, reset a slot, or initialize replacements to force a majority. If two voters are unavailable, recover the original volumes. If a disk is permanently lost, stop further rolling changes and preserve the remaining voters. This release has no online membership replacement. A majority cannot protect against accidental deletion replicated to all voters. Maintain [independent backups](recovery.md) and rehearse recovery into a separate, isolated deployment. The local working directory is disposable and may contain uncommitted data.
