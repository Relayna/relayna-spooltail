# Three-member replication

Spooltail 2.0.0 adds an **experimental** replicated mode for small, low-write-rate deployments. One leader serves clients. Three voters keep independent durable state. A write needs two votes. The default broker still uses one volume. For existing Kubernetes PVCs, see [storage-fenced HA](ha.md).

## Choose a deployment

| Mode | Where state lives | Failure behavior |
| --- | --- | --- |
| Standalone | One local volume | Restart the broker on that volume. |
| HA | One replicated, exclusively attached volume | The storage provider fences the old writer before reattachment. |
| Cluster | Three independent voter directories | Two voters can elect a writer and commit without the third. |

Cluster mode uses the shared SQLite index, including multiple journal partitions. Each mutation serializes a complete image of the database and active, sealed and packed journal files. Write latency includes snapshot, compression, network and synchronous disk costs. Allow memory and disk for several copies per member. The leader contacts both peers and can wait for a slow peer even with two healthy voters.

**Size limits.** At 192 MiB of uncompressed image data, the leader limits new standalone publishes to leave space for work in progress. At 256 MiB, an oversized image fences the writer. Metadata, checkpoints, maintenance and ongoing work can consume the reserve. Monitor `image_bytes`, set retention early and leave headroom for bursts and upgrades. A workload near the limit can become unavailable. Measure failover under load with your own data. The standalone performance numbers do not apply here.

## Provision three voters

Use separate, durable filesystems on three hosts in independent failure domains. Each needs local locking and reliable file sync. Use stable, directly routable IP addresses. Keep clocks synchronized for leases and deadlines. On Kubernetes use a separate PVC and stable address per voter. The existing Helm chart deploys the standalone or storage-fenced profile only.

Use a dedicated private CA for this cluster. Issue each voter a separate PEM certificate with its peer IP in the subject alternative names, client and server authentication usages, and a protected private key. The peer port uses mutual TLS. Every identity trusted by this CA has voter authority and can access private checkpoint data. Restrict network access to the three hosts. Keep broker access keys and checkpoint credentials separate from the peer identity.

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

The array follows peer order. A null entry means the member could not be verified or reached. Each reply includes its binary version, highest promised ballot and last accepted `stamp` as a ballot and sequence pair. An accepted stamp on one member alone does not establish commitment.

On the leader, use the operator credential to read `GET /cluster`. Check `cluster`, `leader`, `ballot`, `sequence`, `in_sync`, `image_bytes`, `image_limit_bytes` and `admission_limited`. A healthy steady state has all three IDs in `in_sync`. When a voter returns with its original disk, the leader sends a current image on a subsequent probe or commit.

## Roll a compatible upgrade

1. Verify the replacement release supports the same peer protocol and can both read and write the current image format. Rehearse with disposable data. Keep access keys, peer addresses and policies unchanged.
2. Check that all three members agree. Stop one follower with SIGTERM, update the binary and restart it on its original directory. Verify its version with `cluster-status` and wait for all three IDs in `in_sync`.
3. Repeat for the second follower. Stop if any member fails to catch up.
4. Drain the leader with SIGTERM. The remaining two elect a replacement. Expect a client interruption. Verify readiness through the load balancer and check the new ballot. Restart the former leader with the updated binary and confirm all three replicas agree.

Only roll back to a version with bidirectional format compatibility. The initial protocol is version 1. Incompatible domains refuse peer traffic. Membership changes, online conversion from a standalone volume and rolling from a 1.x binary into a cluster are unsupported.

## Commit and recovery boundaries

A candidate obtains durable promises from a majority for a higher ballot. It selects the newest accepted image in that quorum, expires pending work attempts, clears managed stream assignments and commits the recovered image before serving. Ballots identify one proposer by voter slot. Within a ballot the writer serializes operations and increments the sequence for each new image. A voter persists the promise, stamp, checksum and compressed image in a synchronous SQLite transaction before acknowledging acceptance.

Each image carries journal ordering, lease generations, settlements, stream offsets, private checkpoints, provider reservations, partition placement and retention decisions. Broker reads and live delivery pass through a majority check. A superseded writer or one unable to confirm quorum exits. A lost response can mean an operation was accepted. Reuse the original event ID and bytes. An external provider still needs stable request keys and reconciliation.

The fault model assumes trusted voters, reliable persistent storage and one identity per slot. Never clone a voter, discard a promise, reset a slot, or initialize replacements to force a majority. If two voters are unavailable, recover the original volumes. If a disk is permanently lost, stop further rolling changes and preserve the remaining voters. This release has no online membership replacement. A majority cannot protect against accidental deletion replicated to all voters. Maintain [independent backups](recovery.md) and rehearse recovery into a separate, isolated deployment. The local working directory is disposable and may contain uncommitted data.
