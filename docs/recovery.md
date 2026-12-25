# Protect and recover a Bridge deployment

Spooltail keeps one writer per volume. For enrolled 1.3.0 volumes follow [single-writer high availability](ha.md). That mode schedules copies automatically and requires `restore-ha` for all its snapshots, including manual captures. The procedures on this page cover ordinary volumes and on-demand copies.

| Failure | Recovery | What survives |
| --- | --- | --- |
| Broker process exits, disk is healthy | A local standby can take the writer lock. | Committed work, checkpoints, effects, receipts and stream positions on the same volume. Workers reclaim active leases. |
| Node fails, replicated disk is healthy | Fence the old node and [reattach the disk](aks-recovery.md). | State on the attached disk, subject to the disk's durability guarantees. Allow for detach and recovery time. |
| Disk is lost or damaged | Fence the old deployment, verify a separate snapshot and restore in isolation. | Only state captured in that snapshot. Reconcile later changes before reopening traffic. |

These modes have no broker quorum or cross-host leader election. The broker acknowledges writes on its primary volume. Outside HA mode, a snapshot runs on demand and copies the full retained state. Schedule copies externally at a frequency consistent with the amount of data you can afford to lose.

## Isolate a tenant

Use a dedicated broker process, data volume, replica location, network boundary, TLS identity and set of secrets for each tenant. All workers with the same broker key can read or change work across that broker's topics. Service quotas govern load. Private checkpoints additionally require a namespace key.

1. Stop the old process and [back up the complete offline directory](delivery.md#recover-with-the-same-volume). Verify the volume belongs to the intended tenant. An unbound volume takes the tenant name from the first protected open.
2. Generate distinct random keys in a private directory outside the data and replica volumes. Change the tenant name before running this example. Distribute only the required file to each principal.

    ```sh
    umask 077
    python3 - <<'PY'
    import json, secrets
    keys = {"tenant": "reports-prod"}
    for role in ("worker", "operator"):
        keys[role] = secrets.token_urlsafe(32)
        with open(role + ".key", "x") as out:
            print(keys[role], file=out)
    with open("access.json", "x") as out:
        json.dump(keys, out)
    PY
    ```

3. Set `SPOOLTAIL_ACCESS_FILE` to the absolute path of `access.json`. Both keys must be distinct, with 32–256 visible ASCII bytes each. Use independent [namespace keys](clients.md#private-bridge-checkpoints) and [webhook secrets](clients.md#bridge-service-profiles). Configure [gRPC TLS](clients.md#enable-grpc) for service traffic. A protected broker rejects plaintext gRPC and benchmark listeners.
4. Start the broker. It stores the tenant name in the coordinator. A missing access file or a mismatched tenant fails startup on subsequent opens, including offline maintenance. Rotation requires restarting the primary and any waiting standby with the new file. The tenant name stays fixed. Keep filesystem and deployment configuration access restricted to trusted administrators.

| Client | Credential | Authority |
| --- | --- | --- |
| gRPC service | Worker key as `x-spooltail-token` | Work, history, subscriptions, stream groups and stats. A private Bridge operation also requires its namespace bearer token. |
| gRPC administrator | Operator key as `x-spooltail-token` | Service operations plus partition creation, task moves and dead-letter redrive. Namespace checks still apply. |
| HTTP, dashboard, SSE and WebSocket upgrade | `Authorization: Bearer <operator key>` | Operator access, including writes, requeues and configured snapshot creation. |
| Callback adapter | [Signed request](clients.md#signed-job-wake-ups) | Only the configured wake path. The adapter needs no broker key. |

Keep HTTP on loopback or an isolated private hop behind a TLS gateway. Use the gateway to authenticate browser users, check the origin and authorize routes and methods before inserting the operator header. Strip caller-supplied credentials and protect against cross-site writes. Never embed keys in URLs or dashboard JavaScript. The operator token can modify every queue.

For the native CLI set `SPOOLTAIL_OPERATOR_TOKEN_FILE` to the path of `operator.key` and run `spooltailctl --json doctor`. The client requires HTTPS or loopback when a key is configured. For SDK 1.19.0, use the [worker token settings](clients.md#authenticate-a-service).

## Start a local standby

Start the primary normally with access enabled. On the **same host**, launch one additional process with the same local filesystem, configuration, listener addresses and TLS files.

```sh
spooltail standby
```

The standby requires an existing protected volume. It blocks on the existing exclusive writer lock before opening SQLite, recovering state or binding any listener. A hung process retains ownership. Never unlink the lock, share a SQLite WAL over a network filesystem, or start independent writers on copies of the disk.

When the primary exits, the standby recovers journal suffixes and pending Bridge transitions. It expires pending work leases and removes managed stream memberships and assignments. Old attempts cannot settle new work. Workers must reclaim, managed readers must rejoin, and task readers resume from their own last handled event IDs. Retry ambiguous completions with their original identity. Delayed work keeps its deadline. An external operation may already have happened, so always reconcile uncertain effects.

Stop the standby **first** for an offline backup, maintenance or planned shutdown. Once promoted, the standby is the active broker. Restart clients and provision another waiting process as needed. On Kubernetes use one pod and the storage provider's fencing and reattachment procedure. The chart does not launch a second pod against the PVC.

## Create an online replica

Provision a separate, private, writable directory on independent storage. Set `SPOOLTAIL_REPLICA_DIR` to its absolute path before startup. It must be outside the data directory and cannot be its parent. Both access control and this setting are required. In Helm supply a distinct existing PVC with `replicaClaim`.

On the broker host, send an empty authenticated POST. Save the response in a trusted location separate from the snapshot. This example keeps the token out of process arguments.

```sh
python3 - <<'PY'
import os, pathlib, urllib.request
token = pathlib.Path(os.environ["SPOOLTAIL_OPERATOR_TOKEN_FILE"]).read_text().strip()
request = urllib.request.Request("http://127.0.0.1:7474/replicas", method="POST",
                                 headers={"Authorization": "Bearer " + token})
with urllib.request.urlopen(request) as response:
    print(response.read().decode())
PY
```

A successful response contains `snapshot` (the directory name) and `sha256` (the manifest digest). A busy journal, pending append or concurrent snapshot returns HTTP 409. Retry when traffic subsides. A lost response may leave a completed copy. Make a new copy if you lack a trusted digest.

The broker pauses store operations while backing up SQLite and pinning each live journal file and length. It releases the store lock before copying journal bytes. A packed file stays readable even if the original is retired during the copy. Retired payloads remain retired. Provision file descriptors for all retained segments and capacity for a full copy per snapshot. Monitor copy duration, free space and the age of the most recent verified restore. Manage retention externally. Never serve a snapshot or an abandoned staging directory directly.

## Restore a verified replica

1. Fence the original writer and standby, stop services and callbacks and isolate recovery traffic. Record the trusted snapshot name and digest. Preserve the damaged volume. A digest obtained only from the suspect copy cannot establish its authenticity.
2. Generate **new** worker and operator keys under the same tenant name, in a new private directory. Rotate namespace and callback keys separately. Discard old leases and cached stream ownership. A restored timeline can reuse offsets and generations allocated after the snapshot.
3. Set `SPOOLTAIL_DATA` to a new, nonexistent directory under an existing writable parent. Use that same broker identity and file ownership for recovery and the eventual server process.

    ```sh
    export SPOOLTAIL_DATA=/data/recovered
    export SPOOLTAIL_ACCESS_FILE=/secrets/recovery/access.json
    spooltail restore "/replicas/${SNAPSHOT:?}" "${SHA256:?}"
    ```

4. Restore verifies the pinned manifest, tenant, format and file digests, recovers the copy in a private staging directory, fences active attempts and retires the snapshot's broker keys. A successful rename publishes the recovered directory. The command exits without starting listeners. Preserve any staging directory left after a crash for investigation.
5. Start the recovered broker in isolation with compatible service profiles, retention, TLS and checkpoint configuration. Check task history, terminal receipts, stream positions and private state. Compare provider submissions, dispatches and cancellation decisions against external records. Missing receipts do not prove an operation never ran. Reconcile consumer positions and deduplicate downstream effects before allowing new work. Only then switch traffic and provision a fresh standby.
