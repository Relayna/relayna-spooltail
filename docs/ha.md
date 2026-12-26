# Single-writer high availability

Use this mode for a protected Spooltail broker on a replicated block volume. Kubernetes restarts the broker or reschedules its pod. The storage provider must revoke the former host's access before another host can write. The replacement automatically recovers the same volume, invalidates old attempts and binds its listeners. There is a service interruption during failover.

| Failure | Recovery path | Data at risk |
| --- | --- | --- |
| Process exits | A local candidate or the restarted container acquires the writer lock. | Unacknowledged operations may have committed. Retry with the original event and operation IDs. |
| Node or zone lost | Kubernetes and the storage provider fence the failed node and reattach the volume. | Committed state depends on the storage provider's replication and durability guarantees. |
| Disk lost or damaged | An operator fences the old deployment and restores a verified copy onto a new disk. | All changes after the selected capture point, including settlements and private checkpoints. |
| Copy storage unavailable during operation | The broker reports the error and retries. | The recovery point ages until a copy succeeds. Both volumes must be mountable to start the pod. |

This profile relies on storage fencing. For majority commits across independent disks see [three-member replication](cluster.md). A writer epoch identifies an activation on one volume. It cannot fence a machine with an independent copy of the disk. A hung writer keeps its lock. Never delete the lock, run brokers on cloned volumes concurrently, or share the SQLite WAL across hosts.

## Install on Kubernetes

Use a replicated CSI block storage class with a local filesystem, durable sync, exclusive attachment and [ReadWriteOncePod support](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes). The chart requests that mode for new HA claims. Check the actual replication and fencing guarantees of the selected class. Existing claims keep their own access mode. Review [node shutdown and recovery](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/) with the cluster operator. If the old host might still issue writes, keep the replacement offline until fencing is confirmed.

Provision a separate, private replica PVC accessible from the recovery zone. Give UID/GID 10001 access to both filesystems. Size the second PVC for at least one more full copy than the retention count, plus staging space and manual copies. Configure the [production Secret and private network](deployment.md#install-the-production-profile). Keep the same namespace, cluster identifier and PVC identity across upgrades. Use your own image repository with a 2.0.0 image until one is published.

For a **new** installation, create a local values file like this one. Replace the sample identifiers before installing.

```yaml
bridgeSecretName: spooltail-keys
replicaClaim: spooltail-recovery
persistence:
  storageClassName: replicated-block
  size: 32Gi
ha:
  cluster: reports-prod
  replicaIntervalSeconds: 300
  replicaKeep: 3
```

Enroll once using an offline Job. Inspect the rendered resources before installation. The example assumes a new release named `spooltail` in the current namespace.

```sh
chart=deploy/helm/spooltail
helm install spooltail "$chart" -f "$chart/values-production.yaml" \
  -f "$chart/values-ha.yaml" -f site-values.yaml \
  --set ha.operation=initialize --wait --wait-for-jobs --timeout 15m
kubectl logs job/spooltail-initialize
helm upgrade spooltail "$chart" -f "$chart/values-production.yaml" \
  -f "$chart/values-ha.yaml" -f site-values.yaml \
  --set ha.operation=serve --wait --timeout 15m
```

Only the serving phase runs a Deployment. It uses one replica, the Recreate strategy and the existing Service. The HA overlay puts the coordinator and journals under `/data/broker`. Regular starts require an enrolled, matching volume. They never initialize an empty replacement or select a backup automatically. Keep `ha.operation=serve` on subsequent upgrades.

**Existing 1.2.0 deployments** need a planned maintenance window. Drain clients, stop the standby and writer, back up the entire volume and verify the disk and tenant. Preserve its original data path. Set `ha.dataSubdirectory: ""` for an existing database at `/data/index.sqlite`. Do not change a bound claim's access mode in place. Use an exclusive existing claim with appropriate fencing or migrate the offline data onto a fresh replicated disk. Enroll it before allowing the replacement to serve. Keep using HA mode with this volume. To roll back, restore the pre-enrollment backup and matching binary.

## Run directly

Start with [broker credentials](recovery.md#isolate-a-tenant). Use unique private paths, one cluster name and the same configuration for all contenders. Run enrollment once with the broker offline.

```sh
export SPOOLTAIL_DATA=/data/broker
export SPOOLTAIL_ACCESS_FILE=/etc/spooltail/access.json
export SPOOLTAIL_REPLICA_DIR=/replicas
spooltail ha-init reports-prod
spooltail ha reports-prod
```

For process failover on **one host**, a second `spooltail ha reports-prod` process can wait on the same local lock with the same listeners. It cannot open SQLite or serve clients until it acquires the lock. Stop waiting processes before planned shutdown, maintenance or key rotation. The Kubernetes profile relies on container restart and storage reattachment.

On activation the broker recovers journals and pending Bridge writes first. It then advances the epoch, expires active work leases and removes managed stream ownership in one transaction. Workers must reclaim and managed readers must rejoin. Delays, completed receipts, private state and committed consumer positions survive. Task readers resume using their own last processed event IDs. See [delivery recovery](delivery.md).

## Monitor recovery copies

The first capture starts automatically. `SPOOLTAIL_REPLICA_INTERVAL_SECS` controls the wait after each successful copy (1–86400 seconds, default 300). `SPOOLTAIL_REPLICA_KEEP` controls retention (1–1000, default 3). A failed cycle retries after at most ten seconds. Automatic copies are asynchronous full snapshots. Each capture briefly blocks new publishes while in-flight publishers finish, SQLite files are backed up and journal lengths are pinned. Bulk journal copying and file verification run after admission resumes. Measure this pause on realistic volumes.

Save each verified receipt outside both volumes in a trusted log. The broker emits it on stderr after recording it in the coordinator. With the operator token file configured, inspect the latest receipt using the [native CLI](cli.md).

```sh
spooltailctl --json request /ha
```

- `writer_epoch` and `recovery_ms` identify the activation and time spent recovering after lock acquisition. Measure end-to-end recovery separately, including scheduling, attachment, routing and client reconnect.
- `latest` contains the snapshot name, manifest SHA-256, cluster, writer epoch, capture time and high-water offset. It is null before the first successful automatic copy. The receipt records past verification. Test actual restores separately.
- `age_seconds` measures time since capture. `lag_offsets` measures the difference in broker offsets. Check age even when lag is zero because leases and checkpoints can change without a publish. The recovery point depends on capture duration, interval and failures.
- `copying` and `failures` report activity and errors since process start. [Prometheus and Grafana](operations.md#configure-monitoring) expose these signals without snapshot names, keys or digests. Set alerts to your recovery objective.

Rotation removes only recorded automatic copies after a newer copy has been verified. [Operator snapshots](recovery.md#create-an-online-replica) stay outside rotation. A crash can leave a staging directory or an uncatalogued snapshot. Preserve and inspect those separately. Reserve enough file descriptors for every retained journal segment.

## Restore after primary disk loss

1. Stop producers, workers, candidates and callbacks. **Fence the original deployment and confirm the old disk cannot accept writes.** The command requires explicit confirmation. It cannot verify external fencing. Keep the old volume isolated.
2. Select the snapshot and its pinned digest from trusted external records. Check its cluster and age. Provision fresh operator and worker credentials for the same tenant. Rotate namespace and callback secrets separately. Use a new destination under an existing writable parent.
3. Run the offline restore. Supply the maximum acceptable age in seconds. The example allows up to one hour.

    ```sh
    SPOOLTAIL_DATA=/new-disk/broker SPOOLTAIL_ACCESS_FILE=/new-keys/access.json \
      spooltail restore-ha reports-prod "/replicas/${SNAPSHOT:?}" "${SHA256:?}" 3600 --source-fenced
    ```

    On Kubernetes use an isolated **new** release and empty destination with the same HA profile and cluster name. Set `ha.operation: restore`, `ha.dataSubdirectory: broker` and the following values under `ha.restore` in the local values file. The Job mounts the source read-only and starts no listeners.

    ```yaml
    ha:
      cluster: reports-prod
      operation: restore
      dataSubdirectory: broker
      restore:
        sourceFenced: true
        snapshot: snapshot-REPLACE
        sha256: "REPLACE_WITH_TRUSTED_DIGEST"
        maxAgeSeconds: 3600
    ```

4. The broker checks the pinned manifest, tenant, cluster, age, keys, file digests and recovered epoch and offset. It fences attempts, retires the source credentials and clears the restored copy catalog before publishing the directory. The restored writer cannot prune copies from the original timeline.
5. Check the Job result and keep traffic isolated. Remove the restore settings, supply writable independent copy storage and start `ha.operation=serve` against the recovered disk. Compare task histories, provider dispatches, cancellations and consumer positions against external records. Discard stale ownership and reconcile uncertain effects before switching traffic. Offsets, epochs and generations from after the capture can be reused on a restored timeline.
