# Running one Spooltail broker on zone-redundant Azure Disk

The [AKS profile](https://github.com/Relayna/relayna-spooltail/blob/main/deploy/aks/values-aks-zrs.yaml) runs one broker against one persistent volume. [Azure Disk ZRS](https://learn.microsoft.com/en-us/azure/reliability/reliability-storage-disk) synchronously replicates the disk across three zones in one region. After node loss, Kubernetes can schedule a replacement and the Azure Disk CSI driver can reattach the same disk in another zone. **Expect downtime** during eviction, detach, attach and broker recovery. This provides storage replication only. There is no broker consensus, standby reader, cross-region recovery or guaranteed recovery time.

For [automatic single-writer recovery and verified copies](ha.md), check the CSI fencing and access mode requirements before choosing a class. The base AKS profile below uses ordinary single-node startup.

## Fresh installation

Run the chart commands from the repository root with Helm and kubectl. Confirm your cluster context, namespace and permission to provision billable storage before proceeding. Use an AKS cluster with [Azure Disk CSI](https://learn.microsoft.com/en-us/azure/aks/create-volume-azure-disk), Premium ZRS support in its region, disk quota and spare Linux amd64 capacity across zones. Benchmark journal sync latency and size both the disk and resource requests for your workload. The profile starts at 32 GiB, 250m CPU and 256 MiB of memory.

1. A cluster administrator should create the [storage class](https://github.com/Relayna/relayna-spooltail/blob/main/deploy/aks/premium-zrs.yaml) once. If the name already exists, verify its CSI driver, SKU, binding and reclaim policies against the file before proceeding. The class is shared independently of Helm releases.

    ```sh
    kubectl create -f deploy/aks/premium-zrs.yaml
    kubectl get storageclass spooltail-premium-zrs -o yaml
    ```

2. Install a new release. The [AKS storage class](https://learn.microsoft.com/en-us/azure/aks/concepts-storage) waits for a pod before provisioning. A pending claim before scheduling is normal.

    ```sh
    helm install spooltail deploy/helm/spooltail --namespace tasks --create-namespace \
      -f deploy/aks/values-aks-zrs.yaml --wait --timeout 20m
    kubectl -n tasks get pods,pvc -o wide
    kubectl get pv "$(kubectl -n tasks get pvc spooltail-data -o jsonpath='{.spec.volumeName}')" -o yaml
    ```

3. Record the claim UID, PV name, CSI volume handle and reclaim policy. Verify the actual Azure disk SKU is Premium_ZRS. Keep these identifiers with the recovery plan. In a second terminal, query `curl -fsS http://127.0.0.1:7474/partitions` and `curl -fsS http://127.0.0.1:7474/stats` while forwarding the service.

    ```sh
    kubectl -n tasks port-forward service/spooltail 7474:7474
    ```

The chart defaults to an internal ClusterIP with anonymous HTTP and plaintext gRPC. [Enable broker access](deployment.md#upgrade-to-100) and protect the service network. Restrict access to trusted clients and use an authenticated, encrypted gateway where needed. The dashboard is off by default. Add `--set dashboard.enabled=true` to the Helm command to set `SPOOLTAIL_DASHBOARD=1` and serve `/dashboard/` on the same HTTP listener. Without broker access anyone with HTTP reachability can use it. Enable only with appropriate operator access controls.

## Existing releases and retention

**Never apply this profile directly to an existing populated PVC.** A class change cannot migrate an existing volume. Before any upgrade, take a verified offline backup, record the current claim and save your values. Inspect the rendered manifests before applying them.

| Configuration | PVC lifecycle |
| --- | --- |
| Default chart | Helm manages `<release>-data` and removes it on uninstall. A `Delete` PV policy can then destroy the backing disk. |
| `persistence.keep=true` | Helm adds [resource-policy keep](https://helm.sh/docs/howto/charts_tips_and_tricks/#tell-helm-not-to-uninstall-a-resource). The PVC survives removal from the release and needs manual management afterward. |
| `persistence.existingClaim=<name>` | The chart references a same-namespace PVC without creating it. Size, class and keep settings are ignored. |
| AKS profile | Combines `keep` with a [Retain PV policy](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#retain). Even if the PVC is deleted, a storage administrator must reclaim the PV and disk. Retained storage continues to incur charges. |

To protect an existing chart-managed claim, **first** perform a separate upgrade preserving its name, size and class. Use the updated chart with the existing release's settings and review any image overrides. Verify the annotation and original PV identity before removing the release or switching to an externally managed claim.

```sh
helm get values spooltail -n tasks -o yaml > saved-values.yaml
helm upgrade spooltail deploy/helm/spooltail -n tasks --reuse-values \
  --set persistence.keep=true --wait --timeout 20m
kubectl -n tasks get pvc spooltail-data -o yaml
```

Keep this setting on subsequent upgrades. It does not change the underlying PV policy. After uninstall, confirm the retained PVC is still bound to the expected disk. Reinstall with the saved values plus `--set-string persistence.existingClaim=spooltail-data` and verify the mount before admitting traffic. If the claim is missing or the PV is released, stop and have the administrator recover the original disk or restore a backup. A new empty disk with a familiar name is unsafe.

## Backups and migration to ZRS

1. Pause producers and consumers. Record a known event ID, its offset and a consumer checkpoint. Stop the Deployment as shown below and verify the writer has exited. Back up the entire offline `/data` volume, including journals, packed files, SQLite index and recovery files. A journal alone omits consumer and settlement state. Store independent backups outside the failure domain and protect consumer outcome databases separately.
2. Restore into a **new**, exclusive PVC using `spooltail-premium-zrs`. Use a consistent snapshot restore or an offline copy with a single maintenance pod. Account for `WaitForFirstConsumer`. Preserve directory structure and write access for UID/GID 10001. Remove the maintenance pod and wait for unmount before starting the broker.
3. With the old release stopped, install an isolated release using the profile and `--set-string persistence.existingClaim=<restored-claim>`. Match the original broker version and settings for the restore drill. Compare recorded events and checkpoints and test an append, claim, settlement and replay before redirecting clients. Keep the source offline for rollback. After new writes, reconcile divergence before any rollback.

Replication also copies accidental deletions and corruption. Monitor free space and backup age, and test restores. PVC retention is independent of [topic retention](storage.md#configure-audit-input-retention), which can expire history while the disk is healthy.

## Recovery drill and incident response

On isolated staging, pause traffic and record the disk identity and a canary event. To exercise a controlled restart, stop the writer and wait for the pod to disappear.

```sh
kubectl -n tasks scale deployment/spooltail --replicas=0
kubectl -n tasks wait --for=delete pod -l app.kubernetes.io/instance=spooltail --timeout=5m
kubectl -n tasks get pods -l app.kubernetes.io/instance=spooltail -o wide
```

Confirm the old process has exited and the disk has detached. For a cross-zone drill, have the cluster operator exclude the old zone from scheduling in staging and confirm spare capacity elsewhere. Resume with exactly one broker.

```sh
kubectl -n tasks scale deployment/spooltail --replicas=1
kubectl -n tasks rollout status deployment/spooltail --timeout=20m
kubectl -n tasks get pods,pvc -o wide
```

For an unplanned outage, inspect pod events, CSI attachment status and broker logs before intervening. A replacement may already be pending. **Never force-delete the pod, remove the lock, or detach a disk from a node that might still write.** If the node is unreachable, have the cluster operator verify it is powered off and fenced before following [Kubernetes node recovery guidance](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/). A timeout alone cannot prove shutdown.

[Recreate](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#recreate-deployment) orders revision upgrades. [ReadWriteOnce](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes) permits multiple pods on the same node. Never scale above one, share the claim, or run the broker on network file shares. The writer lock is a local safeguard.

The startup probe checks the gRPC socket every five seconds for up to ten minutes by default. Increase `startupFailureThreshold` and the Helm timeout together for long recoveries. Readiness checks HTTP `/partitions`. Liveness checks TCP connectivity only. Neither proves durable writes. After every recovery, recheck the PV and disk identity, read the canary and checkpoint, test a fresh write, and measure downtime. Expect expired leases and possible redelivery. Retry uncertain publishes with their original event ID and payload. Investigate retention gaps before advancing affected readers.

## Validate without deploying

Run `helm lint --strict deploy/helm/spooltail -f deploy/aks/values-aks-zrs.yaml` and `uv run --python 3.11 --script tests/helm_deployment.py`. These checks render manifests locally. A live staging drill is still needed to verify node fencing, disk attachment and recovery times.
