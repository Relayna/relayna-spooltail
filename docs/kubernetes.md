# Replication on Kubernetes

Use a fresh release and three independent volumes for [three-voter replication](cluster.md). The Helm chart and plain Kubernetes manifests deploy the same workloads. Choose one installation method. Keep an existing [single-volume installation](deployment.md#use-a-kubernetes-pvc) or [storage-fenced HA release](ha.md) separate. There is no in-place conversion.

## Prepare the cluster

- Provide three schedulable nodes with cluster DNS and IPv4 pod networking. Voters require different hosts by default. For three-zone placement, set `replication.topologyKey` to `topology.kubernetes.io/zone` if the cluster permits hard zone anti-affinity. Plan for replacement nodes in each volume's attachment zone.
- Use a CSI StorageClass supporting `ReadWriteOncePod`, filesystem locking, SQLite WAL and durable sync. Prefer delayed binding and a retain reclaim policy. The production overlay requests **three 32 GiB PVCs**. [Size each voter](cluster.md#size-the-volumes) for recovery and catch-up. The chart retains claims on Helm uninstall. Directly deleting a claim or its namespace can still destroy the volume.
- Check your context and capacity before applying resources. Create a dedicated namespace named `tasks` for this example. Use an image built from the DNS-capable 2.0.0 broker. Override `image.repository` and `image.tag` when using a private build.
- Keep the release name, namespace, cluster domain, unique cluster ID and slot order fixed after enrollment. The example uses release `spooltail`, ID `spooltail-prod` and domain `cluster.local`. For a different DNS suffix, set `replication.clusterDomain` before installing and adjust certificates.

### Provision credentials

Use an existing `spooltail-keys` Secret with the client-facing certificate and key, [broker access keys](recovery.md#isolate-a-tenant) and [checkpoint credentials](clients.md#private-bridge-checkpoints). Include the service DNS name used by gRPC clients in the certificate SAN, for example `spooltail.tasks.svc.cluster.local`.

Issue three distinct peer certificates from a **dedicated private CA**. Each must allow both server and client authentication and include the indicated DNS SAN. Each slot gets its own Secret. Keep the CA signing key outside Kubernetes.

| Peer Secret | DNS SAN |
| --- | --- |
| `spooltail-peer-0` | `spooltail-v0-0.spooltail-peers.tasks.svc.cluster.local` |
| `spooltail-peer-1` | `spooltail-v1-0.spooltail-peers.tasks.svc.cluster.local` |
| `spooltail-peer-2` | `spooltail-v2-0.spooltail-peers.tasks.svc.cluster.local` |

With the credentials in a protected directory outside the checkout, create missing Secrets once. Keep private material out of values files and manifests.

```sh
kubectl config current-context
kubectl create namespace tasks
kubectl -n tasks create secret generic spooltail-keys \
  --from-file=tls.crt --from-file=tls.key --from-file=access.json --from-file=checkpoints.json
for slot in 0 1 2; do
  kubectl -n tasks create secret generic "spooltail-peer-$slot" \
    --from-file=ca.crt --from-file=tls.crt="peer-$slot.crt" --from-file=tls.key="peer-$slot.key"
done
```

### Choose settings

From the repository root, put overrides in `site-values.yaml`. Replace the example StorageClass with yours. The production and replication overlays supply the defaults above. Leave `ha.enabled` off, `persistence.keep` on, and both `persistence.existingClaim` and `replicaClaim` empty.

```yaml
persistence:
  storageClassName: durable-csi
  size: 32Gi
replication:
  cluster: spooltail-prod
  clusterDomain: cluster.local
  topologyKey: kubernetes.io/hostname
```

For a disposable single-node lab with a local provisioner, use `replication.accessMode: ReadWriteOnce` and `replication.topologyKey: ""`. This tests pod recovery only. A host failure takes down all three voters.

## Install with Helm

The first phase runs three offline `cluster-init` Jobs against empty claims. The second starts the voters. Verify all Jobs succeeded before proceeding. If any failed, inspect its logs and the original PVCs. Never reinitialize a missing or failed member of an existing cluster.

```sh
chart=deploy/helm/spooltail
helm install spooltail "$chart" -n tasks \
  -f "$chart/values-production.yaml" -f "$chart/values-replication.yaml" -f site-values.yaml \
  --set replication.operation=initialize --wait --wait-for-jobs --timeout 15m
kubectl -n tasks get jobs,pvc
```

```sh
helm upgrade spooltail "$chart" -n tasks \
  -f "$chart/values-production.yaml" -f "$chart/values-replication.yaml" -f site-values.yaml \
  --set replication.operation=serve --wait --timeout 15m
```

Keep the same values for all serving upgrades. Never roll back to the initialization revision.

## Install with kubectl

The broker build artifact includes `spooltail-initialize.yaml` and `spooltail-serve.yaml` for the example names and default StorageClass. To customize them, run the renderer with Helm on a build machine. The output can be applied with kubectl alone.

```sh
NAMESPACE=tasks RELEASE=spooltail \
  deploy/kubernetes/render-replication.sh dist site-values.yaml
kubectl -n tasks apply -f dist/spooltail-initialize.yaml
kubectl -n tasks wait --for=condition=complete --timeout=15m \
  job/spooltail-v0-init job/spooltail-v1-init job/spooltail-v2-init
```

After all three Jobs succeed, remove just the Jobs and apply the serving resources. Keep the PVCs and immutable membership ConfigMaps. Never delete the initialization bundle as a unit.

```sh
kubectl -n tasks delete job spooltail-v0-init spooltail-v1-init spooltail-v2-init
kubectl -n tasks apply -f dist/spooltail-serve.yaml
```

## Check routing and recovery

Each one-replica StatefulSet owns one slot and mounts its retained PVC at `/data`. The broker uses the `broker` subdirectory. The [headless peer Service](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/) publishes DNS before readiness so voters can form a quorum. The peer port is 7480 with mutual TLS. The voter NetworkPolicy limits inbound traffic to other voters and the routers on clusters with policy enforcement.

The private `spooltail` Service routes HTTP on 7474 and TLS gRPC on 7443 through two HAProxy pods. Both check the writer's HTTP `/readyz` endpoint. TLS passes through to the broker. Use a trusted network or authenticated HTTPS gateway for HTTP. A failover breaks existing connections. Reconnect through the Service and [reuse stable event IDs](delivery.md).

```sh
kubectl -n tasks get pods,pvc,pdb
kubectl -n tasks exec spooltail-v0-0 -- \
  spooltail cluster-status /etc/spooltail/config/member.json
```

Expect three ready voters with matching stamps at rest, two ready routers and one allowed disruption in each budget. The voter startup and liveness probes check the peer listener. The `cluster-ready` probe checks recent synchronization using mutual TLS. A follower can be healthy without opening either client listener. Check [leader and sync status](cluster.md#check-cluster-health) through the Service with operator credentials.

## Upgrade or rotate credentials

1. Check that the new build supports the current voter protocol. Preserve the membership and back up all three volumes. Do not mix incompatible builds.
2. Apply the serving upgrade using the same method as installation. The [OnDelete strategy](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#update-strategies) keeps existing voters running until you replace them. Routers roll separately.
3. Identify a follower using the protected `GET /cluster` endpoint. Delete only its pod, for example `kubectl -n tasks delete pod spooltail-v2-0` if slot 2 is a follower. Never force-delete or scale a voting StatefulSet. Direct pod deletion bypasses disruption budgets.
4. Wait for the same slot to reattach its original claim, become ready and rejoin `in_sync`. Verify its version. Repeat for the other follower, then drain the writer and replace it last. Verify the new ballot, client recovery and all three slots.
5. Stop if any member fails to catch up. Preserve its volume and inspect events, mount state, peer DNS and certificate SANs. Follow the [recovery boundaries](cluster.md#commit-and-recovery-boundaries) if a disk is lost.

For peer key rotation, retain a common trust chain throughout the rollout. Update Secrets and replace pods one at a time as above. Restarted brokers load the new files. The router pods receive no broker or peer keys.
