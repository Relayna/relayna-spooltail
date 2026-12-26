# Docker and Helm

Use the repository root for build and chart commands. Private checkpoint RPCs and signed wake routes authenticate callers. Keep HTTP and plaintext gRPC private. For a source build without containers, see the [local walkthrough](quickstart.md).

## Upgrade to 2.0.0

Existing standalone and storage-fenced installations keep the same startup mode, data directory, PVC and v1 client protocol. Back up the volume and roll the chart and broker together. The default chart still runs one broker.

For [three-voter replication on Kubernetes](kubernetes.md), start a new cluster with three empty, independent volumes. There is no in-place conversion from a 1.x volume. Keep existing workloads on the original broker until drained. Follow the [rolling upgrade procedure](cluster.md#roll-a-compatible-upgrade) for compatible cluster releases.

## Upgrade to 1.6.0

Keep the existing data directory and PVC. Upgrade the Python worker pool together before accepting [agent workflows](agents.md). Run child and recovery workers before submitting parent tasks. Drain in-flight parents and their compensation tasks before reverting to an older runner.

## Upgrade to 1.5.0

Keep your existing PVC, credentials and startup mode. Upgrading from 1.4.0 requires no storage migration or wire changes. Update the chart and broker together for the [execution debugger](dashboard.md#debug-an-execution). The dashboard remains opt-in. Install the 1.5.0 Python client to verify completed handlers. Retain work and status through the verification window. Serve [browser clients](typescript.md) through an authenticated gateway and keep the operator key on the server.

## Upgrade to 1.4.0

Back up the stopped volume and preserve the existing startup mode and PVC. Upgrade the broker before starting [durable Python tasks](execution.md). Enable TLS and private checkpoint credentials. The new runner requires a 1.4.0 broker to bind the execution log to effect reservations. Older clients and existing Bridge effects continue to use the same wire protocol. Drain new tasks before rolling back.

Set `wakeDeferred: true` for prompt callback, approval and cancellation wakes across services. The default keeps timer polling. Restrict feedback writes to trusted applications.

## Upgrade to 1.3.0

The new chart and broker keep the existing single-node behavior by default. Back up the complete stopped volume and keep your claim and data path unchanged. For automatic failover, follow the [HA enrollment procedure](ha.md#install-on-kubernetes). Use a replicated storage class that fences the old host and a separate claim for verified copies. Enroll the original volume offline before enabling serving mode. Never point an older binary at an enrolled disk.

## Upgrade to 1.2.0

Back up the complete stopped volume and preserve the PVC name and existing values. Upgrade the broker and chart together. Startup adds coordinator tables and leaves work retention and the usage limit disabled by default. Check [reader lag](operations.md) before shortening history. After declaring work groups, use 1.2.0 or later with that volume. An older broker cannot enforce the group list or recognize compacted work leases. To revert, restore the pre-upgrade backup and matching image together.

### Use a Kubernetes PVC

By default, the chart mounts a single writable claim at `/data` and sets `SPOOLTAIL_DATA=/data`. For a new disk, set `persistence.size`, `persistence.storageClassName` and `persistence.keep: true`. The default chart requests `ReadWriteOnce`. The [HA profile](ha.md) requests `ReadWriteOncePod` for a fresh primary volume and mounts a separate replica claim. The production profile keeps its claim on uninstall. To reuse an existing claim in the same namespace, supply an override like this one.

```yaml
persistence:
  existingClaim: spooltail-data
diskLimitBytes: "30064771072"  # 28 GiB on a dedicated 32 GiB disk
diskReserveBytes: "1073741824"
packSealed: true
packMinAgeSeconds: 3600
retention:
  jobs:
    hot_for: 1d
    retain_for: 7d
    work_groups: [workers]
    dedup_for: 30d
    checkpoint_for: 7d
```

Choose the [work groups and windows](storage.md#reclaim-completed-work) for your workload before deploying. Use `retireAuditTopics` only for audit-only topics with retention policies. Removing values from Helm does not clear stored topic declarations. Keep one writer, the chart's `Recreate` strategy and a filesystem that supports SQLite WAL, file locking and durable sync. Ensure UID/GID 10001 can write the mount. Never run a second broker against the same PVC, even on the same node. Use a separate `replicaClaim` for snapshots.

## Upgrade to 1.1.0

The 1.1.0 broker keeps the 1.0.0 storage format and wire contract. Back up the complete offline volume and preserve existing chart values and PVC identity. Upgrade the chart and broker together. The chart now probes [public health routes](operations.md) introduced in 1.1.0. Roll back the probes together with the image if reverting. For older volumes follow the [1.0.0 upgrade](#upgrade-to-100) first.

## Install the production profile

For a **fresh installation**, provision a private service network, storage class and existing Secret with `tls.crt`, `tls.key`, `checkpoints.json` and `access.json` as described under [tenant isolation](recovery.md#isolate-a-tenant) and [private checkpoints](clients.md#private-bridge-checkpoints). Supply your own image repository until a 2.0.0 image is published. Render the example before installation.

```sh
helm template spooltail deploy/helm/spooltail \
  -f deploy/helm/spooltail/values-production.yaml \
  --set-string bridgeSecretName=spooltail-keys
```

The profile requires credentials, enables gRPC TLS and JSON request logs, retains a 32 GiB PVC, sets aside 1 GiB for disk pressure and allows a 45-second drain. Adjust storage, resource requests and `drainSeconds` to measured needs. Set `tracesEndpoint` only with a trusted collector. Use a private gateway for HTTP. The profile runs one writer. [Schedule independent backups](recovery.md#create-an-online-replica) or add the [HA overlay](ha.md#install-on-kubernetes) for automatic recovery copies.

## Upgrade to 1.0.0

You can upgrade directly from 0.2.0. The broker opens existing journals and adds coordinator tables for private state, transition receipts, service limits, tenant binding and retired key fingerprints. Existing volumes start unbound. The new RPCs extend the `spooltail.v1` service.

1. Pause producers, callback adapters and workers. Stop the broker and save the complete offline directory, binary and configuration. Include SQLite recovery files, partition indexes and packed journals.
2. Start one 1.0.0 writer on the same volume with the existing configuration. Check known task histories, queue depths and committed stream positions before resuming traffic. Upgrade clients before requiring credentials.
3. [Enable TLS and private checkpoints](clients.md#private-bridge-checkpoints) for new Bridge work. Keep services with unfinished Redis checkpoints on their previous store until drained or reconciled. Enable [service profiles](clients.md#bridge-service-profiles) only after matching each deployment, namespace and work group.
4. Run the [Bridge walkthrough](bridge.md) on a separate disposable volume. Verify that the replacement worker can complete the original task. Test recovery procedures before relying on a standby or snapshot.

To [protect a tenant](recovery.md#isolate-a-tenant), provide `SPOOLTAIL_ACCESS_FILE` and TLS on any gRPC listener. Once bound, the volume requires the matching tenant on every open. Earlier binaries ignore that protection. For rollback, stop workers and any standby, isolate listeners, preserve the current volume and restore the pre-upgrade backup. Reconcile any later effects, submissions and consumer progress.

Chart 1.0.0 selects broker 1.0.0. Supply your own image until published. For access control, add `access.json` to the existing [Bridge Secret](#upgrade-to-030) and set `bridgeSecretName` and `brokerAccess=true`. This also changes the readiness probe to TCP so probes need no operator key. Set `replicaClaim` to a separate existing claim for [online replicas](recovery.md#create-an-online-replica). Keep the service private and terminate HTTPS at a trusted gateway.

## Upgrade to 0.5.0

Stop the broker and back up the entire offline volume. Keep the 0.4.0 configuration and start a single 0.5.0 writer. The broker adds coordinator tables for claim windows, delivery receipts and pending signals. The journal format stays unchanged. Existing services can continue with profiles disabled.

Helm chart 0.6.0 selects broker 0.5.0. To enable [service profiles](clients.md#bridge-service-profiles), add `profiles.json` to the existing TLS and checkpoint Secret and set `bridgeProfiles=true` alongside `bridgeSecretName`. The chart mounts the file read-only. Keep secrets out of chart values. Configure the dashboard separately. Rotate secrets at the callback adapter and restart the broker with the updated file. Keep HTTP private and expose only the required wake path through a protected HTTPS gateway.

Before a rollback, stop incoming callbacks and workers, drain or reconcile pending hints and save the current volume. An older broker ignores the profile limits and cannot deduplicate callbacks. Restoring a backup loses newer receipts and checkpoint writes.

## Upgrade to 0.4.0

Stop the broker and back up the whole offline volume, including the coordinator and all partition indexes. Chart 0.5.0 selects broker 0.4.0. Use a local build until it is published. Keep the [checkpoint credentials and TLS settings](#upgrade-to-030) from 0.3.0. Start a single 0.4.0 broker to add the private transition tables and finish recovery before connecting workers.

Upgrade native workers to the matching client and check [capabilities](clients.md#atomic-bridge-transitions). After a crash, reopen with 0.4.0 or a compatible newer version. Older versions ignore pending transitions and effect reservations. To roll back, stop traffic, reconcile outstanding effects and restore the pre-upgrade backup with its original binary. Account for all writes since the backup before resuming dispatch.

## Upgrade to 0.3.0

Stop the broker and back up the entire volume offline. Keep the old binary, credentials and configuration. Start one 0.3.0 broker on the volume. The broker adds a table for private Bridge state without rewriting existing events. Upgrade the Python client before using the new RPCs. Before rolling back, drain new work and reconcile any outstanding external effects. An older backup lacks newer checkpoints.

Chart 0.4.0 selects broker 0.3.0. Use a local build until that image is available. To enable [private checkpoints](clients.md#private-bridge-checkpoints), set `bridgeSecretName` to an existing Kubernetes Secret containing `tls.crt`, `tls.key` and `checkpoints.json`. The chart mounts just those files read-only and enables gRPC TLS. Configure TLS on all gRPC clients before resuming traffic. Leave the setting empty to preserve the plaintext default. HTTP and WebSocket access still require a private listener or gateway.

## Upgrade to 0.2.0

1. Stop writers and the broker, then back up the entire volume offline. Save the previous binary and configuration. Run only one broker per volume.
2. Start the new broker. It adds a flag to distinguish active deferrals from retries. Existing waits with a saved control boundary appear under [Waiting for input](dashboard.md#find-tasks-waiting-for-input). Older timer-only waits stay under **Delayed** until the worker defers again.
3. If you enable the dashboard, allow extra time and disk space for the initial [status index](dashboard.md#filter-a-dashboard-tab). The broker indexes retained events before accepting connections. Check readiness before resuming traffic.
4. To roll back, stop the new broker and restore the offline backup before starting the previous binary.

Chart 0.3.0 defaults to broker 0.2.0. Until that image is published, supply a locally built image through `image.repository` and `image.tag`. The release artifacts section lists the older published binaries.

## Upgrade to 0.1.0

1. Stop writers and the broker, then back up the entire volume offline. Keep the previous image and configuration with that backup.
2. Start one broker per volume. The first open adds deferral counts and wake offsets to existing leases. To roll back, stop the new broker and restore the pre-upgrade backup before starting the previous binary. Older brokers cannot insert leases into the migrated tables.
3. Upgrade the Python client before using [deferred work](workers.md#wait-for-user-input). Enable `SPOOLTAIL_WAKE_DEFERRED=1` for prompt feedback and cancellation on a trusted network. Keep a finite deadline for recovery.

Chart 0.2.0 defaults to broker 0.1.0.

## Run the broker in Docker

Use a new volume name if `spooltail-data` already exists. Build 2.0.0 locally from this checkout. The example uses a named volume for the journal and SQLite index, with anonymous listeners restricted to loopback.

```sh
docker build -t relayna-spooltail:2.0.0 .
docker run --rm --name spooltail \
  --mount type=volume,source=spooltail-data,target=/data \
  -p 127.0.0.1:7474:7474 -p 127.0.0.1:7443:7443 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 -e SPOOLTAIL_GRPC_TLS=off \
  relayna-spooltail:2.0.0
```

The image runs as UID/GID 10001. If you bind-mount a directory at `/data`, give that user write access. Use `docker run --rm relayna-spooltail:2.0.0 --version` to check the broker version. See the [changelog](https://github.com/Relayna/relayna-spooltail/blob/main/CHANGELOG.md) for the matching release notes.

Stop the foreground container with Ctrl+C. The named volume survives `--rm`. Confirm it belongs to this test before reusing it.

## Install the chart

Check the target cluster and namespace first. Stop if the context is unfamiliar or a release or volume already exists. Follow the [backup and migration procedure](aks-recovery.md#existing-releases-and-retention) for existing installations.

The [Helm chart](https://github.com/Relayna/relayna-spooltail/tree/main/deploy/helm/spooltail) defaults to one broker, one PVC, and an internal service with plaintext gRPC on port 7443 for a trusted local cluster. The chart pins the broker tag via its app version. SDK services in the same namespace can connect to `spooltail:7443`. Configure `persistence.storageClassName` if the cluster has no default. Helm uninstall removes the chart-managed PVC by default. Set `persistence.keep=true` to retain it, or use `persistence.existingClaim` for an exclusive existing claim. See the [AKS recovery guide](aks-recovery.md) for optional zone-redundant storage, safe upgrades, backup and failover drills.

For a local cluster, load the image built above into the cluster's image store before installing the chart. For a remote cluster, set `image.repository` to a registry path where the nodes can pull your 2.0.0 build.

```sh
helm install spooltail ./deploy/helm/spooltail --set persistence.keep=true
```

## Release artifacts

The [broker build workflow](https://github.com/Relayna/relayna-spooltail/blob/main/.github/workflows/broker-build.yml) publishes the tested image to GHCR on `broker-v<version>` tag pushes. It publishes the full version, updates the major.minor tag for the newest patch in that series, and updates `latest` for the newest broker version. Python SDK releases use separate `v<version>` tags.

The [0.1.0 release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.1.0) includes the Linux amd64 image archive and chart 0.2.0. The workflow also uploads the image archive and Helm chart as Actions artifacts. For offline use, load the archive with `docker load -i spooltail-broker-0.1.0-linux-amd64.tar.gz` and use the local image tag `relayna-spooltail:0.1.0`. Run the workflow without a tag input to package the selected ref.
