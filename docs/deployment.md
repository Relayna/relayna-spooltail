# Docker and Helm

Use the repository root for build and chart commands. The broker has no built-in authentication. Keep HTTP and plaintext gRPC private. For a source build without containers, see the [local walkthrough](quickstart.md).

## Upgrade to 0.2.0

1. Stop writers and the broker, then back up the entire volume offline. Save the previous binary and configuration. Run only one broker per volume.
2. Start the new broker. It adds a flag to distinguish active deferrals from retries. Existing waits with a saved control boundary appear under [Waiting for input](dashboard.md#find-tasks-waiting-for-input). Older timer-only waits stay under **Delayed** until the worker defers again.
3. If you enable the dashboard, allow extra time and disk space for the initial [status index](dashboard.md#filter-a-dashboard-tab). The broker indexes retained events before accepting connections. Check readiness before resuming traffic.
4. To roll back, stop the new broker and restore the offline backup before starting the previous binary.

Chart 0.3.0 defaults to broker 0.2.0. Until that image is published, supply a locally built image through `image.repository` and `image.tag`. The download examples below use the published 0.1.0 artifacts.

## Upgrade to 0.1.0

1. Stop writers and the broker, then back up the entire volume offline. Keep the previous image and configuration with that backup.
2. Start one broker per volume. The first open adds deferral counts and wake offsets to existing leases. To roll back, stop the new broker and restore the pre-upgrade backup before starting the previous binary. Older brokers cannot insert leases into the migrated tables.
3. Upgrade the Python client before using [deferred work](workers.md#wait-for-user-input). Enable `SPOOLTAIL_WAKE_DEFERRED=1` for prompt feedback and cancellation on a trusted network. Keep a finite deadline for recovery.

Chart 0.2.0 defaults to broker 0.1.0.

## Run the broker in Docker

Use a new volume name if `spooltail-data` already exists. With Docker and registry access, pull the Linux amd64 broker from GitHub Container Registry and use a named volume for its journal and SQLite index. For an unreleased checkout, build locally with `docker build -t spooltail:local .` and use that image in the run command.

```sh
docker pull ghcr.io/relayna/relayna-spooltail:0.1.0
docker run --rm --name spooltail \
  --mount type=volume,source=spooltail-data,target=/data \
  -p 127.0.0.1:7474:7474 -p 127.0.0.1:7443:7443 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 -e SPOOLTAIL_GRPC_TLS=off \
  ghcr.io/relayna/relayna-spooltail:0.1.0
```

The image runs as UID/GID 10001. If you bind-mount a directory at `/data`, give that user write access. Use `docker run --rm ghcr.io/relayna/relayna-spooltail:0.1.0 --version` to check the broker version. See the [changelog](https://github.com/Relayna/relayna-spooltail/blob/main/CHANGELOG.md) for the matching release notes.

Stop the foreground container with Ctrl+C. The named volume survives `--rm`. Confirm it belongs to this test before reusing it.

## Install the chart

Check the target cluster and namespace first. Stop if the context is unfamiliar or a release or volume already exists. Follow the [backup and migration procedure](aks-recovery.md#existing-releases-and-retention) for existing installations.

The [Helm chart](https://github.com/Relayna/relayna-spooltail/tree/main/deploy/helm/spooltail) uses one broker, one PVC, and an internal service with plaintext gRPC on port 7443 for a trusted local cluster. The chart pins the broker tag via its app version. SDK services in the same namespace can connect to `spooltail:7443`. Configure `persistence.storageClassName` if the cluster has no default. Helm uninstall removes the chart-managed PVC by default. Set `persistence.keep=true` to retain it, or use `persistence.existingClaim` for an exclusive existing claim. See the [AKS recovery guide](aks-recovery.md) for optional zone-redundant storage, safe upgrades, backup and failover drills.

```sh
gh release download v0.1.0 --repo Relayna/relayna-spooltail --pattern spooltail-0.2.0.tgz
helm install spooltail ./spooltail-0.2.0.tgz \
  --set image.repository=ghcr.io/relayna/relayna-spooltail
```

## Release artifacts

The [broker build workflow](https://github.com/Relayna/relayna-spooltail/blob/main/.github/workflows/broker-build.yml) publishes the tested image to GHCR on `broker-v<version>` tag pushes. It publishes the full version, updates the major.minor tag for the newest patch in that series, and updates `latest` for the newest broker version. Python SDK releases use separate `v<version>` tags.

The [0.1.0 release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.1.0) includes the Linux amd64 image archive and chart 0.2.0. The workflow also uploads the image archive and Helm chart as Actions artifacts. For offline use, load the archive with `docker load -i spooltail-broker-0.1.0-linux-amd64.tar.gz` and use the local image tag `relayna-spooltail:0.1.0`. Run the workflow without a tag input to package the selected ref.
