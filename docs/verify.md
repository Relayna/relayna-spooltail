# Verification

Run all commands from the repository root.

## Build the documentation

Use uv with Python 3.11 and the documentation dependencies in `requirements-docs.txt`. The build writes to the ignored `site/` directory. The optional preview binds only to loopback. Stop it with Ctrl+C.

```sh
uv run --no-project --python 3.11 --with-requirements requirements-docs.txt mkdocs build --strict
uv run --no-project --python 3.11 --with-requirements requirements-docs.txt mkdocs serve -a 127.0.0.1:22475
```

Check for a successful build without broken links. Open `http://127.0.0.1:22475/`, try searching for `stale_lease`, check both color schemes and follow the [local walkthrough](quickstart.md) against fresh data.

## Broker and clients

Install Rust with rustfmt and Clippy, a C toolchain, uv, Bun 1.4.5, Node.js 24+, Python 3.11+, OpenSSL and Helm. Allow uv to install the requested Python versions.

The [GitHub Actions workflow](https://github.com/Relayna/relayna-spooltail/blob/main/.github/workflows/ci.yml) runs broker and SDK checks on Ubuntu for every pull request and push to `main`. It uses Rust 1.95.0 and uv 0.13.9. The commands below include a local test equivalent of the Rust coverage run and the chart tests from the broker workflow.

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo build --release --locked
cargo fmt --manifest-path cli/Cargo.toml --check
cargo clippy --manifest-path cli/Cargo.toml --locked --all-targets -- -D warnings
SPOOLTAIL_TEST_BROKER="$PWD/target/release/spooltail" cargo test --manifest-path cli/Cargo.toml --locked -- --include-ignored
uv run --project python --locked python python/generate_wire.py
git status --short --untracked-files=all -- python/src/relayna_spooltail/_wire
uv build --project python
uv run --python 3.11 --script tests/acceptance.py --events 800000
SPOOLTAIL_INDEX_MODE=partitioned uv run --python 3.11 --script tests/acceptance.py --events 1000
uv run --python 3.11 --script tests/deferred_wake.py --tasks 32
uv run --python 3.13 --script tests/grpc_acceptance.py
(cd typescript && npm ci --ignore-scripts && npm test)
uv run --project python --locked --no-editable python tests/typescript_acceptance.py
(cd dashboard && bun install --frozen-lockfile --ignore-scripts && bun run build && bun run test)
node --test --experimental-test-coverage tests/dashboard.test.js tests/watch-task.test.mjs
python3 -m unittest discover -s tests -p 'test_*.py'
python3 tests/operator_acceptance.py
uv run --python 3.11 --script tests/helm_deployment.py
uv run --project python --locked --no-editable python tests/replay_sdk_acceptance.py
uv run --project python --locked --no-editable python tests/python_sdk_acceptance.py
```

Regenerating the Python gRPC bindings should leave `git status` empty for the `_wire` directory. The acceptance drivers create temporary data directories and start real broker processes on loopback. The gRPC and Python SDK drivers use OpenSSL to create a test identity. The SDK driver checks task completion, replay gaps, and SSE resume after restart. Use `--events 1000` for a quick HTTP acceptance run.

The TypeScript suite starts a protected release broker on a fresh loopback port. It checks cursor gaps, SSE reconnects, stale leases, feedback sealing and manual commits. The cross-language test installs the packed archive offline, approves a real Python task and verifies its replay. React tests cover cancellation on navigation and unmount. The dashboard tests verify that stepping through a capture requires no more network calls.

## Durable execution

Run `uv run --project python --locked --no-editable python tests/execution_acceptance.py` against the release build. It starts fresh TLS brokers with both index modes, kills and reopens the broker between attempts, races a refusal against approval, simulates lost reservation and provider responses and checks retry, cancellation and renewal behavior. It also checks completed replay against the live history, rejects divergent handlers and counts provider calls. It restarts during child joins and compensation and verifies stable budgets, ordered results and unique output chunks. The [report walkthrough](execution.md) exercises the same path interactively.

## Three-member replication

Run `cargo test --locked --all-features --test production cluster::` for TLS voter initialization, catch-up, leader loss, lease fencing, feedback seals, placement, stream checkpoints, a rolling restart and quorum loss during live delivery. Then build the release broker and run `uv run --project python --locked --no-editable python tests/cluster_execution.py`. That test kills the writer after dispatch and checks that the replacement reconciles the original provider key exactly once.

Run `uv run --project python --locked --no-editable python tests/cluster_large.py` on Unix with several GiB of disposable disk space. It stalls a peer, writes more than 256 MiB of state and checks the transfer size of a small write. The test kills a receiver mid-transfer and verifies its disk still has the earlier sequence. It then checks catch-up, kills the leader, verifies the first and last payloads and publishes through the new leader. A second handoff verifies that a paused leader exits when it resumes. These process tests use separate loopback ports and temporary volumes. They do not certify mixed-version storage compatibility or performance on a real network.

For a Kubernetes drill, follow the [two-phase installation](kubernetes.md) on an isolated test cluster. Confirm three synchronized voters and two ready routers. Publish through the Service and verify the event over TLS gRPC. Delete the current leader pod, reconnect through the Service and confirm the ballot advances, the same payload is readable, a second write succeeds and the old slot rejoins with its original PVC. Verify both disruption budgets recover. Repeat on your production storage class in a staging environment.

## Failover and restore

Run `cargo test --locked --all-features --test production ha::` for real process takeover, stale worker rejection, copy failure and rotation, and guarded restore. Run `uv run --python 3.11 --script tests/helm_deployment.py` to check the serving and offline Job manifests.

Before deploying the [HA profile](ha.md), rehearse a failed host on an isolated cluster with disposable claims and the production storage class. Confirm the old attachment is fenced before the replacement becomes ready. Verify an outstanding lease fails settlement, its payload can be reclaimed, the epoch increases and automatic copies resume. Record the time to client recovery. Fence the source and rehearse restoring to a new claim with rotated credentials. Compare the recovered offset and private state against the captured point.

## Bridge and coverage

Build the normal release broker. Test both index modes and run the SDK integration in an isolated environment. The second command uses the exact SDK 1.19.0 release commit.

```sh
uv run --project python --locked --no-editable python tests/bridge_acceptance.py
uv run --no-project --python 3.13 --with ./python --with "relayna[spooltail] @ git+https://github.com/Relayna/relayna-sdk.git@fe7d3b876ac7546eb392661de1efe6c91207b8c6" python tests/bridge_acceptance.py --sdk
```

The first test starts disposable TLS brokers, races conditional writes, checks access boundaries, kills the processes and verifies progress fencing and recovery. It also signs poll hints, checks deduplication, inspects the redacted dashboard and validates rate limits after a restart. It also checks both credential roles, starts a waiting standby, kills the primary and verifies a separate restore under rotated broker keys. The authenticated SDK test restarts an external job with a five-minute fallback timer, wakes it immediately by webhook, checks an ambiguous effect and reconnects a numbered SSE stream using loopback servers.

PR checks require more than 95% line coverage independently on changed broker, CLI and Python client code. Use the CI reports `rust.lcov`, `cli.lcov` and `python.xml` with `python3 tools/patch_coverage.py BASE --reports coverage`, where `BASE` is the PR base commit. Stage new source files before measuring. The check excludes Rust test modules in `tests.rs` and generated Python wire files. CI also reports whole-suite coverage separately.

## Deferred work at scale

Run the full acceptance workload with a normal release binary or an already built local Docker image containing that binary. The image must use the repository Dockerfile's entry point, writable data directory and port 7474. Use the checkout that produced the image. The driver enables [control-triggered wakes](workers.md#wake-on-feedback-or-cancellation) and the dashboard on its own disposable broker. It never connects to a supplied broker address. CI uses a 32-task smoke test.

```sh
uv run --python 3.11 --script tests/deferred_wake.py --tasks 2000
uv run --python 3.11 --script tests/deferred_wake.py --tasks 2000 --mode partitioned
uv run --python 3.11 --script tests/deferred_wake.py --tasks 2000 --image spooltail:local
```

The binary uses a temporary directory and a loopback listener. Docker uses a fresh container on a dedicated network, a random loopback host port, one CPU, 384 MiB of memory and a 128 PID limit. It does no pulls or builds. The driver kills and restarts the same writer on its own data and removes test resources on exit. Run one trial at a time. A hard process kill tests recovery of acknowledged writes, without simulating power loss.

The default run parks 2,000 distinct jobs with a one-hour fallback. Three one-second blocking claims must return empty without reading payloads. Unrelated task and service controls must leave every job delayed. Separate probes check controls before and concurrent with deferral, a feedback/cancellation race, stale acknowledgements, recovery of two unclaimed wakes and duplicate receipts after re-parking. All original jobs must still be delayed after restart.

The driver shuffles the original IDs with seed 42 and alternates WebSocket feedback and HTTP cancellation. For each task it waits for the dashboard to report one blocked claim, sends one control, verifies the resumed record, generation and deferral count, reads the control, completes the task and checks terminal history. A wrong lease, missed wake, unexpected retry, unprocessed task or other failed assertion exits nonzero. The queue must end empty before any fallback timer expires.

JSON output reports nearest-rank wake percentiles from client dispatch to receipt of the claim. Parking throughput includes publish, claim and defer. Drain throughput includes waiter registration, dashboard checks, control delivery, history reads and completion. Restart timing includes the kill, startup, reconnect and first queue check. These are serial end-to-end measurements with the dashboard enabled. Record image identity, mode and machine load when comparing trials. Use separate load tests to size concurrent clients or estimate saturation.

## Bridge and packed journal recovery

These suites use a dedicated broker build with fault hooks. Use a disposable development environment with permission to mount local disk images. Stop if you cannot isolate the test filesystem. Build the normal release binary first. Keep it available for the clean restart after each injected crash. The command below reuses Cargo’s release dependencies. Cargo tracks the feature change and writes the fault binary to a separate target directory.

```sh
CARGO_BUILD_BUILD_DIR="$PWD/target" cargo build --release --locked --target-dir target/fault --features pack-fault-injection
export SPOOLTAIL_PACK_TEST_BROKER="$PWD/target/fault/release/spooltail"
uv run --project python --locked --no-editable python tests/bridge_crash.py
uv run --project python --locked python tests/packed_journal_acceptance.py
uv run --project python --locked python tests/packed_journal_disk_full.py
uv run --project python --locked python tests/packed_journal_retirement.py
unset SPOOLTAIL_PACK_TEST_BROKER
```

CI runs these suites. The Bridge suite kills brokers before and after coordinator commits and journal sync, then reopens each directory in its original index mode. It verifies private state, public history, lease ownership, duplicate receipts and single-use reservations. The disk-full suite creates and fills its own filesystem image. Linux requires `mkfs.ext4`, loop mounting, and root or passwordless sudo for the mount. On macOS the suite uses an APFS disk image. It checks admission, failed pack writes, SQLite manifest commits, and foreground publishes. The ext4 cases also verify truncation of a partially written journal frame. The retirement suite checks interrupted deletion, receipt recovery after removing a partition index and delivery to two work groups without redelivery after a crash.

For the full-VM power-cut suite, build the same fault-injection binary for Linux ARM64. Run the driver on an Apple Silicon Mac with Lima and uv installed.

```sh
uv run --project python --locked python tests/packed_journal_power_cut.py --broker /path/to/linux-arm64/spooltail
```

The driver creates a disposable Ubuntu VM with no host directories mounted. It force-stops the VM at each of the five pack switch points in both index modes, checks the boot ID after restart, and verifies which journal copy the broker recovers. This exercises abrupt guest power loss on ext4.
