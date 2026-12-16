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
uv run --python 3.13 --script tests/grpc_acceptance.py
(cd dashboard && bun install --frozen-lockfile --ignore-scripts && bun run build && bun run test)
node --test --experimental-test-coverage tests/dashboard.test.js tests/watch-task.test.mjs
python3 -m unittest discover -s tests -p 'test_*.py'
python3 tests/operator_acceptance.py
uv run --python 3.11 --script tests/helm_deployment.py
uv run --project python --locked --no-editable python tests/replay_sdk_acceptance.py
uv run --project python --locked --no-editable python tests/python_sdk_acceptance.py
```

Regenerating the Python gRPC bindings should leave `git status` empty for the `_wire` directory. The acceptance drivers create temporary data directories and start real broker processes on loopback. The gRPC and Python SDK drivers use OpenSSL to create a test identity. The SDK driver checks task completion, replay gaps, and SSE resume after restart. Use `--events 1000` for a quick HTTP acceptance run.

## Packed journal recovery

These suites use a dedicated broker build with fault hooks. Use a disposable development environment with permission to mount local disk images. Stop if you cannot isolate the test filesystem. Rebuild the normal broker before any other use.

```sh
cargo build --release --locked --features pack-fault-injection
uv run --project python --locked python tests/packed_journal_acceptance.py
uv run --project python --locked python tests/packed_journal_disk_full.py
uv run --project python --locked python tests/packed_journal_retirement.py
cargo build --release --locked
```

CI runs these suites. The disk-full suite creates and fills its own filesystem image. Linux requires `mkfs.ext4`, loop mounting, and root or passwordless sudo for the mount. On macOS the suite uses an APFS disk image. It checks admission, failed pack writes, SQLite manifest commits, and foreground publishes. The ext4 cases also verify truncation of a partially written journal frame. The retirement suite checks interrupted deletion and receipt recovery after removing a partition index.

For the full-VM power-cut suite, build the same fault-injection binary for Linux ARM64. Run the driver on an Apple Silicon Mac with Lima and uv installed.

```sh
uv run --project python --locked python tests/packed_journal_power_cut.py --broker /path/to/linux-arm64/spooltail
```

The driver creates a disposable Ubuntu VM with no host directories mounted. It force-stops the VM at each of the five pack switch points in both index modes, checks the boot ID after restart, and verifies which journal copy the broker recovers. This exercises abrupt guest power loss on ext4.
