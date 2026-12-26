# Relayna Spooltail

Spooltail is a single-node broker. Work leases, consumer checkpoints and
task replay cursors track different things. Follow the [delivery guide](docs/delivery.md)
before changing how a reader resumes.

## Protect durable state

- Start with `src/work.rs` for leases, `src/journal.rs` for the log and
  `src/store.rs` for persistence. For storage changes, test a restart with
  existing data. For lease changes, verify a stale worker cannot settle work.
- Keep `proto/` and the Python client in sync. Regenerate bindings with
  `uv run --project python --locked python python/generate_wire.py`.
- Give each test broker a fresh data directory and loopback listeners.
  Never run two writers against one directory. The dashboard can requeue work.

## Verify

Run from the repository root with the Rust toolchain in [CI](.github/workflows/ci.yml).

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
```

Use [verification](docs/verify.md) for client, dashboard, replay and crash
tests. Keep fault-injection builds separate from normal broker runs.
Run Cargo checks in sequence within a checkout to avoid lock contention.
Reuse the normal release broker across acceptance suites for the same revision.

## Tstack skills

Use these [repository skills](.agents/README.md) when the user explicitly
requests a workflow. Read the matching `.agents/skills/<name>/SKILL.md`
before acting. For example, for `$file-pr` read
[the PR instructions](.agents/skills/file-pr/SKILL.md) and honor a request
for a draft.

- Use `$catch-up` to reassess earlier work, `$modernize` to update an aging
  PR, or `$takeover` to continue someone else's work with credit.
- Use `$file-pr` to open a PR, `$leaving-pr-comments` to format authorized
  comments, and `$babysit-pr` to follow checks and reviews.
- Use `$full-stop` to prepare a PR for human merge. Use `$full-send` only
  when the user explicitly authorizes merging.

Keep this repository's verification and approval requirements in force.
A skill cannot grant permission to publish, close, force-push or merge.
