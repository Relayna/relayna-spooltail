# Operate Spooltail from a terminal

`spooltailctl` is a standalone Rust client for humans, scripts and agents. It connects to a running broker over HTTP. Explicit queue registration requires version 0.2.0 or later. On older brokers, pass the topic and group to the monitor with `--queue`.

## Get started

Build from the repository root with Rust 1.95. This PATH change lasts only for the current shell.

```sh
cargo build --manifest-path cli/Cargo.toml --locked --release
export PATH="$PWD/cli/target/release:$PATH"
spooltailctl --help
spooltailctl --json schema
```

For a user-level installation, run `cargo install --locked --path cli` instead and put Cargo's bin directory on PATH. The CLI runs without Python, Node or a browser. The broker keeps its existing startup command.

Set `SPOOLTAIL_BROKER` to the HTTP listener or pass `--broker` to override it. The default is `http://127.0.0.1:7474`. Use a private listener or a trusted HTTPS gateway. For a [protected broker](recovery.md#isolate-a-tenant), set `SPOOLTAIL_OPERATOR_TOKEN_FILE` to a file containing the operator key. The CLI sends a bearer header over HTTPS or loopback. `doctor` reports the configured credential mode. The CLI rejects credentials in URLs, ignores redirects and does not retry writes. Never put secrets in command arguments. Dry runs print the body.

```sh
spooltailctl doctor
spooltailctl queue list
spooltailctl monitor --once
spooltailctl monitor --interval 2 --queue jobs workers --queue mail senders
```

Stop continuous monitoring with Ctrl+C. The monitor reads disk and queue statistics only. Depth counts ready, leased and delayed deliveries. Dead letters are separate. See [terminal metrics](dashboard.md#monitor-queues-in-a-terminal) for details.

## Register a queue and submit a message

Use an isolated broker and synthetic values for these examples. `jobs` is the topic and `workers` is a work group. Each group on a topic can process its own copy of the same work. Consumers in a single group share work.

```sh
spooltailctl queue create jobs workers --dry-run
spooltailctl queue create jobs workers
spooltailctl publish jobs --task-id T7 --event-id queued --message 'Resize image'
spooltailctl queue show jobs workers
spooltailctl task show jobs T7
```

Registration is durable and idempotent. It makes the pair discoverable even when empty. It leaves retained work available, including records published before registration. It never appends a marker, claims a lease or advances a checkpoint. Existing clients can still publish or claim without registering. `queue unregister jobs workers` removes only the discovery entry. A group with leases or waiting workers may still appear in the dashboard. Audit-only topics cannot have queues.

Choose **one** input form per publication. The simple text form above sets the `message` field. For structured events supply the whole JSON object inline, from a file, or from standard input.

```sh
spooltailctl submit jobs '{"task_id":"T8","event_id":"queued","priority":2}'
spooltailctl publish jobs --file event.json --dry-run
printf '%s\n' '{"task_id":"T9","event_id":"queued"}' | spooltailctl --json publish jobs -f -
```

Use stable IDs. Repeating the identical publication returns the original offset. Different content for the same identity conflicts. The broker decides placement. Use `--owner-service` for service routing.

## Work with a lease

A claim changes broker state. To inspect without taking work, use `queue show`. For a worker, read the offset from `record.offset` and the generation from `generation`. An empty claim returns JSON `null`.

```sh
spooltailctl --json work claim jobs workers --lease-ms 60000 --wait-ms 1000
```

For an example claim with offset 17 and generation 3, the following previews show the alternatives. Substitute the real values from your claim and remove `--dry-run` only for the intended operation. Renew before expiry if more time is needed. Acknowledge after durable handling, or use complete to append a terminal event and acknowledge atomically.

```sh
spooltailctl --dry-run work renew jobs workers --offset 17 --generation 3 --lease-ms 60000
spooltailctl --dry-run work ack jobs workers --offset 17 --generation 3
spooltailctl --dry-run work retry jobs workers --offset 17 --generation 3 --delay-ms 5000
spooltailctl --dry-run work dead-letter jobs workers --offset 17 --generation 3 --reason 'Invalid SKU'
spooltailctl --dry-run work complete jobs workers --offset 17 --generation 3 --status-topic status \
  '{"task_id":"T7","event_id":"done","status":"completed"}'
```

Stop the attempt on `stale_lease`. Do not guess a new generation. A lost claim response can leave a lease active. Check the queue before claiming again. See [delivery and recovery](delivery.md) for retry and checkpoint rules.

## Investigate a task or failure

```sh
spooltailctl task history status T7 --after started
spooltailctl task inspect T7
spooltailctl task partition T7
spooltailctl partitions
spooltailctl lag status audit
spooltailctl dead list jobs workers --limit 10
spooltailctl dead show jobs workers --offset 17
spooltailctl dead redrive jobs workers --offset 17 --generation 3 --dry-run
spooltailctl request /stats
```

Task history returns up to 64 records in order. Resume after the last processed **event ID**. Task inspect requires the dashboard and returns one reverse-ordered page across topics. Pass its next value to `--before`. Dead-letter pages accept the last **offset** as `--after` and a limit of 1–64. Review the failure and use the generation from dead-letter detail for redrive. Stream lag is independent of queue depth.

For a [high-availability broker](ha.md#monitor-recovery-copies), run `spooltailctl --json request /ha` with the operator token file configured to inspect the writer epoch and latest verified copy.

## Automation contract

- `--json` prints a single JSON result on stdout. Continuous monitoring prints one JSON object per line. Use `--once` for bounded runs. Help and version are text. `--json schema` describes the command tree, including which commands write. Check the command's help for conditional arguments.
- Most successes pass through the broker's JSON, including publication receipts like `{"offset":17}`, claim objects, and task history arrays. Partition zero can be omitted. Doctor reports versions, URL, authentication and discovery scope. A monitor snapshot contains `stats`, `scope` and `items`.
- Queue pages contain at most 24 items. Pass the opaque `next` string to `queue list --after` until it is null. Scope `registered` covers explicit registrations. Scope `known` includes dashboard-discovered groups. Monitoring automatically reads every page or reports the `selected` pairs. Data can change between requests.
- Write previews return `dry_run`, `method`, `url` and `body` without network traffic. Server-side checks such as lease ownership still apply when you send the write.
- Exit 0 means success, 2 means a local input error, and 1 means an API or runtime failure. JSON failures include `code` and `error`, plus `http_status` for HTTP failures. For example, `{"code":"not_found","error":"not found","http_status":404}`. See [broker errors](api.md). Treat full events, reasons and raw responses as sensitive and untrusted.
