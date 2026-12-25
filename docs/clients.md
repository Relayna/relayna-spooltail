# Connect clients

Run commands from the repository root. The [local walkthrough](quickstart.md) starts one broker with HTTP on port 22473 and plaintext gRPC on 22474 and uses the Python client from the same checkout. The TLS examples below use separate ports.

## TypeScript client

Use the [TypeScript SDK and React hooks](typescript.md) to follow one task, submit work for a Python handler, or build a service that claims and settles leases over HTTP.

## Python client

For 2.0.0, run `uv pip install ./python` from this checkout in your application environment and follow the [Bridge walkthrough](bridge.md). For published versions, install the matching `relayna-spooltail` wheel from [GitHub Releases](https://github.com/Relayna/relayna-spooltail/releases). The [Python SDK quickstart](https://github.com/Relayna/relayna-spooltail/blob/main/python/README.md) shows how to install it into a Relayna environment and use the async gRPC client to publish and complete work. For saved-offset consumers, see [when to use the native decoder or a numeric projection](https://github.com/Relayna/relayna-spooltail/blob/main/python/README.md#choosing-a-replay-reader).

For a native handler with automatic lease renewal and replay, see [Durable Python tasks](execution.md).

## Authenticate a service

For a [protected broker](recovery.md#isolate-a-tenant), the 1.0.0 Python client accepts a `broker_token` keyword on `SpooltailClient`. Use the worker key for task services. The key goes on every gRPC call, including subscriptions. TLS is required. The checkpoint namespace token is separate.

Relayna SDK 1.19.0 creates its own service client. Supply the following settings before startup and set `spooltail_tls=True`. Use a file containing only the worker key with an optional trailing newline. Private CA users should also provide their PEM trust bundle.

```sh
export SPOOLTAIL_TARGET=spooltail.internal:7443
export SPOOLTAIL_WORKER_TOKEN_FILE=/secrets/worker.key
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=/secrets/root.pem
```

With the file configured, a client without an explicit token requires an exact target match. A wrong broker token returns `UNAUTHENTICATED`. A worker attempting to redrive a dead letter, create a partition or move a task receives `PERMISSION_DENIED`. Use the [operator CLI](cli.md) for administration. Recreate clients after key rotation.

## Relayna task services

Configure a work topic, a status topic, and one shared worker group per task service. The [Relayna SDK](https://github.com/Relayna/relayna-sdk) task service owns the task envelope and exposes client-facing submit, status, history, and events routes. [Gateway](https://github.com/Relayna/relayna-gateway) and [Studio](https://github.com/Relayna/relayna-studio) can use those routes while Spooltail durably stores the work and status events.

The SDK publishes a single work event for each task ID. Concurrent publishes of identical content return the same offset. If a retry uses a new server-generated timestamp, the broker reports a content conflict. A service using a single work event per task can use `Latest` on the work topic to compare the original request with the stored event. When a worker loses its lease, another worker in the same group can reclaim the work. The broker fences stale completion and writes the active claim's terminal result atomically.

## Private Bridge checkpoints

Since 0.3.0, Spooltail and its matching Python client can store [Relayna Bridge 1.19.0](https://github.com/Relayna/relayna-sdk/blob/sdk-v1.19.0/docs/bridge.md) state on the same volume as work and history. Use this option for a new service. Existing Redis records do not migrate automatically. Keep existing workers and their recovery store together until all outstanding tasks are resolved.

1. [Enable gRPC with TLS](#enable-grpc). Create a protected JSON file mapping each checkpoint namespace to a separate random token. For a single namespace, run the following command in a private, empty directory outside the checkout. The file is created exclusively.

    ```sh
    (umask 077 && python3 -c 'import json, secrets; json.dump({"reports": secrets.token_urlsafe(32)}, open("checkpoints.json", "x"))')
    ```

2. Set `SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE` to the absolute path before starting the broker. Without this setting private checkpoints are disabled. A plaintext listener with this setting fails startup. The broker loads the file once. Restart the broker and update clients to rotate tokens.
3. Give the worker or authorized service process only its own token. Keep the credential file, data directory and backups private. A token grants read and write access to **all keys in its namespace**. Other broker APIs, including task history and the dashboard, still require a trusted network. Never publish credentials or job handles as events.
4. Install the matching Spooltail wheel with the Relayna SDK's `spooltail` extra. For SDK 1.19.0 configure `SPOOLTAIL_TARGET` and `spooltail_tls=True` on the Bridge service. With a private CA set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` before starting Python. Use the same settings for replacement workers.

Inside an async worker, keep the client open for the entire Bridge lifespan. Supply the existing operation settings and callbacks in `job_options`.

```python
import os
from pathlib import Path
from relayna.bridge import JobBridge
from relayna_spooltail import SpooltailCheckpointStore, SpooltailClient


async def run_job_worker(job_options):
    async with SpooltailClient(os.environ["SPOOLTAIL_TARGET"]) as client:
        caps = await client.get_capabilities()
        if not (caps.private_checkpoints and caps.counted_deferral):
            raise RuntimeError("Broker lacks private checkpoints or counted deferral")
        store = SpooltailCheckpointStore(
            client, namespace="reports",
            token=Path(os.environ["REPORTS_TOKEN_FILE"]).read_text().strip(),
        )
        job = JobBridge(
            backend="spooltail", spooltail_tls=True, checkpoints=store, **job_options
        )
        async with job.service, job:
            await job.service.run_forever(job.handle)
```

`REPORTS_TOKEN_FILE` in this example contains only the raw token. Pass the same adapter to `EffectBridge` or `SSEBridge` as `checkpoints=`, or to the MCP task server as `owners=`. For effects, use the same checkpoint namespace in the API and worker so cancellation competes with dispatch. A missing or stale backup can erase evidence of dispatch. Reconcile uncertain writes before resuming.

### Storage and delivery guarantees

- `ReadCheckpoint` and `CompareAndSetCheckpoint` take a namespace and a key. Provide the namespace token as gRPC `authorization` metadata using the Bearer scheme. Namespaces follow the normal 256-byte identifier limit. Keys are 1–1,024 UTF-8 bytes without control characters. Values are opaque strings up to 900 KiB each. Tokens must be 32–256 printable ASCII bytes without spaces.
- `read(key)` returns `None` for absence. `compare_and_set(key, expected, value)` creates only when absent if `expected` is `None`, otherwise replaces only a byte-for-byte match. The empty string is a value. A mismatch returns false. On a lost response, reread the record before deciding what to do.
- Each successful update commits on the synchronous SQLite coordinator. Records have no automatic expiry and consume disk independently of topic retention. Raw values never enter the event journal, public history, stream group offsets or dashboard. Explicitly configured profiles can show selected operational fields. Back up the [whole offline volume](delivery.md#recover-with-the-same-volume).
- `GetCapabilities` reports the broker version, counted deferrals, configured control wakes, private checkpoint support and lease-checked progress. Older brokers return gRPC `UNIMPLEMENTED`. `Ping` is unchanged.
- Native workers can call `await client.publish_progress(lease, status_topic, event)`. The broker checks the active generation, work offset, group, deadline and task ID, including on duplicate requests. A nonterminal status on a separate topic leaves the lease active. Stop on `StaleLeaseError`. Use `complete` for a terminal result.
- SDK 1.19.0 accepts the checkpoint adapter directly. Its portable backend still uses ordinary `Append` for progress and performs a counted deferral to check job compatibility. In that adapter a checkpoint write, status append and lease settlement remain separate operations. Use the SDK's recovery and upstream idempotency rules.

### Atomic Bridge transitions

Spooltail 0.4.0 introduced four native methods on `SpooltailCheckpointStore`. These require the same TLS connection and namespace credential as ordinary checkpoint writes. The portable Relayna SDK 1.19.0 adapter continues to call `read` and `compare_and_set`. To use the stronger guarantees, call these methods explicitly from a worker that holds a Spooltail lease.

Check `(await client.get_capabilities()).atomic_checkpoints` before accepting work that depends on these guarantees. Use a unique checkpoint key per operation. Each call compares the **entire** prior string, including whitespace, and checks the lease, generation, task ID and deadline. A new key takes `expected=None`.

| Python method | What commits with the conditional write | Retry after a lost reply |
| --- | --- | --- |
| `checkpoint_and_defer` | One counted deferral for 1–3,600,000 ms, including configured control wakes | Repeat the original request with the original lease and delay. |
| `checkpoint_and_publish` | One nonterminal status. The worker keeps the lease. | Repeat with the original event ID and payload. |
| `checkpoint_and_complete` | A terminal status and settlement of that lease. Pass `finalization_id` for sealed success. | Repeat with the original event, lease and seal. |
| `reserve_effect` | A single permission to attempt the provider call | Stop and reconcile. A duplicate always fails. |

For example, a poller can save a provider handle and release work in one request. A replacement worker reads the saved handle and resumes polling.

```python
import json


async def park_job(store, lease, key, previous, handle):
    value = json.dumps({"job_id": handle, "state": "polling"})
    await store.checkpoint_and_defer(lease, key, previous, value, delay_ms=5_000)


async def finish_job(store, lease, key, previous, result):
    task = lease.record.event["task_id"]
    return await store.checkpoint_and_complete(
        lease, key, previous, json.dumps({"state": "completed", "result": result}),
        status_topic="reports.status",
        event={"task_id": task, "event_id": "report-ready", "status": "completed"},
    )
```

The first three operations return the saved receipt on an exact retry, even if the lease has since changed. This never reapplies the private write or renews ownership. A different request using that receipt raises `ConflictError`. Stop work on `StaleLeaseError`. On a conditional conflict, reload the current checkpoint and reassess the operation. While a status is being appended, a competing write to its key can fail with gRPC `FAILED_PRECONDITION`.

The broker stages private data in the coordinator before appending a public event. Only the event goes to the journal. At startup, the broker applies a staged update when the matching event survived and discards the update otherwise. The coordinator stores receipts independently of history retention. Keep the entire volume together and allow disk space for checkpoints, reservations and receipts.

### Reserve an external effect

Check `effect_reservations` before starting. Use the Relayna service topics `<service>.tasks`, `.status`, `.feedback` and `.cancel` and the key `relayna:bridge:<deployment>:<service>:<task_id>`. Use a trusted worker to validate the task, authorize the operation and decide whether approval is required. Keep every participant on the same namespace, service and cancellation protocol.

1. Save the Relayna v1 pending effect. For interactive work, record the decision and cursor and call `client.seal_feedback` through the last processed feedback ID. Keep the full feedback history available. The broker checks the seal, the affirmative decision for this question at revision zero and any intervening refusal. Missing approval, gaps and refusals block reservation.
2. Prepare the reserved record by changing only `state` to `reserved`, increasing `revision` by one and setting `seal` for interactive work. Pass the exact saved string and the new serialized record to `await store.reserve_effect(lease, key, pending, reserved)`.
3. Dispatch only after confirmed success. A prior cancellation prevents reservation. Once reserved, new cancellation requests and additional reservations for that service and task fail, including after lease reassignment or restart.
4. Use the original provider request key to reconcile a lost response or crash. The broker cannot determine whether an external system acted. Record an unknown outcome when the provider cannot confirm it. Save a known outcome and settle work with `checkpoint_and_complete`.

A reservation records the dispatch decision permanently, even if the private value changes later. Never reuse a task ID for a new effect. Ordinary checkpoint writes and general topic access remain trusted interfaces. They do not enforce business policy or make an external provider call transactional.

### Bridge service profiles

Since 0.5.0, Spooltail can limit a Bridge worker group, show a redacted view of its operations, and wake a deferred Relayna SDK 1.19.0 job when a provider sends a callback. All three features are opt-in. First configure [private checkpoints](#private-bridge-checkpoints). Use a new, separate secret for each service's callback adapter. Never reuse a namespace token.

Create a protected profile file outside the checkout. This example uses the existing `reports` checkpoint namespace, service `reports`, deployment `test` and the SDK's default work group. Keep the file private. Each top-level name is a service.

```sh
(umask 077 && python3 - <<'PY'
import json, secrets
profile = {
    "namespace": "reports", "deployment": "test", "group": "reports.workers",
    "max_in_flight": 8, "max_claims_per_minute": 120,
    "webhook_secret": secrets.token_urlsafe(32), "max_wakes_per_minute": 60,
}
with open("profiles.json", "x") as f:
    json.dump({"reports": profile}, f)
PY
)
export SPOOLTAIL_BRIDGE_PROFILES_FILE="$PWD/profiles.json"
```

Restart the broker. The service and deployment names must each be 1–64 ASCII characters, start with a letter or digit and otherwise use letters, digits, underscores, periods or hyphens. Configure up to 64 services. A profile applies to exactly `<service>.tasks` and the named group across all partitions, including HTTP workers. It reads keys with prefix `relayna:bridge:<deployment>:<service>:` in the specified namespace. Use distinct service names when deployments share a broker.

| Setting | What it controls |
| --- | --- |
| `max_in_flight` | Maximum simultaneous active leases. Acknowledgement, completion, deferral or expiry frees a slot. |
| `max_claims_per_minute` | Successful claims over a rolling 60 seconds, including initial claims, retries, compatibility deferrals on redelivery and polls. This bounds claim attempts that reach workers. A worker may make more than one upstream call per claim. |
| `webhook_secret` and `max_wakes_per_minute` | Supply both to enable signed callbacks. Use a random 32–256 character printable ASCII secret without spaces. The limit counts unique accepted deliveries in the last 60 seconds. |

Limits must be positive integers. Omit a claim limit to disable it. At capacity, an immediate claim returns no work and a waiting claim rechecks on release or expiry. The broker keeps the rolling counts across restarts. Existing owner-service quotas still apply. Keep the same service and group on all workers. Other work groups consume independent copies and have independent limits.

`await client.get_capabilities()` reports `bridge_profiles` and `webhook_wakes` for the broker as a whole. Keep the profile file and the gRPC credential file in sync. A profile referencing an unknown namespace prevents startup. Enable the [operator dashboard](dashboard.md#monitor-bridge-services) separately.

### Signed job wake-ups

Keep the broker HTTP listener private. At your HTTPS gateway or trusted adapter, verify the provider's callback and resolve its job handle to the original task. Grant the adapter only the corresponding webhook secret and access to that service's wake route. Accept only a known service and job mapping. The callback carries a hint to poll, never a provider result.

```python
from relayna_spooltail import bridge_wake_request


async def wake_report(http, task_id, provider_delivery_id, secret):
    body, headers = bridge_wake_request(
        "reports", task_id, provider_delivery_id, secret=secret,
    )
    reply = await http.post("/bridge/v1/wake/reports", content=body, headers=headers)
    reply.raise_for_status()
    return reply.json()
```

Here `http` is an async HTTP client with the trusted gateway as its base URL. Keep the same delivery ID on retries and generate fresh headers each time. Use the exact returned bytes as the body.

- For other languages, send a JSON object containing only string fields `task_id` and `delivery_id`. Each follows the broker's 1–256 byte identifier rules. The body limit is 2 KiB. Set `X-Spooltail-Timestamp` to Unix seconds within five minutes of the broker clock. Set `X-Spooltail-Signature` to `v1=` followed by the hex HMAC-SHA256 of the UTF-8 prefix `v1\n<service>\n<timestamp>\n` followed by the exact body bytes. Each `\n` represents a single newline.
- HTTP 200 returns `accepted` and `duplicate`. A repeated ID for the same service and task never causes a second wake, including after restart. A different task under the same ID or ambiguous work returns 409. Invalid signatures return 401, missing or ineligible jobs return 404, and exceeding the wake budget returns 429. Preserve delivery IDs through retries. Receipts persist independently of topic retention.
- The broker accepts an unexpired v1 job in submission intent or polling with one matching pending or voluntarily deferred delivery. A hint during active work waits for deferral or lease reclamation. Multiple pending hints coalesce. Normal retries, terminal settlement and dead-lettering clear pending hints. The broker keeps the lease generation and retry count intact.
- At the next claim, the broker moves a future `next_poll_ms` to the claim time and advances the polling record's revision. The original request key, job handle, poll count and deadline remain intact. The SDK polls the provider to determine the outcome. Keep a fallback timer for missed or rejected callbacks.

## Try replay with curl or WebSocket

On a fresh local broker, publish two records and resume after the first. The terminal status closes this subscription.

```sh
curl -fsS -H 'Content-Type: application/json' http://127.0.0.1:22473/topics/status/records \
  -d '{"task_id":"T7","event_id":"E41","status":"running"}'
curl -fsS -H 'Content-Type: application/json' http://127.0.0.1:22473/topics/status/records \
  -d '{"task_id":"T7","event_id":"E42","status":"completed"}'
curl -fsSN --max-time 10 -H 'Last-Event-ID: E41' http://127.0.0.1:22473/topics/status/tasks/T7/events
```

For the same replay over WebSocket, connect to `ws://127.0.0.1:22473/ws` and send this JSON text frame.

```json
{"op":"subscribe","topic":"status","task_id":"T7","after":"E41"}
```

Both transports send `ready` and then the original `E42` payload. A WebSocket wraps it as `{"type":"status","topic":"status","task_id":"T7","data":{...}}`. A terminal event ends that task’s subscription. Other subscriptions on the socket continue. Resuming from the latest retained event written by atomic task completion returns `ready` and ends the subscription without repeating the result. Clients can read latest status to recover the terminal result. A browser SSE client should close its EventSource after a terminal event or an explicit gap. If a saved cursor may already point to the terminal event, read `/latest` before reopening the stream. After a gap, fetch `/history` without a cursor to include the earliest retained event. Resume from the last event you processed.

The [browser example](https://github.com/Relayna/relayna-spooltail/blob/main/examples/watch-task.md) runs this replay with EventSource and handles disconnects, terminal cursors and gaps.

## Enable gRPC

Run both terminals from the repository root. Supply the paths to your own test certificates. The example needs `grpcurl`, a test certificate valid for localhost, its key and a matching CA file. In each shell set `cert_dir` to a directory outside the checkout containing `server.pem`, `server-key.pem` and `ca.pem`. Keep keys outside version control. Stop the previous test broker with Ctrl+C before reusing its ports.

Set `SPOOLTAIL_GRPC_LISTEN` to enable the TCP listener. TLS is on by default and can be selected explicitly with `SPOOLTAIL_GRPC_TLS=on`. Set `SPOOLTAIL_GRPC_TLS_CERT` to a PEM certificate chain whose leaf covers the broker hostname and `SPOOLTAIL_GRPC_TLS_KEY` to its PEM private key. The browser HTTP listener uses `SPOOLTAIL_LISTEN` independently.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" \
  SPOOLTAIL_LISTEN=127.0.0.1:7474 \
  SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 \
  SPOOLTAIL_GRPC_TLS_CERT="${cert_dir:?}/server.pem" \
  SPOOLTAIL_GRPC_TLS_KEY="${cert_dir:?}/server-key.pem" \
  ./target/release/spooltail
```

In the second terminal, check the TLS connection.

```sh
grpcurl -cacert "${cert_dir:?}/ca.pem" -import-path proto/spooltail/v1 -proto spooltail.proto \
  -d '{}' localhost:7443 spooltail.v1.Spooltail/Ping
```

For plaintext gRPC, set `SPOOLTAIL_GRPC_TLS=off` and leave both certificate settings unset. Use a plaintext client channel, such as `grpc.aio.insecure_channel` or `grpcurl -plaintext`.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 SPOOLTAIL_GRPC_TLS=off \
  ./target/release/spooltail
```

Generate client stubs from the [Spooltail v1 Protobuf schema](https://github.com/Relayna/relayna-spooltail/blob/main/proto/spooltail/v1/spooltail.proto). Service clients use `Append`, `Latest`, `History`, `Subscribe`, `Claim`, `Settle`, `SealFeedback`, `Complete`, and `RequestCancellation`. Stream groups can use `Next` and `Commit` for one record at a time, or `NextBatch` and `CommitBatch` for a page. `Ping` checks the connection and `Stats` reports broker counters. Event fields retain their JSON encoding inside the Protobuf messages. `Claim` and `Next` return an absent record when there is nothing to deliver.

`NextBatch` returns the group's saved checkpoint and up to 32 records by default. Request 1 to 64 records. Each encoded response is capped at 2 MiB, so a page can contain fewer records than requested. After processing a consecutive prefix, pass the returned checkpoint as `after`, the last processed record's offset as `through`, and the number of processed records as `count` to `CommitBatch`. The broker advances the checkpoint durably in its embedded SQLite database. A retry succeeds while the checkpoint is still at `through`. Fetch again after a checkpoint conflict. An empty page needs no commit.

Batch operations share the same replay checkpoints and partition scope as single-record operations. The application assigns one logical reader per checkpoint and applies downstream effects durably before committing. A crash between applying effects and checkpointing can redeliver records. Use stable event IDs for idempotent effects.

`ReadAfterBatch` reads a bounded page in topic offset order for consumers that persist their own cursors. Omit `after` to start at the first retained record. An explicit offset behind the retention floor returns a failed precondition. The RPC uses the same page bounds as `NextBatch`, with replay progress owned by the caller. The [Python SDK audit timeline](https://github.com/Relayna/relayna-spooltail/blob/main/python/README.md#audit-a-task) uses this operation to save consumer outcomes and replay progress together in local SQLite.

`AuditHistory` reads a task's original inputs across the journal and the Zstd archive. Omit `through` on the first page to capture the latest retained offset. Pass that offset and the last event ID as `through` and `after` for each subsequent page. Responses contain up to 64 records and at most 2 MiB. An expired event ID returns the same gap metadata as `History`. The Python SDK uses this RPC to join inputs with local outcomes.

History and subscriptions take the same exclusive event ID cursor as HTTP/SSE. A unary history gap returns `FAILED_PRECONDITION` with `spooltail-earliest-event-id-bin` trailing metadata when a retained event exists. The metadata value is the UTF-8 event ID. A streaming gap carries `earliest_event_id` in its JSON body. The TLS listener authenticates the broker to its clients.
