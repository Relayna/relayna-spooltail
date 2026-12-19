# Connect clients

Run commands from the repository root. The [local walkthrough](quickstart.md) starts one broker with HTTP on port 22473 and plaintext gRPC on 22474 and uses the Python client from the same checkout. The TLS examples below use separate ports.

## Python client

Install the `relayna-spooltail` wheel from [GitHub Releases](https://github.com/Relayna/relayna-spooltail/releases). The [Python SDK quickstart](https://github.com/Relayna/relayna-spooltail/blob/main/python/README.md) shows how to install it into a Relayna environment and use the async gRPC client to publish and complete work. For saved-offset consumers, see [when to use the native decoder or a numeric projection](https://github.com/Relayna/relayna-spooltail/blob/main/python/README.md#choosing-a-replay-reader).

## Relayna task services

Configure a work topic, a status topic, and one shared worker group per task service. The [Relayna SDK](https://github.com/Relayna/relayna-sdk) task service owns the task envelope and exposes client-facing submit, status, history, and events routes. [Gateway](https://github.com/Relayna/relayna-gateway) and [Studio](https://github.com/Relayna/relayna-studio) can use those routes while Spooltail durably stores the work and status events.

The SDK publishes a single work event for each task ID. Concurrent publishes of identical content return the same offset. If a retry uses a new server-generated timestamp, the broker reports a content conflict. A service using a single work event per task can use `Latest` on the work topic to compare the original request with the stored event. When a worker loses its lease, another worker in the same group can reclaim the work. The broker fences stale completion and writes the active claim's terminal result atomically.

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
