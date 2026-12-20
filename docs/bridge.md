# Resume a Bridge job after a restart

A report provider accepts a request and returns a job ID. The first worker needs to remember that ID while it waits. A second worker must pick up the same job without submitting another request or exposing the ID in public history.

This example uses Spooltail 1.0.0's native Python client and a synthetic job ID. It runs on loopback without Redis or a provider account. Relayna SDK 1.19.0 applications can [use the same checkpoint store](clients.md#private-bridge-checkpoints). The SDK's portable adapter uses reads and conditional writes. The atomic deferral and completion below require explicit calls from a worker holding a lease.

## Start a disposable TLS broker

Use two clean terminals at the repository root, Rust 1.95, Python 3.11 or later, uv and OpenSSL with `-addext` support. Choose unused ports. In **terminal 1**, create a private directory and a one-day localhost certificate. The directory holds the demo credentials separately from the broker volume.

```sh
cargo build --release --locked
umask 077
export DEMO="$(mktemp -d)"
printf 'Demo directory %s\n' "$DEMO"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -nodes -days 1 -subj /CN=localhost -addext subjectAltName=DNS:localhost \
  -keyout "$DEMO/key.pem" -out "$DEMO/cert.pem"
python3 - <<'PY'
import json, os, secrets
from pathlib import Path

root = Path(os.environ["DEMO"])
worker, namespace = secrets.token_hex(32), secrets.token_hex(32)
access = {"tenant": "demo", "worker": worker, "operator": secrets.token_hex(32)}
(root / "access.json").write_text(json.dumps(access))
(root / "checkpoints.json").write_text(json.dumps({"reports": namespace}))
(root / "worker.key").write_text(worker)
(root / "reports.key").write_text(namespace)
PY
start_bridge() {
  SPOOLTAIL_DATA="${DEMO:?}/data" SPOOLTAIL_LISTEN=127.0.0.1:22475 \
    SPOOLTAIL_GRPC_LISTEN=127.0.0.1:22476 \
    SPOOLTAIL_GRPC_TLS_CERT="$DEMO/cert.pem" SPOOLTAIL_GRPC_TLS_KEY="$DEMO/key.pem" \
    SPOOLTAIL_ACCESS_FILE="$DEMO/access.json" \
    SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE="$DEMO/checkpoints.json" \
    ./target/release/spooltail
}
start_bridge
```

Wait for both listeners. In a deployment, give the worker only the CA bundle, worker key and its namespace key. Keep the operator key and server private key on the broker side.

## Save the handle and release the lease

In **terminal 2**, set `DEMO` to the directory printed by terminal 1. Define the worker function once. The first call publishes a task, then saves the handle and defers the lease in one commit.

```sh
export DEMO=/replace/with/the/printed/directory
export SPOOLTAIL_TARGET=localhost:22476
export SPOOLTAIL_WORKER_TOKEN_FILE="$DEMO/worker.key"
run_worker() {
  uv run --project python --locked python - "$1" <<'PY'
import asyncio, os, sys
from pathlib import Path
from relayna_spooltail import SpooltailCheckpointStore, SpooltailClient

async def work(phase):
    root = Path(os.environ["DEMO"])
    async with SpooltailClient(
        os.environ["SPOOLTAIL_TARGET"], root_certificates=(root / "cert.pem").read_bytes()
    ) as client:
        caps = await client.get_capabilities()
        if not caps.atomic_checkpoints:
            raise RuntimeError("Enable private checkpoints on a compatible broker")
        store = SpooltailCheckpointStore(
            client, namespace="reports", token=(root / "reports.key").read_text()
        )
        key = "relayna:bridge:demo:reports:T7"
        if phase == "submit":
            await client.publish("reports.tasks", {"task_id": "T7", "event_id": "queued"})
        lease = await client.claim("reports.tasks", "reports.workers", wait_ms=5000)
        if lease is None or lease.record.event["task_id"] != "T7":
            raise RuntimeError("Expected the demo task")
        if phase == "submit":
            await store.checkpoint_and_defer(lease, key, None, "provider-job-7", delay_ms=1000)
            print("Saved and deferred")
            return
        saved = await store.read(key)
        if saved != "provider-job-7" or lease.deferrals != 1:
            raise RuntimeError("Expected one deferral and the saved provider handle")
        event = {"task_id": "T7", "event_id": "ready", "status": "completed"}
        await store.checkpoint_and_complete(
            lease, key, saved, "finished", status_topic="reports.status", event=event
        )
        history = await client.history("reports.status", "T7")
        assert [row.event for row in history] == [event]
        assert await client.claim("reports.tasks", "reports.workers") is None
        print("Recovered and completed once")

asyncio.run(work(sys.argv[1]))
PY
}
run_worker submit
```

## Restart and finish

After `Saved and deferred`, press Ctrl+C in **terminal 1**. Wait for the process to exit, then run `start_bridge` again in the same shell. Keep the directory and credentials unchanged. Once both listeners are ready, run the replacement worker in **terminal 2**.

```sh
run_worker resume
```

Expect `Recovered and completed once`. The worker verified that the public history contains only the terminal event and the queue has no remaining claim. Stop the broker before removing the disposable directory.

A real provider call can succeed before the first worker saves its handle. Use a stable provider request key and reconcile missing replies. For a payment or another irreversible operation, review [effect reservations](clients.md#reserve-an-external-effect). For long polling intervals, [signed callbacks](clients.md#signed-job-wake-ups) can wake a job early. Keep a fallback timer and monitor [Bridge operations](dashboard.md#monitor-bridge-services).
