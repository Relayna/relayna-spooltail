"""Private Bridge state, TLS and progress fencing with real broker restarts."""

import asyncio
import json
import os
import secrets
import sqlite3
import sys
import tempfile
from contextlib import asynccontextmanager, closing
from pathlib import Path

import grpc

from grpc_acceptance import assert_startup_rejected, env, identity, rejected, start
from relayna_spooltail import (
    SettlementAction,
    SpooltailCheckpointStore,
    SpooltailClient,
    StaleLeaseError,
)


def credentials(directory, config):
    tokens = {name: secrets.token_hex(32) for name in ("reports", "finance")}
    path = directory / "keys.json"
    path.write_text(json.dumps(tokens))
    config["SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE"] = str(path)
    return tokens


@asynccontextmanager
async def client(config):
    roots = Path(config["SPOOLTAIL_GRPC_TLS_CERT"]).read_bytes()
    async with start(config) as (_, port):
        target = f"localhost:{port}"
        async with SpooltailClient(target, root_certificates=roots) as connection:
            yield connection, target


async def stale(operation):
    try:
        await operation
    except StaleLeaseError:
        return
    raise AssertionError("stale worker succeeded")


async def exercise(directory, mode):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    config.update(SPOOLTAIL_INDEX_MODE=mode, SPOOLTAIL_WAKE_DEFERRED="1")
    task = {"task_id": "t", "event_id": "queued"}
    progress = {"task_id": "t", "event_id": "one", "status": "running"}
    terminal = {"task_id": "t", "event_id": "done", "status": "completed"}
    # Start with an existing task and a disabled checkpoint service.
    async with client(config) as (c, target):
        caps = await c.get_capabilities()
        assert not caps.private_checkpoints and caps.counted_deferral
        assert caps.deferred_wakes and caps.fenced_progress and caps.version
        disabled = SpooltailCheckpointStore(c, namespace="reports", token="x" * 32)
        await rejected(grpc.StatusCode.FAILED_PRECONDITION, disabled.read("k"))
        await c.publish("jobs", task)
        async with SpooltailClient(target, tls=False) as insecure:
            for connection, token in [(insecure, "x" * 32), (c, "short")]:
                try:
                    SpooltailCheckpointStore(connection, namespace="reports", token=token)
                except ValueError:
                    pass
                else:
                    raise AssertionError("accepted unsafe checkpoint settings")

    # Re-create the pre-0.3 coordinator schema while the disposable writer
    # is stopped. The work from the earlier run must still be claimable.
    with closing(sqlite3.connect(directory / "data" / "index.sqlite")) as db:
        assert db.execute("SELECT count(*) FROM bridge_checkpoints").fetchone() == (0,)
        db.execute("DROP TABLE bridge_checkpoints")
        db.commit()
    tokens = credentials(directory, config)
    plaintext = {
        k: v
        for k, v in config.items()
        if k not in ("SPOOLTAIL_GRPC_TLS_CERT", "SPOOLTAIL_GRPC_TLS_KEY")
    }
    assert_startup_rejected(
        {**plaintext, "SPOOLTAIL_GRPC_TLS": "off"}, "private checkpoints require gRPC TLS"
    )

    def store(connection, namespace="reports"):
        return SpooltailCheckpointStore(connection, namespace=namespace, token=tokens[namespace])

    async with client(config) as (c, target):
        assert (await c.get_capabilities()).private_checkpoints
        db = store(c)
        foreign = SpooltailCheckpointStore(c, namespace="finance", token=tokens["reports"])
        await rejected(grpc.StatusCode.UNAUTHENTICATED, foreign.read("k"))
        await rejected(grpc.StatusCode.UNAUTHENTICATED, foreign.compare_and_set("k", None, "x"))
        assert await db.read("k") is None
        assert not await db.compare_and_set("k", "", "bad")
        assert await db.compare_and_set("k", None, "")
        assert await db.read("k") == ""
        try:
            await db.compare_and_set("k", "", None)
        except TypeError:
            pass
        else:
            raise AssertionError("None must never silently become an empty string")
        async with SpooltailClient(target, root_certificates=cert.read_bytes()) as peer:
            contenders = ["é\x00one", "e\u0301\x00two"]
            results = await asyncio.gather(
                db.compare_and_set("k", "", contenders[0]),
                store(peer).compare_and_set("k", "", contenders[1]),
            )
            assert sum(results) == 1
            winner = contenders[results.index(True)]
            assert await store(peer).read("k") == winner
        assert await store(c, "finance").read("k") is None
        assert await store(c, "finance").compare_and_set("k", None, "private")
        await rejected(grpc.StatusCode.INVALID_ARGUMENT, db.read("x" * 1025))
        limit = "a" * (900 * 1024)
        assert await db.compare_and_set("limit", None, limit)
        assert await db.compare_and_set("limit", limit, limit)
        await rejected(
            grpc.StatusCode.INVALID_ARGUMENT, db.compare_and_set("limit", limit, limit + "b")
        )
        lease = await c.claim("jobs", "workers", lease_ms=5000)
        assert lease is not None
        assert await c.publish_progress(lease, "status", progress) == 2
        assert await c.publish_progress(lease, "status", progress) == 2
        await rejected(
            grpc.StatusCode.INVALID_ARGUMENT, c.publish_progress(lease, "status", terminal)
        )
        await stale(c.publish_progress(lease, "status", {**progress, "task_id": "wrong"}))
        await c.settle(lease, SettlementAction.DEFER, delay_ms=1)
        expired = await c.claim("jobs", "workers", lease_ms=100, wait_ms=2000)
        assert expired and expired.deferrals == 1
        await asyncio.sleep(0.15)
        await stale(c.publish_progress(expired, "status", progress))

    # start() kills the process. Reopen the same volume only after wait().
    async with client(config) as (c, _):
        assert await store(c).read("k") == winner
        assert await store(c, "finance").read("k") == "private"
        assert await store(c).read("limit") == limit
        assert [v.event for v in await c.history("status", "t")] == [progress]
        current = await c.claim("jobs", "workers")
        assert current and current.generation > expired.generation
        await stale(c.publish_progress(expired, "status", {**progress, "event_id": "late"}))
        await stale(c.complete(expired, "status", terminal))
        await stale(c.settle(expired, SettlementAction.ACK))
        assert await c.complete(current, "status", terminal) == 3
        assert [v.event for v in await c.history("status", "t")] == [progress, terminal]


async def sdk_job(directory):
    """Run with the released Relayna SDK installed in addition to this client."""
    from relayna.bridge import CheckpointStore, JobBridge

    cert, key = identity(directory)
    os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = str(cert)
    config = env(directory, cert, key)
    tokens = credentials(directory, config)
    calls = []

    async def submit(arguments, request_key):
        assert arguments == {"month": "July"} and request_key
        calls.append("submit")
        return "private-job"

    async def poll(handle):
        assert handle == "private-job"
        calls.append("poll")
        return "report ready"

    descriptor = {
        "title": "Reports",
        "version": "1.0",
        "actions": [],
        "input_schema": {
            "type": "object",
            "properties": {"month": {"type": "string"}},
            "required": ["month"],
        },
    }
    for first in [True, False]:
        async with client(config) as (c, target):
            os.environ["SPOOLTAIL_TARGET"] = target
            store = SpooltailCheckpointStore(c, namespace="reports", token=tokens["reports"])
            assert isinstance(store, CheckpointStore)
            job = JobBridge(
                name="reports",
                deployment="test",
                operation_version="1",
                descriptor=descriptor,
                backend="spooltail",
                spooltail_tls=True,
                side_effects="read_only",
                submit=submit,
                poll=poll,
                idempotent_submit=True,
                poll_interval_ms=25,
                checkpoints=store,
            )
            async with job.service, job:
                if first:
                    await job.service.submit("r", {"month": "July"})
                while len(calls) < (1 if first else 2):
                    if not await job.service.run_once(job.handle):
                        await asyncio.sleep(0.01)
                if first:
                    assert calls == ["submit"]
                    assert "private-job" in await store.read("relayna:bridge:test:reports:r")
                else:
                    assert calls == ["submit", "poll"]
                    latest = await job.service.latest("r")
                    assert latest.event["result"] == {"text": "report ready"}
                    assert "private-job" not in str(await c.history("reports.status", "r"))

            if not first:
                await sdk_effect_and_stream(store, descriptor)


async def sdk_effect_and_stream(store, descriptor):
    from relayna.bridge import EffectBridge, SSEBridge
    from relayna.consumer import RetryPolicy

    options = dict(
        deployment="test",
        operation_version="1",
        checkpoints=store,
        backend="spooltail",
        spooltail_tls=True,
        descriptor=descriptor,
    )
    attempts = []

    async def authorize(task, args):
        return task == "effect" and args == {"month": "July"}

    async def dispatch(args, request_key):
        attempts.append(request_key)
        raise ConnectionError("lost reply")

    async def finish(bridge, task):
        async with bridge.service, bridge:
            await bridge.service.submit(task, {"month": "July"})
            while True:
                if not await bridge.service.run_once(bridge.handle):
                    await asyncio.sleep(0.01)
                last = await bridge.service.latest(task)
                if last and last.event["status"] in ("completed", "failed"):
                    return last.event

    effect = EffectBridge(
        name="deliver",
        side_effects="external",
        authorize=authorize,
        dispatch=dispatch,
        approval_prompt=None,
        **options,
    )
    failed = await finish(effect, "effect")
    assert failed["meta"]["bridge"]["code"] == "outcome_unknown"
    record = json.loads(await store.read("relayna:bridge:test:deliver:effect"))
    assert attempts == [record["request_key"]] and attempts[0] not in str(failed)

    requests = []

    async def feed(reader, writer):
        headers = await reader.readuntil(b"\r\n\r\n")
        requests.append(headers.lower())
        # The first connection ends without a done event.
        data = (
            b"id: 1\nevent: delta\ndata: a\n\n"
            if len(requests) == 1
            else b"id: 2\nevent: delta\ndata: b\n\nevent: done\ndata:\n\n"
        )
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
            + data
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(feed, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        stream = SSEBridge(
            name="feed",
            side_effects="read_only",
            url=f"http://127.0.0.1:{port}/feed",
            resume=True,
            retry_policy=RetryPolicy(max_retries=1, delay_ms=10),
            **options,
        )
        result = await finish(stream, "stream")
        assert result["result"] == {"text": "ab"}
        assert len(requests) == 2 and b"last-event-id: 1\r\n" in requests[1]
        assert json.loads(await store.read("relayna:bridge:test:feed:stream"))["complete"]


if __name__ == "__main__":
    if sys.argv[1:] == ["--sdk"]:
        with tempfile.TemporaryDirectory() as temp:
            asyncio.run(asyncio.wait_for(sdk_job(Path(temp)), 30))
        print("PASS: Relayna job recovery, uncertain effect and SSE resume without Redis")
    else:
        for mode in ["shared", "partitioned"]:
            with tempfile.TemporaryDirectory() as temp:
                asyncio.run(asyncio.wait_for(exercise(Path(temp), mode), 30))
        print("PASS: TLS checkpoints, access controls, crash recovery and fenced progress")
