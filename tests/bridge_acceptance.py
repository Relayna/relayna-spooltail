"""Private Bridge state, TLS and progress fencing with real broker restarts."""

import asyncio
import json
import os
import secrets
import sqlite3
import sys
import tempfile
import time
from contextlib import asynccontextmanager, closing
from pathlib import Path
from unittest.mock import patch

import grpc
import httpx

from grpc_acceptance import assert_startup_rejected, env, identity, rejected, start
from relayna_spooltail import (
    ConflictError,
    SettlementAction,
    SpooltailCheckpointStore,
    SpooltailClient,
    StaleLeaseError,
    bridge_wake_request,
)


def credentials(directory, config):
    tokens = {name: secrets.token_hex(32) for name in ("reports", "finance")}
    path = directory / "keys.json"
    path.write_text(json.dumps(tokens))
    config["SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE"] = str(path)
    return tokens


@asynccontextmanager
async def listeners(config):
    roots = Path(config["SPOOLTAIL_GRPC_TLS_CERT"]).read_bytes()
    async with start(config) as (http, port):
        target = f"localhost:{port}"
        with patch.dict(os.environ, SPOOLTAIL_TARGET=target):
            async with SpooltailClient(target, root_certificates=roots) as connection:
                yield connection, target, http


@asynccontextmanager
async def client(config):
    async with listeners(config) as (connection, target, _):
        yield connection, target


async def stale(operation):
    try:
        await operation
    except StaleLeaseError:
        return
    raise AssertionError("stale worker succeeded")


async def conflict(operation):
    try:
        await operation
    except ConflictError as exc:
        assert not isinstance(exc, StaleLeaseError)
        return
    raise AssertionError("expected a conflict")


def effect_states(**changes):
    pending = dict(
        version="1",
        operation_version="v1",
        fingerprint="task-hash",
        request_key="provider-key",
        deadline_ms=int(time.time() * 1000) + 60000,
        revision=1,
        state="pending",
        **changes,
    )
    return json.dumps(pending), json.dumps({**pending, "state": "reserved", "revision": 2})


async def transitions(connection, store, foreign):
    caps = await connection.get_capabilities()
    assert caps.atomic_checkpoints and caps.effect_reservations
    await connection.publish("jobs", {"task_id": "job", "event_id": "queued"})
    lease = await connection.claim("jobs", "workers")
    progress = {"task_id": "job", "event_id": "one", "status": "running"}
    done = {"task_id": "job", "event_id": "two", "status": "completed"}
    kwargs = dict(status_topic="status", event=progress)
    await rejected(
        grpc.StatusCode.UNAUTHENTICATED,
        foreign.checkpoint_and_publish(lease, "job", None, "secret", **kwargs),
    )
    await conflict(store.checkpoint_and_defer(lease, "job", "missing", "new", delay_ms=1))
    assert await store.read("job") is None
    for _ in range(2):
        await store.checkpoint_and_defer(lease, "job", None, "handle", delay_ms=1)
    fresh = await connection.claim("jobs", "workers", wait_ms=2000)
    assert fresh.deferrals == 1
    await stale(store.checkpoint_and_publish(lease, "job", "handle", "stale", **kwargs))
    await conflict(store.checkpoint_and_publish(fresh, "job", None, "bad", **kwargs))
    assert await store.read("job") == "handle"
    assert not await connection.history("status", "job")
    offset = await store.checkpoint_and_publish(fresh, "job", "handle", "private", **kwargs)
    await conflict(store.checkpoint_and_publish(fresh, "job", "handle", "other", **kwargs))
    finish = dict(status_topic="status", event=done)
    await conflict(store.checkpoint_and_complete(fresh, "job", None, "final", **finish))
    assert await store.read("job") == "private"
    last = await store.checkpoint_and_complete(fresh, "job", "private", "final", **finish)
    assert last > offset
    assert [r.event for r in await connection.history("status", "job")] == [progress, done]
    assert await connection.claim("jobs", "workers") is None
    return fresh, kwargs, finish, offset, last


async def reservations(c, db):
    for i in range(8):
        task = f"dispatch-{i}"
        key = f"relayna:bridge:prod:reports:{task}"
        await c.publish("reports.tasks", {"task_id": task, "event_id": "work"})
        lease = await c.claim("reports.tasks", "workers")
        old, new = effect_states()
        assert await db.compare_and_set(key, None, old)
        reserve = db.reserve_effect(lease, key, old, new)
        cancel = c.request_cancellation(
            "reports.tasks", task, status_topic="reports.status", cancel_topic="reports.cancel"
        )
        if i == 0:
            await reserve
            await conflict(cancel)
        elif i == 1:
            await cancel
            await conflict(reserve)
        else:
            results = await asyncio.gather(reserve, cancel, return_exceptions=True)
            assert sum(isinstance(r, ConflictError) for r in results) == 1, results
            assert any(r is None or isinstance(r, int) for r in results)
        cancelled = bool(await c.history("reports.cancel", task))
        assert await db.read(key) == (old if cancelled else new)
        await conflict(db.reserve_effect(lease, key, old, new))
        await c.settle(lease, SettlementAction.ACK)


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
        assert not caps.bridge_profiles and not caps.webhook_wakes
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

    # start() kills the process and waits. Reproduce the 0.3 coordinator
    # with its original private values and an expired lease still on disk.
    with closing(sqlite3.connect(directory / "data" / "index.sqlite")) as db:
        db.executescript("""
            DROP TABLE bridge_pending;
            DROP TABLE bridge_receipts;
            DROP TABLE bridge_deferrals;
            DROP TABLE bridge_effects;
        """)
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

        foreign = SpooltailCheckpointStore(c, namespace="finance", token=tokens["reports"])
        lease, kwargs, finish, offset, last = await transitions(c, store(c), foreign)
        await reservations(c, store(c))

    async with client(config) as (c, _):
        db = store(c)
        assert (
            await db.checkpoint_and_publish(lease, "job", "handle", "private", **kwargs) == offset
        )
        assert await db.checkpoint_and_complete(lease, "job", "private", "final", **finish) == last
        assert await db.read("job") == "final"
        assert await c.claim("jobs", "workers") is None
        await conflict(
            c.request_cancellation(
                "reports.tasks",
                "dispatch-0",
                status_topic="reports.status",
                cancel_topic="reports.cancel",
            )
        )


def profiles(directory, config):
    secret = secrets.token_urlsafe(32)
    path = directory / "profiles.json"
    path.write_text(
        json.dumps(
            {
                "reports": {
                    "deployment": "test",
                    "namespace": "reports",
                    "group": "reports.workers",
                    "max_in_flight": 1,
                    "max_claims_per_minute": 20,
                    "webhook_secret": secret,
                    "max_wakes_per_minute": 2,
                }
            }
        )
    )
    config.update(SPOOLTAIL_BRIDGE_PROFILES_FILE=str(path), SPOOLTAIL_DASHBOARD="1")
    return secret


async def hint(http, secret, task, identifier, *, status=200, corrupt=False):
    body, headers = bridge_wake_request("reports", task, identifier, secret=secret)
    async with httpx.AsyncClient(base_url=http, trust_env=False) as sender:
        response = await sender.post(
            "/bridge/v1/wake/reports", content=body + (b" " if corrupt else b""), headers=headers
        )
    assert response.status_code == status, response.text
    return response.json()


async def early_poll(directory, mode):
    cert, private = identity(directory)
    config = env(directory, cert, private)
    config["SPOOLTAIL_INDEX_MODE"] = mode
    tokens = credentials(directory, config)
    secret = profiles(directory, config)
    for service, task, delivery, token in [
        ("../reports", "task", "id", secret),
        ("reports", "task", "id", "short"),
        ("reports", "task", "bad\x00id", secret),
    ]:
        try:
            bridge_wake_request(service, task, delivery, secret=token)
        except ValueError:
            pass
        else:
            raise AssertionError("signed invalid request")

    task = "report + 早"
    key = f"relayna:bridge:test:reports:{task}"
    topic, group = "reports.tasks", "reports.workers"
    record = json.dumps(
        dict(
            version="1",
            operation_version="1",
            revision=2,
            state="polling",
            fingerprint="secret-fingerprint",
            request_key="secret-identifier",
            job_id="secret-handle",
            deadline_ms=int(time.time() * 1000) + 600000,
            polls=1,
            progress=15,
            next_poll_ms=int(time.time() * 1000) + 300000,
        )
    )
    async with listeners(config) as (c, _, http):
        caps = await c.get_capabilities()
        assert caps.bridge_profiles and caps.webhook_wakes
        db = SpooltailCheckpointStore(c, namespace="reports", token=tokens["reports"])
        await c.publish(topic, {"task_id": task, "event_id": "new"})
        lease = await c.claim(topic, group)
        await db.checkpoint_and_defer(lease, key, None, record, delay_ms=300000)
        await hint(http, secret, task, "vote-1", status=401, corrupt=True)
        assert await c.claim(topic, group) is None
        claim = asyncio.create_task(c.claim(topic, group, wait_ms=3000))
        await asyncio.sleep(0.05)
        assert not claim.done()
        assert not (await hint(http, secret, task, "vote-1"))["duplicate"]
        current = await claim
        assert current and current.generation > lease.generation and current.deferrals == 1
        await stale(c.settle(lease, SettlementAction.ACK))
        accelerated = await db.read(key)
        assert json.loads(accelerated)["next_poll_ms"] <= int(time.time() * 1000)
        assert json.loads(accelerated)["revision"] == 3
        await hint(http, secret, task, "vote-2")
        assert await db.read(key) == accelerated
        await db.checkpoint_and_defer(current, key, accelerated, record, delay_ms=300000)
    async with listeners(config) as (c, _, http):
        db = SpooltailCheckpointStore(c, namespace="reports", token=tokens["reports"])
        assert (await hint(http, secret, task, "vote-2"))["duplicate"]
        await hint(http, secret, task, "vote-3", status=429)
        lease = await c.claim(topic, group)
        assert lease.deferrals == 2
        await c.publish(topic, {"task_id": "later", "event_id": "new"})
        assert await c.claim(topic, group) is None
        async with httpx.AsyncClient(base_url=http, trust_env=False) as network:
            overview = (await network.get("/dashboard/api/overview")).json()["bridge"]
            assert overview["services"][0]["claims"] == 3
            assert overview["services"][0]["polling"] == 1 and overview["services"][0]["wakes"] == 2
            assert overview["items"][0]["phase"] == "polling"
            assert not any(word in str(overview) for word in ("secret-", "relayna:bridge:", secret))
            data = (await network.get("/dashboard/api/tasks", params={"task_id": task})).json()
            assert data["bridge"]["items"][0]["task_id"] == task
        await db.checkpoint_and_complete(
            lease,
            key,
            await db.read(key),
            json.dumps({"version": "1", "state": "completed"}),
            status_topic="reports.status",
            event={"task_id": task, "event_id": "done", "status": "completed"},
        )
        assert (await c.claim(topic, group)).record.event["task_id"] == "later"
        assert len(await c.history("reports.status", task)) == 1


async def sdk_job(directory):
    """Run with the released Relayna SDK installed in addition to this client."""
    from relayna.bridge import CheckpointStore, JobBridge

    cert, key = identity(directory)
    os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = str(cert)
    config = env(directory, cert, key)
    tokens = credentials(directory, config)
    access = directory / "access.json"
    worker_file = directory / "worker.key"
    worker, operator = secrets.token_hex(32), secrets.token_hex(32)
    worker_file.write_text(worker + "\n")
    access.write_text(json.dumps(dict(tenant="demo", operator=operator, worker=worker)))
    config["SPOOLTAIL_ACCESS_FILE"] = str(access)
    os.environ["SPOOLTAIL_WORKER_TOKEN_FILE"] = str(worker_file)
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
        if not first:
            # Simulate the 0.4 coordinator offline, retaining the SDK's real
            # checkpoint, provider handle, leases and journal from submission.
            with closing(sqlite3.connect(directory / "data" / "index.sqlite")) as db:
                db.executescript("""
                    DROP TABLE bridge_claims;
                    DROP TABLE bridge_wakes;
                    DROP TABLE bridge_signals;
                """)
            secret = profiles(directory, config)
        async with listeners(config) as (c, target, http):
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
                poll_interval_ms=300000,
                checkpoints=store,
            )
            async with job.service, job:
                if first:
                    await job.service.submit("r", {"month": "July"})
                else:
                    assert not await job.service.run_once(job.handle)
                    async with httpx.AsyncClient(base_url=http, trust_env=False) as network:
                        network.headers["Authorization"] = f"Bearer {operator}"
                        bridge = (await network.get("/dashboard/api/overview")).json()["bridge"]
                        assert bridge["services"][0]["polling"] == 1
                        assert "private-job" not in str(bridge)
                    assert not (await hint(http, secret, "r", "provider-complete"))["duplicate"]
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
                await sdk_record_reservation(c, store)


async def sdk_record_reservation(c, store):
    # Exercise the pinned SDK model and its exact wire encoding. Portable
    # EffectBridge continues to use the two-method CheckpointStore protocol.
    from relayna.bridge._effects import _Effect

    key = "relayna:bridge:test:billing:payment"
    await c.publish("billing.tasks", {"task_id": "payment", "event_id": "job"})
    lease = await c.claim("billing.tasks", "workers")
    question = "b" * 32
    command = dict(
        action="approve",
        interaction_id="vote",
        question_id=question,
        expected_revision=0,
        input={"approved": True},
    )
    await c.publish(
        "billing.feedback", {"task_id": "payment", "event_id": "vote", "payload": command}
    )
    record = _Effect.model_validate_json(
        effect_states(
            question_id=question, announced=True, cursor="vote", decision=True, decision_id="vote"
        )[0]
    )
    old = record.model_dump_json()
    assert await store.compare_and_set(key, None, old)
    seal = await c.seal_feedback(lease, "billing.status", "billing.feedback", after="vote")
    new = _Effect.model_validate(
        {**record.model_dump(), "state": "reserved", "revision": 2, "seal": seal}
    ).model_dump_json()
    await store.reserve_effect(lease, key, old, new)
    assert await store.read(key) == new
    await conflict(store.reserve_effect(lease, key, old, new))
    completed = _Effect.model_validate(
        {**json.loads(new), "state": "completed", "revision": 3, "result": "charged"}
    ).model_dump_json()
    await store.checkpoint_and_complete(
        lease,
        key,
        new,
        completed,
        finalization_id=seal,
        status_topic="billing.status",
        event={"task_id": "payment", "event_id": "finished", "status": "completed"},
    )
    assert await store.read(key) == completed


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


async def secure_failover(directory, mode):
    from grpc_acceptance import BROKER

    cert, key = identity(directory)
    config = env(directory, cert, key)
    tokens = credentials(directory, config)
    replicas = directory / "replicas"
    replicas.mkdir()
    access = directory / "access.json"
    operator, worker = secrets.token_hex(32), secrets.token_hex(32)

    def keys(tenant="reports"):
        access.write_text(json.dumps(dict(tenant=tenant, operator=operator, worker=worker)))

    keys()
    config.update(
        SPOOLTAIL_INDEX_MODE=mode,
        SPOOLTAIL_ACCESS_FILE=str(access),
        SPOOLTAIL_DASHBOARD="1",
        SPOOLTAIL_REPLICA_DIR=str(replicas),
    )
    for token in [worker, "short", " " * 32, "ø" * 32, "a" * 257]:
        try:
            SpooltailClient("localhost:1", tls=token != worker, broker_token=token)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid broker token accepted")

    def connect(port, token):
        return SpooltailClient(
            f"localhost:{port}", root_certificates=cert.read_bytes(), broker_token=token
        )

    def private(connection):
        return SpooltailCheckpointStore(connection, namespace="reports", token=tokens["reports"])

    plaintext = {
        name: value for name, value in config.items()
        if name not in ("SPOOLTAIL_GRPC_TLS_CERT", "SPOOLTAIL_GRPC_TLS_KEY")
    }
    assert_startup_rejected({**plaintext, "SPOOLTAIL_GRPC_TLS": "off"},
                            "broker credentials require gRPC TLS")
    standby = None
    try:
        async with start(config) as (http, port):
            async with httpx.AsyncClient(base_url=http) as api:
                for path in ["/stats", "/ws", "/dashboard/", "/topics/work/tasks/t/events"]:
                    assert (await api.get(path)).status_code == 401
                assert (await api.post("/replicas", headers={"Authorization": f"Bearer {worker}"})).status_code == 401
                api.headers["Authorization"] = f"Bearer {operator}"
                assert (await api.get("/dashboard/")).status_code == 200
                async with connect(port, None) as anon:
                    await rejected(grpc.StatusCode.UNAUTHENTICATED, anon.ping())
                    await rejected(grpc.StatusCode.UNAUTHENTICATED, private(anon).read("private"))
                    await rejected(grpc.StatusCode.UNAUTHENTICATED, anext(anon.subscribe("work", "t")))
                async with connect(port, operator) as admin:
                    await admin.ensure_partition(1)
                async with connect(port, worker) as c:
                    await c.ping()
                    worker_file = directory / "worker.token"
                    worker_file.write_text(worker + "\n")
                    with patch.dict(os.environ, SPOOLTAIL_TARGET=f"localhost:{port}",
                                    SPOOLTAIL_WORKER_TOKEN_FILE=str(worker_file)):
                        async with connect(port, None) as service:
                            await service.ping()
                        try:
                            SpooltailClient("foreign.invalid:443")
                        except ValueError:
                            pass
                        else:
                            raise AssertionError("worker token accepted for unrelated target")
                    await rejected(grpc.StatusCode.PERMISSION_DENIED, c.ensure_partition(2))
                    await rejected(grpc.StatusCode.PERMISSION_DENIED, c.move_task("t", 0, 1))
                    await rejected(grpc.StatusCode.PERMISSION_DENIED, c.redrive_dead_letter("work", "g", 1, 1))
                    await c.publish("work", {"task_id": "t", "event_id": "q"})
                    lease = await c.claim("work", "g", lease_ms=60000)
                    assert await private(c).compare_and_set("private", None, "saved")
                    stream = c.subscribe("work", "t")
                    assert (await anext(stream)).kind == "ready"
                    await stream.aclose()
                    snapshot = (await api.post("/replicas")).raise_for_status().json()
                    assert await private(c).compare_and_set("private", "saved", "newer")
                    standby = await asyncio.create_subprocess_exec(
                        BROKER, "standby", env=config, stdout=asyncio.subprocess.PIPE
                    )
                    # Only the primary can serve while it holds the lock.
                    try:
                        await asyncio.wait_for(standby.stdout.readline(), 0.2)
                    except TimeoutError:
                        pass
                    else:
                        raise AssertionError("standby did not wait for primary")
                    await c.ping()
        http_line = await asyncio.wait_for(standby.stdout.readline(), 5)
        assert http_line.startswith(b"Listening 127.0.0.1:"), http_line
        grpc_line = await asyncio.wait_for(standby.stdout.readline(), 5)
        assert grpc_line.startswith(b"gRPC listening on https://127.0.0.1:"), grpc_line
        async with connect(grpc_line.decode().strip().rsplit(":", 1)[1], worker) as c:
            assert await private(c).read("private") == "newer"
            await stale(c.settle(lease, SettlementAction.ACK))
            fresh = await c.claim("work", "g")
            assert fresh.generation > lease.generation
            await c.settle(fresh, SettlementAction.ACK)
    finally:
        if standby is not None and standby.returncode is None:
            standby.kill()
            await standby.wait()
    keys("wrong")
    assert_startup_rejected(config, "volume requires matching broker tenant")
    assert_startup_rejected({k: v for k, v in config.items() if k != "SPOOLTAIL_ACCESS_FILE"},
                            "volume requires matching broker tenant")
    old_worker = worker
    operator, worker = secrets.token_hex(32), secrets.token_hex(32)
    keys()
    config["SPOOLTAIL_DATA"] = str(directory / "restored")
    restore = await asyncio.create_subprocess_exec(
        BROKER, "restore", replicas / snapshot["snapshot"], snapshot["sha256"], env=config
    )
    assert await restore.wait() == 0
    async with start(config) as (_, port):
        async with connect(port, old_worker) as fenced:
            await rejected(grpc.StatusCode.UNAUTHENTICATED, fenced.settle(lease, SettlementAction.ACK))
        async with connect(port, worker) as c:
            assert await private(c).read("private") == "saved"
            await stale(c.settle(lease, SettlementAction.ACK))
            fresh = await c.claim("work", "g")
            assert fresh.generation > lease.generation
            await c.settle(fresh, SettlementAction.ACK)


if __name__ == "__main__":
    if sys.argv[1:] == ["--sdk"]:
        with tempfile.TemporaryDirectory() as temp:
            asyncio.run(asyncio.wait_for(sdk_job(Path(temp)), 30))
        print("PASS: Relayna job upgrade, signed early poll, uncertain effect and SSE resume without Redis")
    else:
        for mode in ["shared", "partitioned"]:
            with tempfile.TemporaryDirectory() as temp:
                asyncio.run(asyncio.wait_for(exercise(Path(temp), mode), 30))
            with tempfile.TemporaryDirectory() as temp:
                asyncio.run(asyncio.wait_for(early_poll(Path(temp), mode), 30))
            with tempfile.TemporaryDirectory() as temp:
                asyncio.run(asyncio.wait_for(secure_failover(Path(temp), mode), 30))
        print("PASS: protected tenant, writer failover and verified replica restore")
        print("PASS: TLS checkpoints, atomic transitions, fenced progress and cancellation races")
