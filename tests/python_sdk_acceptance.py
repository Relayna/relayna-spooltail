"""Run the installed Python SDK against the TLS and SSE listeners of a real broker."""

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import aclosing
from pathlib import Path

import grpc
import httpx
from grpc_acceptance import BROKER, env, identity, start
from relayna_spooltail import (
    AuditOutcome,
    AuditStore,
    AuditTimeline,
    ConflictError,
    CursorGapError,
    DeadLetter,
    DeadLetterSummary,
    FeedbackPendingError,
    Lease,
    Record,
    ReplayBatch,
    SettlementAction,
    SpooltailClient,
    StaleLeaseError,
    SubscriptionError,
)
from relayna_spooltail.client import _translate_conflict


async def expect_error(expected, operation):
    try:
        await operation
    except expected as error:
        return error
    raise AssertionError(f"expected {expected.__name__}")


def conflict_compatibility():
    legacy = "lease expired, settled or superseded"
    for reason, detail, expected in [
        (None, legacy, StaleLeaseError),
        (None, "unrelated", ConflictError),
        ("stale-lease", "different wording", StaleLeaseError),
        ("feedback-pending", legacy, FeedbackPendingError),
        ("unknown-reason", legacy, ConflictError),
    ]:
        metadata = grpc.aio.Metadata()
        if reason:
            metadata.add("spooltail-conflict", reason)
        try:
            with _translate_conflict(legacy):
                raise grpc.aio.AioRpcError(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    trailing_metadata=metadata,
                    details=detail,
                )
        except ConflictError as error:
            assert type(error) is expected
        else:
            raise AssertionError("expected a conflict")


async def http_errors(http):
    queue = "/topics/empty/work/workers"
    claim = queue + "/claim"

    def check(response, status=400, code="invalid_argument"):
        assert response.status_code == status, response
        assert response.headers["content-type"] == "application/json"
        data = response.json()
        assert data["code"] == code and data["error"], data

    for body in [
        {},
        {"lease_ms": 0},
        {"lease_ms": 1000, "wait_ms": -1},
        {"lease_ms": 1000, "wait_ms": 30001},
    ]:
        check(await http.post(claim, json=body))
    headers = {"content-type": "application/json"}
    check(await http.post(claim, content="{", headers=headers))
    check(await http.post(claim, content="{}"), 415, "unsupported_media_type")
    check(await http.post(claim, json={"data": "x" * 2**20}), 413, "payload_too_large")
    wrong_method = await http.get(claim)
    check(wrong_method, 405, "method_not_allowed")
    assert "POST" in wrong_method.headers["allow"]
    check(await http.get("/unknown-route"), 404, "not_found")
    check(await http.get(queue + "/stats?partition=bad"))
    check(await http.get(queue + "/dead-letters/abc"))
    check(await http.get("/topics/empty/tasks/unknown/latest"), 404, "not_found")
    stale = await http.post(
        queue + "/settle", json={"offset": 1, "generation": 1, "action": "ack"}
    )
    check(stale, 409, "stale_lease")
    gap = await http.get("/topics/empty/tasks/unknown/history?after=missing")
    check(gap, 410, "cursor_gap")
    assert gap.json()["earliest_event_id"] is None


async def exercise(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    tls_roots = cert.read_bytes()
    task_id = "T1"
    queued = {"task_id": task_id, "event_id": "queued"}
    running = {"task_id": task_id, "event_id": "running", "status": "running"}
    done = {
        "task_id": task_id,
        "event_id": "done",
        "status": "completed",
        "result": {"integer": 2**60, "text": "déjà vu", "items": [None, False]},
    }

    async with (
        start(config) as (http_url, grpc_port),
        SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=tls_roots
        ) as client,
        httpx.AsyncClient(base_url=http_url, trust_env=False, timeout=5) as http,
    ):
        async with SpooltailClient(
            f"127.0.0.1:{grpc_port}", root_certificates=tls_roots
        ) as wrong_name:
            error = await expect_error(grpc.aio.AioRpcError, wrong_name.ping())
            assert error.code() == grpc.StatusCode.UNAVAILABLE

        await client.ping()
        await http_errors(http)
        assert await client.latest("status", task_id) is None
        assert await client.claim("work", "workers") is None
        async with SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=tls_roots
        ) as retrier:
            work_offset, retry_offset = await asyncio.gather(
                client.publish("work", queued), retrier.publish("work", queued)
            )
        assert retry_offset == work_offset
        assert await client.publish("work", queued) == work_offset
        await expect_error(
            ConflictError, client.publish("work", {**queued, "changed": True})
        )

        original = await client.claim("work", "workers")
        assert original is not None and original.record.offset == work_offset
        assert original.record.event == queued and original.lease_until_ms > 0
        await client.settle(original, SettlementAction.RENEW, delay_ms=30_000)
        await client.settle(original, SettlementAction.RETRY)
        abandoned = await client.claim("work", "workers", lease_ms=50)
        assert abandoned is not None and abandoned.generation > original.generation
        # No settlement arrives for this attempt. Another worker reclaims it.
        async with asyncio.timeout(5):
            while (lease := await client.claim("work", "workers")) is None:
                await asyncio.sleep(0.02)
        assert lease.record.offset == work_offset
        assert lease.generation > abandoned.generation
        await expect_error(
            StaleLeaseError, client.settle(original, SettlementAction.ACK)
        )
        await expect_error(StaleLeaseError, client.complete(abandoned, "status", done))

        progress_offset = await client.publish("status", running)
        async with http.stream("GET", f"/topics/status/tasks/{task_id}/events") as sse:
            sse.raise_for_status()
            lines = sse.aiter_lines()
            assert await anext(lines) == "event: ready"
            assert await anext(lines) == "data: {}"
            assert await anext(lines) == ""
            progress = [await anext(lines) for _ in range(4)]
            assert "id: running" in progress and "event: status" in progress
        assert (await client.next("status", "audit")).offset == progress_offset
        await client.commit("status", "audit", progress_offset)

        async with aclosing(
            client.subscribe("status", task_id, after="running", timeout=5)
        ) as deliveries:
            assert (await anext(deliveries)).kind == "ready"
            status_offset = await client.complete(lease, "status", done)
            delivery = await anext(deliveries)
            assert (delivery.kind, delivery.event_id, delivery.data) == (
                "status",
                "done",
                done,
            )
            assert [event async for event in deliveries] == []
        conflict = await expect_error(
            ConflictError, client.complete(lease, "status", {**done, "result": None})
        )
        assert type(conflict) is ConflictError
        assert await client.claim("work", "workers") is None

    async with (
        start(config) as (http_url, grpc_port),
        SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=tls_roots
        ) as client,
        httpx.AsyncClient(base_url=http_url, trust_env=False, timeout=5) as http,
    ):
        assert await client.complete(lease, "status", done) == status_offset
        latest = await client.latest("status", task_id)
        assert latest is not None and (latest.offset, latest.event) == (
            status_offset,
            done,
        )
        assert await client.history("status", task_id, after="running") == [latest]
        assert len(await client.history("status", task_id)) == 2
        assert await client.history("status", task_id, after="done") == []
        batch = await client.next_batch("status", "batch-audit", limit=2)
        assert [record.offset for record in batch.records] == [progress_offset, status_offset]
        await client.commit_batch(batch, count=1)
        await client.commit_batch(batch, count=1)
        await expect_error(ConflictError, client.commit_batch(batch))
        remaining = await client.next_batch("status", "batch-audit")
        assert remaining.after == progress_offset and remaining.records == (latest,)
        await client.commit_batch(remaining)
        assert await client.next("status", "audit") == latest
        await client.commit("status", "audit", status_offset)
        assert await client.next("status", "audit") is None
        stats = await client.stats()
        assert stats.payload_reads > 0
        assert stats.disk_limit_bytes == 0
        assert 0 < stats.admission_available_bytes <= stats.free_bytes
        assert stats.coordinator_reusable_bytes >= 0

        for topic, earliest in [("status", "running"), ("empty", None)]:
            error = await expect_error(
                CursorGapError, client.history(topic, task_id, after="missing")
            )
            assert (error.after, error.earliest_event_id) == ("missing", earliest)
            async with aclosing(
                client.subscribe(topic, task_id, after="missing")
            ) as stream:
                error = await expect_error(CursorGapError, anext(stream))
                assert (error.after, error.earliest_event_id) == ("missing", earliest)
        async with aclosing(client.subscribe("", task_id)) as stream:
            await expect_error(SubscriptionError, anext(stream))
        async with aclosing(
            client.subscribe("status", task_id, after="done", timeout=5)
        ) as stream:
            assert (await anext(stream)).kind == "ready"
            assert await anext(stream, None) is None

        async with http.stream(
            "GET",
            f"/topics/status/tasks/{task_id}/events",
            headers={"Last-Event-ID": "done"},
        ) as sse:
            sse.raise_for_status()
            assert [line async for line in sse.aiter_lines() if line] == [
                "event: ready",
                "data: {}",
            ]

        async with http.stream(
            "GET",
            f"/topics/status/tasks/{task_id}/events",
            headers={"Last-Event-ID": "running"},
        ) as sse:
            sse.raise_for_status()
            resumed = [line async for line in sse.aiter_lines()]
            assert [line for line in resumed if line.startswith("id: ")] == ["id: done"]
            assert [
                json.loads(line[6:]) for line in resumed if line.startswith("data: ")
            ] == [
                {},
                done,
            ]

    cancel_topic = "cancel.work"
    cancel_control = "cancel.control"
    cancel_task = "cancel-task"
    cancelled = {
        "task_id": cancel_task,
        "attempt_id": "worker-attempt",
        "event_id": "cancelled",
        "status": "cancelled",
    }
    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(f"localhost:{grpc_port}", root_certificates=tls_roots) as client,
    ):
        work = {"task_id": cancel_task, "event_id": "queued"}
        await client.publish(cancel_topic, work)
        lease_to_cancel = await client.claim(cancel_topic, "workers")
        assert lease_to_cancel is not None and lease_to_cancel.record.event == work
        intent_offset = await client.request_cancellation(
            cancel_topic,
            cancel_task,
            status_topic="cancel.status",
            cancel_topic=cancel_control,
        )
        intent = await client.latest(cancel_control, cancel_task)
        assert intent == Record(
            intent_offset, {"task_id": cancel_task, "event_id": "cancel"}
        )
        async with aclosing(client.subscribe("cancel.status", cancel_task, timeout=5)) as feed:
            assert (await anext(feed)).kind == "ready"
            cancel_offset = await client.complete(lease_to_cancel, "cancel.status", cancelled)
            delivery = await anext(feed)
            assert (delivery.kind, delivery.event_id, delivery.data) == (
                "status",
                "cancelled",
                cancelled,
            )
            assert await anext(feed, None) is None

    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(f"localhost:{grpc_port}", root_certificates=tls_roots) as client,
    ):
        latest_cancelled = await client.latest("cancel.status", cancel_task)
        assert latest_cancelled is not None
        assert (latest_cancelled.offset, latest_cancelled.event) == (cancel_offset, cancelled)
        assert (
            await client.request_cancellation(
                cancel_topic,
                cancel_task,
                status_topic="cancel.status",
                cancel_topic=cancel_control,
            )
            == intent_offset
        )
        await expect_error(
            ConflictError,
            client.request_cancellation(
                cancel_topic,
                cancel_task,
                status_topic="cancel.status",
                cancel_topic="other.control",
            ),
        )
        assert await client.complete(lease_to_cancel, "cancel.status", cancelled) == cancel_offset
        await expect_error(
            ConflictError,
            client.complete(lease_to_cancel, "cancel.status", {**cancelled, "status": "completed"}),
        )
        assert await client.claim(cancel_topic, "workers") is None
        async with aclosing(
            client.subscribe("cancel.status", cancel_task, after="cancelled", timeout=5)
        ) as feed:
            assert (await anext(feed)).kind == "ready"
            assert await anext(feed, None) is None

    plaintext = {
        key: value
        for key, value in config.items()
        if key not in {"SPOOLTAIL_GRPC_TLS_CERT", "SPOOLTAIL_GRPC_TLS_KEY"}
    }
    plaintext["SPOOLTAIL_GRPC_TLS"] = "off"
    async with (
        start(plaintext, scheme="http") as (_, grpc_port),
        SpooltailClient(f"127.0.0.1:{grpc_port}", tls=False) as client,
    ):
        assert await client.latest("status", task_id) == latest
        batch = await client.next_batch("status", "batch-audit")
        assert batch.after == status_offset and not batch.records
        # This history page exceeds gRPC's default client receive limit.
        blob = "x" * (900 * 1024)
        for i in range(5):
            await client.publish(
                "large", {"task_id": task_id, "event_id": str(i), "blob": blob}
            )
        page = await client.history("large", task_id)
        assert [record.event["event_id"] for record in page] == [
            "0",
            "1",
            "2",
            "3",
            "4",
        ]
        assert all(record.event["blob"] == blob for record in page)
        batch = await client.next_batch("large", "bounded-audit", limit=64)
        assert batch.records == tuple(page[:2])
        await client.commit_batch(batch)
        batch = await client.next_batch("large", "bounded-audit", limit=1)
        assert batch.records == (page[2],)


async def partitioning(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=cert.read_bytes()
        ) as client,
    ):
        queued = {"task_id": "T7", "event_id": "queued"}
        running = {"task_id": "T7", "event_id": "running", "status": "running"}
        terminal = {"task_id": "T7", "event_id": "done", "status": "completed"}
        work = await client.publish("work", queued)
        first = await client.publish("status", running)
        assert await client.list_partitions() == [0]
        await client.ensure_partition(2)
        assert await client.list_partitions() == [0, 2]
        assert await client.task_partition("T7") == 0
        lease = await client.claim("work", "workers", partition=0)
        assert lease is not None and lease.record.offset == work

        await client.move_task("T7", 0, 2)
        assert await client.task_partition("T7") == 2
        assert await client.claim("work", "workers", partition=2) is None
        final = await client.complete(lease, "status", terminal)
        assert await client.complete(lease, "status", terminal) == final
        assert await client.next("status", "audit", partition=2) is None
        progress = await client.next("status", "audit", partition=0)
        assert (progress.partition, progress.offset) == (0, first)
        await client.commit("status", "audit", first, partition=0)
        done = await client.next("status", "audit", partition=2)
        assert (done.partition, done.offset) == (2, final)
        await client.commit("status", "audit", final, partition=2)
        assert await client.history("status", "T7", after="running") == [done]


async def service_routing(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    config["SPOOLTAIL_SERVICE_PARTITIONS"] = json.dumps({"urgent": 2, "worker": 4})
    queued = {"task_id": "shared-task", "event_id": "queued"}
    status = {"task_id": "shared-task", "event_id": "running", "status": "running"}

    async with (
        start(config) as (http_url, grpc_port),
        SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=cert.read_bytes()
        ) as client,
        httpx.AsyncClient(base_url=http_url, trust_env=False, timeout=5) as http,
    ):
        assert await client.list_partitions() == [0, 2, 4]
        work = await client.publish("work", queued, owner_service="urgent")
        assert await client.task_partition("shared-task") == 2
        assert await client.publish("work", queued, owner_service="worker") == work
        reply = await http.post(
            "/topics/status/records",
            params={"owner_service": "worker"},
            json=status,
        )
        assert reply.raise_for_status().json()["partition"] == 2
        latest = await client.latest("status", "shared-task")
        assert latest is not None and latest.event == status and latest.partition == 2

        results = await asyncio.gather(
            client.publish(
                "work",
                {"task_id": "race", "event_id": "queued"},
                owner_service="urgent",
            ),
            client.publish(
                "status",
                {"task_id": "race", "event_id": "running"},
                owner_service="worker",
            ),
        )
        placement = await client.task_partition("race")
        assert placement in {2, 4}
        for topic, offset in zip(("work", "status"), results, strict=True):
            latest = await client.latest(topic, "race")
            assert (latest.offset, latest.partition) == (offset, placement)

        for task, owner in [("general", None), ("unmapped", "unmapped")]:
            await client.publish(
                "work", {"task_id": task, "event_id": "queued"}, owner_service=owner
            )
            assert await client.task_partition(task) == 0

        reply = await http.post(
            "/topics/work/records",
            params={"owner_service": "worker"},
            json={"task_id": "worker-task", "event_id": "queued"},
        )
        assert reply.raise_for_status().json()["partition"] == 4

    config["SPOOLTAIL_SERVICE_PARTITIONS"] = json.dumps({"urgent": 3, "worker": 4})
    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=cert.read_bytes()
        ) as client,
    ):
        await client.publish(
            "status",
            {**status, "event_id": "progress"},
            owner_service="urgent",
        )
        assert await client.task_partition("shared-task") == 2
        history = await client.history("status", "shared-task")
        assert [record.partition for record in history] == [2, 2]
        await client.publish(
            "work",
            {"task_id": "new-urgent", "event_id": "queued"},
            owner_service="urgent",
        )
        assert await client.task_partition("new-urgent") == 3


def init_consumer_state(path):
    with sqlite3.connect(path) as db:
        db.executescript("CREATE TABLE app(n INTEGER); INSERT INTO app VALUES (0);")


def app_count(path):
    with sqlite3.connect(path) as db:
        return db.execute("SELECT n FROM app").fetchone()[0]


def audit_crash_child(path, point):
    batch = ReplayBatch("status", 0, (Record(17, {"task_id": "T1", "event_id": "E1"}),))
    outcome = AuditOutcome(17, "policy", "rejected", "policy-service")

    def apply(execute):
        execute("UPDATE app SET n=n+1")

    with AuditStore(path) as store:
        if point == "before":
            def interrupt_commit(sql):
                if sql == "COMMIT":
                    os._exit(47)

            store._db.set_trace_callback(interrupt_commit)
        store.commit_batch("audit", batch, [outcome], apply_state=apply)
        os._exit(47)


def verify_audit_crashes(directory):
    for point, committed in [("before", False), ("after", True)]:
        path = directory / f"crash-{point}.sqlite"
        init_consumer_state(path)
        result = subprocess.run(
            [sys.executable, __file__, "--audit-crash", path, point], check=False
        )
        assert result.returncode == 47
        with AuditStore(path) as store, sqlite3.connect(path) as db:
            assert store.checkpoint("status", "audit") == (17 if committed else None)
            assert db.execute("SELECT count(*) FROM spooltail_audit_outcome").fetchone() == (
                int(committed),
            )
        assert app_count(path) == int(committed)


async def audit_pages(timeline, cursor=None, limit=1, topic="status"):
    entries = []
    while True:
        page = await timeline.read(topic, "T1", cursor=cursor, limit=limit)
        entries.extend(page.entries)
        if page.cursor is None:
            return entries
        assert page.entries
        assert page.cursor != cursor
        cursor = page.cursor


async def audit_timeline(directory):
    path = directory / "consumer.sqlite"
    init_consumer_state(path)
    cert, key = identity(directory)
    config = env(directory, cert, key)
    roots = cert.read_bytes()
    async with start(config) as (_, grpc_port), SpooltailClient(
        f"localhost:{grpc_port}", root_certificates=roots
    ) as client:
        first = await client.publish("status", {"task_id": "T1", "event_id": "E1"})
        await client.publish("other", {"task_id": "T1", "event_id": "E2"})
        second = await client.publish("status", {"task_id": "T1", "event_id": "E3"})
        batch = await client.read_after_batch("status", limit=2)
        assert [r.offset for r in batch.records] == [first, second]
        decision = AuditOutcome(first, "policy", "rejected", "policy-service", "policy-v2")
        notice = AuditOutcome(first, "notify", "queued", "policy-service")
        selected = [decision, notice]
        with AuditStore(path) as store:
            assert store.checkpoint("status", "audit") is None
            try:
                store.commit_batch(
                    "audit", batch, selected,
                    apply_state=lambda execute: (
                        execute("UPDATE app SET n=n+1"), execute("COMMIT")
                    ),
                )
            except sqlite3.DatabaseError:
                pass
            else:
                raise AssertionError("application committed the SDK transaction")
            assert app_count(path) == 0
            assert store.checkpoint("status", "audit") is None

            def apply(execute):
                execute("UPDATE app SET n=n+1")

            try:
                store.commit_batch("audit", batch, [decision, decision], apply_state=apply)
            except sqlite3.IntegrityError:
                pass
            else:
                raise AssertionError("duplicate operation was accepted")
            assert app_count(path) == 0
            assert store.checkpoint("status", "audit") is None
            assert store.commit_batch("audit", batch, selected, apply_state=apply)
            assert not store.commit_batch("audit", batch, selected, apply_state=apply)
            assert app_count(path) == 1
            try:
                store.commit_batch("audit", batch, [decision])
            except ConflictError:
                pass
            else:
                raise AssertionError("mismatched audit retry was accepted")

            timeline = AuditTimeline(client, store)
            initial = await timeline.read("status", "T1", limit=1)
            assert initial.cursor and initial.entries[0].event["event_id"] == "E1"
            assert not (await timeline.read("status", "missing")).entries
            for i in range(70):
                await client.publish("long-audit", {"task_id": "T1", "event_id": f"long-{i}"})
            long_entries = await audit_pages(timeline, limit=16, topic="long-audit")
            assert [entry.source_event_id for entry in long_entries] == [
                f"long-{i}" for i in range(70)
            ]
            other_file = directory / "another.sqlite"
            with AuditStore(other_file) as another:
                await expect_error(ValueError, AuditTimeline(client, another).read(
                    "status", "T1", cursor=initial.cursor,
                ))
            late = AuditOutcome(first, "review", "accepted", "review-service")
            first_batch = await client.read_after_batch("status", limit=1)
            store.commit_batch("review", first_batch, [late])
            third = await client.publish("status", {"task_id": "T1", "event_id": "E4"})
            tail = await client.read_after_batch(
                "status", after=store.checkpoint("status", "audit")
            )
            assert [r.offset for r in tail.records] == [third]
            assert store.commit_batch("audit", tail, [])
            frozen = [*initial.entries, *await audit_pages(timeline, initial.cursor)]
            assert [entry.source_offset for entry in frozen] == [first, first, first, second]
            assert [entry.outcome for entry in frozen if entry.outcome] == selected
            fresh = await audit_pages(timeline)
            assert [entry.outcome for entry in fresh if entry.outcome] == [*selected, late]
            assert await audit_pages(timeline, limit=64) == fresh
            expired = (await timeline.read("status", "T1", limit=1)).cursor
            assert expired

    subprocess.run([BROKER, "expire-before", "status", str(second)], env=config, check=True)
    with AuditStore(path) as store:
        async with start(config) as (_, grpc_port), SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=roots
        ) as client:
            assert store.checkpoint("status", "audit") == third
            await expect_error(ConflictError, client.read_after_batch("status", after=first))
            assert [r.offset for r in (await client.read_after_batch("status")).records] == [
                second, third
            ]
            timeline = AuditTimeline(client, store)
            await expect_error(CursorGapError, timeline.read("status", "T1", cursor=expired))
            fresh = await audit_pages(timeline)
            assert [entry.source_offset for entry in fresh if entry.kind == "input"] == [second, third]
            assert [entry.outcome for entry in fresh if entry.input_before_retained_history] == [
                *selected, late
            ]

    subprocess.run([BROKER, "expire-before", "status", str(third + 1)], env=config, check=True)
    with AuditStore(path) as store:
        async with start(config) as (_, grpc_port), SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=roots
        ) as client:
            fresh = await audit_pages(AuditTimeline(client, store))
            assert [entry.outcome for entry in fresh] == [*selected, late]
            assert all(entry.input_before_retained_history for entry in fresh)


async def archive_timeline(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    roots = cert.read_bytes()
    policy = {"hot_for": "1s", "retain_for": "1h", "paused": True}
    path = directory / "outcomes.sqlite"
    events = [
        {"task_id": "T1", "event_id": f"large-{i}", "payload": str(i) * 730_000}
        for i in range(3)
    ]
    config["SPOOLTAIL_RETENTION"] = json.dumps({"status": policy})
    with AuditStore(path) as store:
        async with start(config) as (_, grpc_port), SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=roots
        ) as client:
            offsets = [await client.publish("status", event) for event in events]
            batch = await client.read_after_batch("status")
            assert [record.offset for record in batch.records] == offsets[:2]
            assert store.commit_batch("audit", batch, [])
            batch = await client.read_after_batch("status", after=offsets[1])
            decision = AuditOutcome(offsets[2], "review", "accepted", "review-service")
            assert store.commit_batch("audit", batch, [decision])
            initial = await AuditTimeline(client, store).read("status", "T1", limit=1)
            assert initial.cursor and initial.entries[0].source_offset == offsets[0]

        policy["paused"] = False
        config["SPOOLTAIL_RETENTION"] = json.dumps({"status": policy})
        async with start(config) as (_, grpc_port), SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=roots
        ) as client:
            async with asyncio.timeout(10):
                while await client.latest("status", "T1") is not None:
                    await asyncio.sleep(0.1)
            assert not (await client.read_after_batch("status")).records
            await expect_error(ConflictError, client.read_after_batch("status", after=0))
            await expect_error(CursorGapError, client.history("status", "T1", after="large-0"))
            timeline = AuditTimeline(client, store)
            fresh = await audit_pages(timeline, limit=64)
            frozen = [*initial.entries, *await audit_pages(timeline, initial.cursor)]
            assert fresh == frozen
            assert [entry.kind for entry in fresh] == ["input", "input", "input", "outcome"]
            assert [entry.event for entry in fresh[:-1]] == events
            assert fresh[-1].outcome == decision
            assert not fresh[-1].input_before_retained_history

        # The broker resumes the saved policy without a configuration override.
        del config["SPOOLTAIL_RETENTION"]
        async with start(config) as (_, grpc_port), SpooltailClient(
            f"localhost:{grpc_port}", root_certificates=roots
        ) as client:
            assert await audit_pages(AuditTimeline(client, store), limit=64) == fresh


async def defer_twice(client, lease):
    topic, group, record = lease.topic, lease.group, lease.record
    assert lease.deferrals == 0 and SettlementAction.DEFER == 5
    assert Lease(topic, group, record, 1, 0).deferrals == 0
    error = await expect_error(
        grpc.aio.AioRpcError, client.settle(lease, SettlementAction.DEFER)
    )
    assert error.code() == grpc.StatusCode.INVALID_ARGUMENT
    clock = asyncio.get_running_loop().time
    for count in (1, 2):
        # A parked worker must notice the new deadline before the old lease expires.
        waiting = asyncio.create_task(client.claim(topic, group, wait_ms=2000))
        await asyncio.sleep(0.05)
        begin = clock()
        await client.settle(lease, SettlementAction.DEFER, delay_ms=100)
        await expect_error(StaleLeaseError, client.settle(lease, SettlementAction.ACK))
        lease = await waiting
        assert clock() - begin >= 0.095
        assert lease and lease.record == record and lease.deferrals == count
        assert (lease.generation - 1) // 2 - lease.deferrals == 0
    stats = await client.work_stats(topic, group)
    assert stats.retries_total == stats.retries_per_minute == 0
    assert stats.expired_lease_redeliveries_total == 0
    return lease


async def dead_letter_operations(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    roots = cert.read_bytes()
    topic, group = "tasks", "workers"
    event = {"task_id": "quarantined", "event_id": "enqueued", "value": 42}

    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(f"localhost:{grpc_port}", root_certificates=roots) as client,
    ):
        offset = await client.publish(topic, event)
        lease = await client.claim(topic, group)
        assert lease is not None
        stats = await client.work_stats(topic, group, partition=0)
        assert stats.queue_depth == stats.leased == 1
        assert stats.ready == stats.retries_total == 0 and stats.oldest_ready_age_ms is None
        lag = await client.stream_lag(topic, "audit", partition=0)
        assert (lag.checkpoint, lag.latest_offset, lag.lag, lag.retention_gap) == (
            0, offset, 1, False
        )
        assert await client.get_dead_letter(topic, group, offset) is None
        lease = await defer_twice(client, lease)
        reason = "Missing target language"
        await client.settle(lease, SettlementAction.DEAD_LETTER, reason=reason)
        assert await client.list_dead_letters(topic, group, limit=1) == [
            DeadLetterSummary(offset, "quarantined", "enqueued", lease.generation, reason=reason)
        ]
        assert await client.list_dead_letters(topic, group, after=offset) == []
        assert await client.get_dead_letter(topic, group, offset) == DeadLetter(
            Record(offset, event), lease.generation, reason=reason
        )
        await expect_error(
            ConflictError,
            client.redrive_dead_letter(topic, group, offset, lease.generation + 1),
        )
        await client.redrive_dead_letter(topic, group, offset, lease.generation)

    async with (
        start(config) as (_, grpc_port),
        SpooltailClient(f"localhost:{grpc_port}", root_certificates=roots) as client,
    ):
        await client.redrive_dead_letter(topic, group, offset, lease.generation)
        assert await client.list_dead_letters(topic, group) == []
        redriven = await client.claim(topic, group)
        assert redriven is not None and redriven.generation > lease.generation
        assert redriven.record == lease.record and redriven.deferrals == 0
        await client.settle(redriven, SettlementAction.ACK)
        assert await client.claim(topic, group) is None


async def managed_stream_membership(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    async with (
        start(config) as (_, port),
        SpooltailClient(f"localhost:{port}", root_certificates=cert.read_bytes()) as client,
    ):
        topic, group = "managed", "audit"
        initial = await client.publish(topic, {"task_id": "T1", "event_id": "initial"})
        legacy = await client.next_batch(topic, group, partition=0)
        assert legacy.records[0].offset == initial
        await client.commit_batch(legacy)
        await client.ensure_partition(2)
        await client.move_task("T1", from_partition=0, to_partition=2)
        offset = await client.publish(topic, {"task_id": "T1", "event_id": "moved"})
        first = await client.join_stream_group(topic, group, "first")
        retained, moving = first.assignments
        assert (retained.partition, moving.partition) == (0, 2)
        await client.join_stream_group(topic, "isolated", "first")
        await expect_error(ConflictError, client.next(topic, "isolated", assignment=retained))
        assert await client.next(topic, group, assignment=retained) is None
        stale_batch = await client.next_batch(topic, group, assignment=moving)
        assert [r.offset for r in stale_batch.records] == [offset]
        await expect_error(ConflictError, client.next_batch(topic, group, partition=2))
        second = await client.join_stream_group(topic, group, "second")
        (destination,) = second.assignments
        assert destination.partition == 2
        await expect_error(ConflictError, client.commit_batch(stale_batch))
        await expect_error(ConflictError, client.commit(topic, group, offset, assignment=moving))
        delivered = await client.next_batch(topic, group, assignment=destination)
        assert delivered.records == stale_batch.records
        await client.commit_batch(delivered)
        await expect_error(ConflictError, client.commit_batch(stale_batch))
        await client.leave_stream_group(topic, group, second.member_epoch)
        returned = await client.heartbeat_stream_group(topic, group, first.member_epoch)
        assert returned.assignments[0] == retained
        assert returned.assignments[1] != moving
        assert await client.next(topic, group, assignment=returned.assignments[1]) is None
        await expect_error(ConflictError, client.commit_batch(stale_batch))


async def blocking_claims(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    config["SPOOLTAIL_SERVICE_QUOTAS"] = '{"limited":{"max_in_flight":1}}'
    async with (
        start(config) as (url, port),
        SpooltailClient(f"localhost:{port}", root_certificates=cert.read_bytes()) as client,
        httpx.AsyncClient(base_url=url) as http,
    ):
        clock = asyncio.get_running_loop().time
        begin = clock()
        assert await client.claim("tasks", "group", wait_ms=80) is None
        assert clock() - begin >= 0.075
        await expect_error(ValueError, client.claim("tasks", "group", wait_ms=30_001))
        path = "/topics/tasks/work/group/claim"
        bad = await http.post(path, json={"lease_ms": 1000, "wait_ms": 30_001})
        assert bad.status_code == 400

        parked = asyncio.create_task(client.claim("disconnect", "group", wait_ms=2000))
        await asyncio.sleep(0.05)
        parked.cancel()
        await expect_error(asyncio.CancelledError, parked)
        # Allow the transport to deliver the cancellation before publishing new work.
        await asyncio.sleep(0.05)
        await client.publish("disconnect", {"task_id": "cancelled-wait", "event_id": "a"})
        lease = await client.claim("disconnect", "group")
        assert lease and lease.generation == 1

        # Both consumers are eligible, but only one may acquire each generation.
        first = asyncio.create_task(client.claim("tasks", "group", wait_ms=2_000))
        second = asyncio.create_task(client.claim("tasks", "group", wait_ms=2_000))
        await asyncio.sleep(0.05)
        await client.publish("tasks", {"task_id": "task", "event_id": "a"})
        done, waiting = await asyncio.wait((first, second), timeout=1, return_when=asyncio.FIRST_COMPLETED)
        assert len(done) == len(waiting) == 1
        lease = done.pop().result()
        assert lease is not None
        begin = clock()
        await client.settle(lease, SettlementAction.RETRY, delay_ms=100)
        retried = await asyncio.wait_for(waiting.pop(), timeout=1)
        assert clock() - begin >= 0.095
        assert retried and retried.generation > lease.generation

        # A renewal can shorten a lease while an HTTP claim is waiting for its old expiry.
        http_claim = asyncio.create_task(http.post(path, json={"lease_ms": 1000, "wait_ms": 2000}))
        await asyncio.sleep(0.05)
        begin = clock()
        await client.settle(retried, SettlementAction.RENEW, delay_ms=100)
        expired = (await asyncio.wait_for(http_claim, timeout=1)).raise_for_status().json()
        assert clock() - begin >= 0.095
        assert expired["generation"] > retried.generation

        await client.ensure_partition(1)
        moved = asyncio.create_task(client.claim("tasks", "other", partition=1, wait_ms=2_000))
        await asyncio.sleep(0.05)
        assert not moved.done()
        await client.move_task("task", 0, 1)
        assert (await asyncio.wait_for(moved, timeout=1)).partition == 1

        # Service quotas can hide work until a lease on a different topic is released.
        for topic in ("alpha", "beta"):
            await client.publish(topic, {"task_id": topic, "event_id": "a"}, owner_service="limited")
        held = await client.claim("alpha", "workers")
        assert held and await client.claim("beta", "workers") is None
        quota_wait = asyncio.create_task(client.claim("beta", "workers", wait_ms=2_000))
        await asyncio.sleep(0.05)
        await client.complete(held, "status", {"task_id": "alpha", "event_id": "done", "status": "completed"})
        released = await asyncio.wait_for(quota_wait, timeout=1)
        assert released and released.record.event["task_id"] == "beta"
        await client.settle(released, SettlementAction.ACK)

        # Expiration also frees quota across topics without a separate write.
        for topic in ("alpha", "gamma"):
            await client.publish(topic, {"task_id": "next", "event_id": "a"}, owner_service="limited")
        held = await client.claim("alpha", "workers", lease_ms=100)
        assert held and await client.claim("gamma", "workers") is None
        after_expiry = await client.claim("gamma", "workers", wait_ms=1000)
        assert after_expiry and after_expiry.record.event["task_id"] == "next"

        # Voluntary deferral also releases the service slot across topics.
        assert await client.claim("alpha", "workers") is None
        await client.settle(after_expiry, SettlementAction.DEFER, delay_ms=30_000)
        terminal = {"task_id": "next", "event_id": "done", "status": "completed"}
        await expect_error(StaleLeaseError, client.complete(after_expiry, "status", terminal))
        reclaimed = await client.claim("alpha", "workers")
        assert reclaimed and reclaimed.deferrals == 0
        await client.settle(reclaimed, SettlementAction.ACK)


async def feedback_finalization(directory):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    async with (
        start(config) as (_, port),
        SpooltailClient(f"localhost:{port}", root_certificates=cert.read_bytes()) as client,
    ):
        task = "sealed"
        await client.publish("tasks", {"task_id": task, "event_id": "request"})
        lease = await client.claim("tasks", "workers")
        assert lease is not None
        await client.publish("feedback", {"task_id": task, "event_id": "change", "payload": {}})
        await expect_error(FeedbackPendingError, client.seal_feedback(lease, "status", "feedback"))
        finalization_id = await client.seal_feedback(lease, "status", "feedback", after="change")
        assert finalization_id
        assert await client.seal_feedback(lease, "status", "feedback", after="change") == finalization_id
        result = {"task_id": task, "event_id": "done", "status": "completed"}
        await expect_error(ConflictError, client.complete(lease, "status", result))
        offset = await client.complete(lease, "status", result, finalization_id=finalization_id)
        assert await client.complete(lease, "status", result, finalization_id=finalization_id) == offset
        await expect_error(StaleLeaseError, client.seal_feedback(lease, "status", "feedback", after="change"))


if __name__ == "__main__":
    if sys.argv[1:2] == ["--audit-crash"]:
        audit_crash_child(Path(sys.argv[2]), sys.argv[3])
    conflict_compatibility()
    with tempfile.TemporaryDirectory(prefix="spooltail-python-sdk-") as temp:
        asyncio.run(asyncio.wait_for(exercise(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-partition-sdk-") as temp:
        asyncio.run(asyncio.wait_for(partitioning(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-service-sdk-") as temp:
        asyncio.run(asyncio.wait_for(service_routing(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-audit-sdk-") as temp:
        verify_audit_crashes(Path(temp))
        asyncio.run(asyncio.wait_for(audit_timeline(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-archive-sdk-") as temp:
        asyncio.run(asyncio.wait_for(archive_timeline(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-dlq-sdk-") as temp:
        asyncio.run(asyncio.wait_for(dead_letter_operations(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-managed-sdk-") as temp:
        asyncio.run(asyncio.wait_for(managed_stream_membership(Path(temp)), timeout=30))
    with tempfile.TemporaryDirectory(prefix="spooltail-wait-claim-") as temp:
        asyncio.run(asyncio.wait_for(blocking_claims(Path(temp)), timeout=15))
    with tempfile.TemporaryDirectory(prefix="spooltail-finalization-sdk-") as temp:
        asyncio.run(asyncio.wait_for(feedback_finalization(Path(temp)), timeout=30))
    print(
        "PASS: Python SDK publish, lease, completion, cancellation, dead-letter redrive, replay gaps, SSE resume, "
        "partition moves, service placement, audit timeline recovery, and archive reads"
    )
