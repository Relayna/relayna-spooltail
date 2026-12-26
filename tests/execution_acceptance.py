"""Exercise the installed task SDK against disposable, restarted TLS brokers."""

import asyncio
import json
import tempfile
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from bridge_acceptance import client, credentials, env, identity
from relayna_spooltail import (
    Budget,
    ConflictError,
    EffectRejected,
    OutcomeUnknown,
    ReplayError,
    RetryPolicy,
    StaleLeaseError,
    task,
)


async def raises(kind, call):
    try:
        await call
    except kind:
        return
    raise AssertionError(f"expected {kind}")


def invalid(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid setting accepted")


async def exercise(directory, mode):
    config = env(directory, *identity(directory))
    config.update(SPOOLTAIL_INDEX_MODE=mode, SPOOLTAIL_WAKE_DEFERRED="1")
    token = credentials(directory, config)["reports"]

    def bind(definition, c, **opts):
        return definition.bind(c, deployment="test", namespace="reports", token=token, **opts)

    async def latest(w, task_id):
        return (await w.client.latest(w.status, task_id)).event

    children = []

    @task("leaf", version="1", retry=RetryPolicy(0))
    async def leaf(ctx, value):
        children.append(value)
        if value == "fail":
            raise RuntimeError
        return value * 2

    @task("agent", version="1", budget=Budget(tokens=4, cost_micros=7, children=3))
    async def agent(ctx, value):
        await ctx.charge("reserve", tokens=4, cost_micros=7)
        await ctx.stream("hello", {"delta": 1})
        batch = await ctx.fan_out("batch", leaf, [2, 1])
        await ctx.stream("partial", batch)
        return await ctx.child("final", leaf, sum(batch))

    async with client(config) as (c, _):
        w = bind(agent, c, poll_ms=5)
        await w.submit("parent", {})
        assert await w.run_once()
        assert await bind(leaf, c).run_once()
        assert (await latest(w, "parent"))["status"] == "waiting_for_children"

    # A new broker and both workers must join the existing children in input order.
    async with client(config) as (c, _):
        w = bind(agent, c, poll_ms=5)
        child = bind(leaf, c)
        assert await child.run_once()
        assert await w.run_once(wait_ms=1000)
        assert await child.run_once()
        assert await w.run_once(wait_ms=1000)
        assert (await latest(w, "parent"))["result"] == 12
        assert (await w.verify_replay("parent")).matches
        assert children == [2, 1, 6] and not await child.run_once()
        rows = await c.history(w.status, "parent")
        assert [r.event["chunk"] for r in rows if "chunk" in r.event] == [{"delta": 1}, [4, 2]]
        state = json.loads(await w.store.read(w.prefix + "parent"))
        assert state["execution"]["usage"] == {"tokens": 4, "cost_micros": 7, "children": 3}

        @task("recover", version="1", budget=Budget(tokens=1))
        async def recover(ctx, value):
            await ctx.compensate("first", leaf, 20)
            await ctx.compensate("second", leaf, value)
            await ctx.charge("large", tokens=2)

        undo = bind(recover, c, poll_ms=5)
        await undo.submit("rollback", 10)
        assert await undo.run_once()
        assert await child.run_once()
        assert await undo.run_once(wait_ms=1000)
        assert await child.run_once()

    async with client(config) as (c, _):
        undo = bind(recover, c, poll_ms=5)
        child = bind(leaf, c)
        assert await undo.run_once(wait_ms=1000)
        assert children[-2:] == [10, 20]
        assert (await latest(undo, "rollback"))["failure"] == "budget_exceeded"
        await undo.submit("bad", "fail")
        assert await undo.run_once()
        assert await child.run_once()
        assert await undo.run_once(wait_ms=1000)
        assert (await latest(undo, "bad"))["failure"] == "compensation_failed"

        @task("failure", version="1")
        async def failure(ctx, value):
            await raises(ValueError, ctx.fan_out("empty", leaf, []))
            await raises(ValueError, ctx.charge("invalid", tokens=-1))
            return await ctx.child("broken", leaf, "fail")

        w = bind(failure, c, poll_ms=5)
        await w.submit("broken", {})
        assert await w.run_once()
        assert await child.run_once()
        assert await w.run_once(wait_ms=1000)
        assert (await latest(w, "broken"))["failure"] == "child_failed"
        invalid(lambda: Budget(tokens=-1))

    calls = []
    lookups = []
    prepared = []

    async def prepare(request):
        prepared.append(request)
        return {"secret": "private-step"}

    async def dispatch(request, key):
        calls.append(key)
        raise ConnectionError("provider accepted but response lost")

    async def reconcile(key):
        lookups.append(key)
        if len(lookups) == 1:
            raise OutcomeUnknown()
        return "private-provider-result"

    @task("reports", version="v1")
    async def reports(ctx, request):
        artifact = await ctx.step("prepare", prepare, request)
        assert artifact.pop("secret") == "private-step"
        await ctx.sleep("timer", 250)
        data = await ctx.wait_for_callback("report", timeout_ms=10000)
        assert data == 3
        await ctx.approval("publish", timeout_ms=10000)
        response = await ctx.effect("send", data, dispatch=dispatch, reconcile=reconcile)
        assert response == "private-provider-result"
        return {"ok": True}

    async with client(config) as (c, _):
        w = bind(reports, c, poll_ms=2000)
        caps = await c.get_capabilities()

        with patch.object(c, "get_capabilities", return_value=replace(caps, version="1.3.0")):
            await raises(RuntimeError, w.run_once())
        assert not await w.run_once()
        assert await w.submit("r", 1) == await w.submit("r", 1)
        await raises(ConflictError, w.submit("r", 2))
        assert await w.run_once()
        assert prepared == [1]
        await raises(ReplayError, w.verify_replay("r"))
        assert not await w.run_once()

    async with client(config) as (c, _):
        w = bind(reports, c, poll_ms=2000)
        assert await w.run_once(wait_ms=1000)
        assert not await w.run_once()
        await w.callback("r", "report", 3, event_id="delivery")
        assert await w.run_once(wait_ms=500)
        question = (await latest(w, "r"))["question_id"]
        await w.decide("r", "unrelated", True, event_id="wrong")
        assert await w.run_once(wait_ms=500)
        assert not calls
        assert (await latest(w, "r"))["question_id"] == question
        await w.decide("r", question, True, event_id="yes")
        assert await w.run_once(wait_ms=500)
        assert len(calls) == 1
        assert await w.effect_key("r") == calls[0]
        assert await w.effect_key("absent") is None
        await raises(ConflictError, w.cancel("r"))
        await raises(ConflictError, w.decide("r", question, False, event_id="late"))

    async with client(config) as (c, _):
        w = bind(reports, c, poll_ms=10)
        assert await w.run_once(wait_ms=3000)
        assert await w.run_once(wait_ms=500)
        assert lookups == calls * 2 and len(calls) == 1
        assert prepared == [1]
        assert not await w.run_once()
        history = [r.event for r in await c.history(w.status, "r")]
        assert "private-" not in json.dumps(history)
        assert history[-1]["status"] == "completed" and history[-1]["result"] == {"ok": True}
        assert sum(e["status"] == "waiting_for_approval" for e in history) == 1

        # Only the orchestrating function runs. Step, timer, control, and
        # provider operations must read the log without invoking callbacks.
        before = await w.store.read(w.prefix + "r")
        report = await w.verify_replay("r")
        assert report.matches and report.operations == (
            "prepare",
            "timer",
            "report",
            "publish",
            "send",
        )
        assert "private" not in repr(report)
        assert await w.store.read(w.prefix + "r") == before
        assert [r.event for r in await c.history(w.status, "r")] == history
        assert prepared == [1] and lookups == calls * 2 and len(calls) == 1
        await raises(ReplayError, w.verify_replay("missing"))
        await raises(ReplayError, bind(replace(reports, version="v2"), c).verify_replay("r"))

        await raises(ReplayError, bind(reports, c, group="another-group").verify_replay("r"))
        incomplete = json.loads(before)
        del incomplete["execution"]["steps"][-1]["result"]
        with patch.object(w.store, "read", return_value=json.dumps(incomplete)):
            await raises(ReplayError, w.verify_replay("r"))

        async def modified(ctx, request):
            if change == "skip":
                return {}
            if change == "swallow":
                await raises(ReplayError, ctx.step("unexpected", prepare, request))
            if change == "input":
                return await ctx.step("prepare", prepare, 99)
            result = await reports.handler(ctx, request)
            if change == "extra":
                await ctx.effect("extra", {}, dispatch=dispatch, reconcile=reconcile)
            return {**result, "changed": True}

        candidate = bind(replace(reports, handler=modified), c)
        for change in ("skip", "input", "extra", "swallow"):
            await raises(ReplayError, candidate.verify_replay("r"))
        change = "output"
        assert not (await candidate.verify_replay("r")).matches
        assert prepared == [1] and lookups == calls * 2 and len(calls) == 1

        @task("retry", version="1", retry=RetryPolicy(2, 200, 250))
        async def retry(ctx, request):
            await ctx.step("first", prepare, request)
            attempts.append(ctx.task_id)
            if request == "always" or len(attempts) == 1:
                raise RuntimeError("private error")
            return len(attempts)

        w = bind(retry, c)
        attempts = []
        await w.submit("success", "once")
        assert await w.run_once()
        # Control wakes must never shorten an application retry delay.
        await w.callback("success", "hint", None, event_id="early")
        assert await w.run_once(wait_ms=1000)
        assert len(attempts) == 1
        assert await w.run_once(wait_ms=1000)
        assert (await latest(w, "success"))["result"] == 2
        await w.submit("failure", "always")
        for _ in range(3):
            assert await w.run_once(wait_ms=1000)
        assert (await latest(w, "failure"))["failure"] == "retries_exhausted"
        assert len(attempts) == 5 and prepared == [1, "once", "always"]
        await w.submit("cancelled", 3)
        await w.cancel("cancelled")
        assert await w.run_once()
        assert (await latest(w, "cancelled"))["status"] == "cancelled"
        assert len(attempts) == 5

        @task("review", version="1")
        async def review(ctx, request):
            await ctx.approval("pay", timeout_ms=10000)
            raise AssertionError("denied approval accepted")

        w = bind(review, c)
        await w.submit("negative", {})
        assert await w.run_once()
        question = (await latest(w, "negative"))["question_id"]
        await raises(ValueError, w.decide("negative", question, 1, event_id="bad"))
        await w.decide("negative", question, True, event_id="yes")

        # A refusal arriving between the last read and the seal must win.
        seal = c.seal_feedback

        async def late(*args, **kwargs):
            await w.decide("negative", question, False, event_id="no")
            return await seal(*args, **kwargs)

        with patch.object(c, "seal_feedback", late):
            assert await w.run_once(wait_ms=500)
        assert await w.run_once(wait_ms=500)
        assert (await latest(w, "negative"))["failure"] == "rejected"

        @task("deadline", version="1", timeout_ms=350)
        async def deadline(ctx, request):
            if request == "sleep":
                await ctx.sleep("delay", 86400000)
            elif request == "effect":
                await ctx.effect("charge", 3, dispatch=dispatch, reconcile=reconcile)
            elif request == "callback":
                await ctx.wait_for_callback("ready", timeout_ms=40)
            else:
                await asyncio.sleep(5)

        w = bind(deadline, c)
        for kind in ["sleep", "callback", "handler", "effect"]:
            await w.submit(kind, kind)
            assert await w.run_once()
            if kind != "handler":
                assert await w.run_once(wait_ms=1000)
            expected = "outcome_unknown" if kind == "effect" else "timeout"
            assert (await latest(w, kind))["failure"] == expected

        @task("expired", version="1")
        async def expired(ctx, request):
            await ctx.approval("check", timeout_ms=200)

        w = bind(expired, c)
        await w.submit("late", 1)
        assert await w.run_once()
        question = (await latest(w, "late"))["question_id"]
        await asyncio.sleep(0.25)
        await w.decide("late", question, True, event_id="decision")
        assert await w.run_once(wait_ms=1000)
        assert (await latest(w, "late"))["failure"] == "timeout"

        @task("heartbeat", version="1")
        async def heartbeat(ctx, request):
            await asyncio.sleep(0.6)
            return True

        w = bind(heartbeat, c, lease_ms=300)
        await w.submit("renew", {})
        assert await w.run_once()
        assert (await latest(w, "renew"))["status"] == "completed"
        await w.submit("lost", {})
        with patch.object(c, "settle", side_effect=StaleLeaseError("lease lost")):
            await raises(StaleLeaseError, w.run_once())
        assert (await latest(w, "lost"))["status"] == "running"

        @task("drift", version="1")
        async def drift(ctx, request):
            if changed:
                await ctx.sleep("different", 10)
            await ctx.sleep("original", 10)

        w = bind(drift, c)
        changed = False
        await w.submit("change", {})
        assert await w.run_once()
        changed = True
        await raises(ReplayError, w.run_once(wait_ms=1000))

        @task("workers", version="1")
        async def workers(ctx, request):
            async def send(request, key):
                return "sent"

            result = await ctx.effect("publish", request, dispatch=send, reconcile=reconcile)
            if request == "double":
                await ctx.effect("other", request, dispatch=send, reconcile=reconcile)
            return result

        w = bind(workers, c)
        for name in ["one", "two"]:
            await w.submit(name, name)
        pool = asyncio.create_task(w.run_forever(concurrency=2))
        try:
            for name in ["one", "two"]:
                while (await c.latest(w.status, name)) is None or (await latest(w, name))[
                    "status"
                ] != "completed":
                    await asyncio.sleep(0.02)
                assert (await latest(w, name))["result"] == "sent"
        finally:
            pool.cancel()
            await raises(asyncio.CancelledError, pool)
        await w.submit("double", "double")
        await raises(ReplayError, w.run_once())
        invalid(lambda: bind(reports, c, lease_ms=0))

        @task("ledger", version="1")
        async def ledger(ctx, request):
            async def charge(amount, key):
                sent.append((amount, key))
                if amount < 0:
                    raise EffectRejected()
                return "charged"

            async def lookup(key):
                checked.append(key)
                return "confirmed"

            return await ctx.effect("charge", request, dispatch=charge, reconcile=lookup)

        w = bind(ledger, c, lease_ms=300)
        sent, checked = [], []
        reserve = w.store.reserve_effect

        async def lost_response(*args):
            await reserve(*args)
            raise StaleLeaseError("reservation reply lost")

        await w.submit("lost-reply", 10)
        with patch.object(w.store, "reserve_effect", lost_response):
            await raises(StaleLeaseError, w.run_once())
        assert await w.run_once(wait_ms=1500)
        assert not sent and checked == [await w.effect_key("lost-reply")]
        assert (await latest(w, "lost-reply"))["result"] == "confirmed"
        await w.submit("refusal", -1)
        assert await w.run_once()
        assert (await latest(w, "refusal"))["failure"] == "provider_rejected"

        async def cancel_first(*args):
            await w.cancel("race")
            await reserve(*args)

        await w.submit("race", 10)
        with patch.object(w.store, "reserve_effect", cancel_first):
            assert await w.run_once()
        assert (await latest(w, "race"))["status"] == "cancelled"
        assert len(sent) == 1

        # A committed response survives the loss of the worker before terminal
        # settlement. Neither dispatch nor provider lookup should run again.
        await w.submit("completed-effect", 25)
        with patch.object(w.store, "checkpoint_and_complete", side_effect=StaleLeaseError()):
            await raises(StaleLeaseError, w.run_once())
        assert await w.run_once(wait_ms=1500)
        assert (await latest(w, "completed-effect"))["result"] == "charged"
        assert [amount for amount, _ in sent] == [-1, 25] and len(checked) == 1

        @task("sequence", version="1")
        async def sequence(ctx, request):
            if request == "nested":

                async def nested():
                    await ctx.sleep("nested", 10)

                await ctx.step("outer", nested)
            if request == "child":
                await asyncio.create_task(ctx.sleep("child", 1))
            await ctx.step("one", prepare, request)
            await ctx.step("one", prepare, request)

        @task("sizes", version="1")
        async def sizes(ctx, request):
            async def large():
                return "x" * (901 * 1024)

            if request == "checkpoint":
                await ctx.step("large", large)
            return await large()

        w = bind(sizes, c)
        for kind in ("checkpoint", "result"):
            await w.submit(kind, kind)
            assert await w.run_once()
            assert (await latest(w, kind))["failure"] == f"{kind}_too_large"

        w = bind(sequence, c)
        for name in ("child", "nested", "duplicate"):
            await w.submit(name, name)
            await raises(ReplayError, w.run_once())
        await c.publish(w.work, {"task_id": "other", "event_id": "submit", "version": "old"})
        await raises(ReplayError, w.run_once())
        await w.submit("foreign", 1)
        assert await w.store.compare_and_set(w.prefix + "foreign", None, "{}")
        await raises(ReplayError, w.run_once())


async def main():
    invalid(lambda: task("a:b", version="1"))
    invalid(lambda: RetryPolicy(-1))
    invalid(lambda: RetryPolicy(initial_ms=0))
    assert [RetryPolicy(3, 10, 15).delay(i) for i in (1, 2, 3)] == [10, 15, 15]
    for mode in ("shared", "partitioned"):
        with tempfile.TemporaryDirectory() as directory:
            await asyncio.wait_for(exercise(Path(directory), mode), 45)
        print(f"PASS {mode} durable execution, restart, approval, retries and reconciliation")


if __name__ == "__main__":
    asyncio.run(main())
