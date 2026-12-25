"""Restartable async handlers backed by lease-fenced Bridge checkpoints."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import asdict, dataclass
from typing import Any

import grpc

from .client import (
    ConflictError,
    FeedbackPendingError,
    Lease,
    SettlementAction,
    SpooltailCheckpointStore,
    SpooltailClient,
    SpooltailError,
    StaleLeaseError,
)

Handler = Callable[["TaskContext", Any], Awaitable[Any]]
Dispatch = Callable[[Any, str], Awaitable[Any]]
Reconcile = Callable[[str], Awaitable[Any]]


def _encode(value: Any) -> str:
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _digest(*parts: Any) -> str:
    return hashlib.sha256(_encode(parts).encode()).hexdigest()


def _now() -> int:
    return time.time_ns() // 1_000_000


def _positive(value: int) -> None:
    if type(value) is not int or not 1 <= value <= 2**53:
        raise ValueError("expected a positive integer")


def _name(value: str) -> None:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value):
        raise ValueError("expected a service, deployment or operation name")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Task-wide application retry budget. Waits and provider polls are free."""

    retries: int = 3
    initial_ms: int = 1_000
    maximum_ms: int = 60_000

    def __post_init__(self) -> None:
        _positive(self.initial_ms)
        _positive(self.maximum_ms)
        if type(self.retries) is not int or self.retries < 0 or self.initial_ms > self.maximum_ms:
            raise ValueError("invalid retry policy")

    def delay(self, failure: int) -> int:
        return min(self.maximum_ms, self.initial_ms << min(53, failure - 1))


class ReplayError(SpooltailError):
    """The worker definition cannot replay the recorded operation sequence."""


class OutcomeUnknown(Exception):
    """A provider lookup cannot confirm the outcome yet. Repeat the lookup."""


class EffectRejected(Exception):
    """The provider definitively refused the operation without performing it."""


class _Pause(BaseException):
    """Unwind the handler without letting an application retry catch the wait."""

    def __init__(self, until: int):
        self.until = until


class _Stop(BaseException):
    def __init__(self, reason: str):
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Budget:
    """Per-execution limits. Charge tokens and micro-units before spending them."""

    tokens: int | None = None
    cost_micros: int | None = None
    children: int | None = None

    def __post_init__(self) -> None:
        for limit in (self.tokens, self.cost_micros, self.children):
            if limit is not None and (type(limit) is not int or limit < 0):
                raise ValueError("budget values must be nonnegative integers")


@dataclass(frozen=True, slots=True)
class Task:
    service: str
    version: str
    handler: Handler
    retry: RetryPolicy
    timeout_ms: int
    budget: Budget = Budget()

    def bind(
        self,
        client: SpooltailClient,
        *,
        namespace: str,
        token: str,
        deployment: str,
        group: str = "workers",
        lease_ms: int = 30_000,
        poll_ms: int = 5_000,
    ) -> TaskWorker:
        """Bind a service to a caller-owned TLS client and private checkpoint namespace."""
        return TaskWorker(self, client, namespace, token, deployment, group, lease_ms, poll_ms)


def task(
    service: str,
    *,
    version: str,
    retry: RetryPolicy = RetryPolicy(),
    timeout_ms: int = 86_400_000,
    budget: Budget = Budget(),
) -> Callable[[Handler], Task]:
    """Define one versioned handler per service. Time starts on the first claim."""
    _name(service)
    _name(version)
    _positive(timeout_ms)
    return lambda fn: Task(service, version, fn, retry, timeout_ms, budget)


@dataclass(frozen=True, slots=True)
class ReplayReport:
    """Comparison only. Recorded private values stay out of the report."""

    task_id: str
    operations: tuple[str, ...]
    matches: bool


class TaskWorker:
    """One service binding shared by producers and workers on the same event loop."""

    def __init__(
        self,
        definition: Task,
        client: SpooltailClient,
        namespace: str,
        token: str,
        deployment: str,
        group: str,
        lease_ms: int,
        poll_ms: int,
    ):
        _name(deployment)
        _positive(poll_ms)
        if type(lease_ms) is not int or not 100 <= lease_ms <= 3_600_000:
            raise ValueError("lease_ms must be in 100..3600000")
        self.definition = definition
        self.client = client
        self.store = SpooltailCheckpointStore(client, namespace=namespace, token=token)
        self.namespace = namespace
        self.prefix = f"relayna:bridge:{deployment}:{definition.service}:"
        self.group = group
        self.lease_ms = lease_ms
        self.poll_ms = poll_ms
        self.work = f"{definition.service}.tasks"
        self.status = f"{definition.service}.status"
        self.feedback = f"{definition.service}.feedback"
        self.cancellations = f"{definition.service}.cancel"
        self._checked = False

    async def submit(self, task_id: str, request: Any) -> int:
        """One stable submission per task ID, including across ambiguous replies."""
        return await self.client.publish(
            self.work,
            {
                "task_id": task_id,
                "event_id": "submit",
                "version": self.definition.version,
                "request": request,
            },
        )

    async def verify_replay(self, task_id: str) -> ReplayReport:
        """Check deterministic orchestration against a completed execution.

        Only run trusted handlers whose I/O is inside context operations. Python
        code outside these operations runs normally. This is not a sandbox.
        """
        raw = await self.store.read(self.prefix + task_id)
        state = json.loads(raw) if raw else {}
        log = state.get("execution") if isinstance(state, dict) else None
        if (
            not isinstance(log, dict)
            or state.get("state") != "completed"
            or type(state.get("revision")) is not int
            or state.get("operation_version") != self.definition.version
            or not isinstance(log.get("steps"), list)
            or any(not isinstance(step, dict) or "result" not in step for step in log["steps"])
        ):
            raise ReplayError("a retained completed execution is required")
        work = await self.client.latest(self.work, task_id)
        terminal = await self.client.latest(self.status, task_id)
        if (
            work is None
            or work.event.get("event_id") != "submit"
            or "request" not in work.event
            or work.event.get("version") != self.definition.version
            or log.get("binding") != _digest(work.event, work.offset, self.group)
            or terminal is None
            or terminal.event.get("status") != "completed"
            or terminal.event.get("event_id") != f"run-{state['revision']}"
            or "result" not in terminal.event
        ):
            raise ReplayError("work or terminal status no longer matches the checkpoint")
        ctx = _ReplayContext(task_id, log["steps"])
        result = await self.definition.handler(ctx, work.event["request"])
        if ctx.consumed != len(log["steps"]) or ctx.invalid:
            raise ReplayError("handler did not replay the recorded operations")
        return ReplayReport(
            task_id,
            tuple(step["name"] for step in log["steps"]),
            _encode(result) == _encode(terminal.event["result"]),
        )

    async def effect_key(self, task_id: str) -> str | None:
        """Look up the original provider key for an operator's status inquiry."""
        raw = await self.store.read(self.prefix + task_id)
        return json.loads(raw).get("request_key") if raw else None

    async def cancel(self, task_id: str) -> int:
        return await self.client.request_cancellation(
            self.work, task_id, status_topic=self.status, cancel_topic=self.cancellations
        )

    async def decide(self, task_id: str, question_id: str, approved: bool, *, event_id: str) -> int:
        """Publish an authenticated user's decision using a stable interaction ID."""
        if type(approved) is not bool:
            raise ValueError("approved must be a boolean")
        return await self.client.publish(
            self.feedback,
            {
                "task_id": task_id,
                "event_id": event_id,
                "payload": {
                    "action": "approve",
                    "question_id": question_id,
                    "interaction_id": event_id,
                    "expected_revision": 0,
                    "input": {"approved": approved},
                },
            },
        )

    async def callback(self, task_id: str, name: str, value: Any, *, event_id: str) -> int:
        """Deliver a validated callback before the task's approval seal."""
        _name(name)
        return await self.client.publish(
            self.feedback,
            {
                "task_id": task_id,
                "event_id": event_id,
                "payload": {"action": "callback", "name": name, "input": value},
            },
        )

    async def run_forever(self, *, concurrency: int = 1) -> None:
        """Long poll with bounded concurrency. Cancel this coroutine to stop."""
        _positive(concurrency)

        async def loop() -> None:
            while True:
                try:
                    await self.run_once(wait_ms=30_000)
                except StaleLeaseError:
                    # A replacement owns the work. Keep serving other claims.
                    continue
                except grpc.aio.AioRpcError as error:
                    if error.code() not in (
                        grpc.StatusCode.UNAVAILABLE,
                        grpc.StatusCode.DEADLINE_EXCEEDED,
                    ):
                        raise
                    await asyncio.sleep(1)

        async with asyncio.TaskGroup() as pool:
            for _ in range(concurrency):
                pool.create_task(loop())

    async def run_once(self, *, wait_ms: int = 0) -> bool:
        """Handle at most one claim. True includes deferred and terminal attempts."""
        if not self._checked:
            caps = await self.client.get_capabilities()
            if not (
                caps.atomic_checkpoints
                and caps.effect_reservations
                and tuple(map(int, caps.version.split(".")[:2])) >= (1, 4)
            ):
                raise RuntimeError("durable tasks require Spooltail 1.4+ with private checkpoints")
            self._checked = True
        lease = await self.client.claim(
            self.work, self.group, lease_ms=self.lease_ms, wait_ms=wait_ms
        )
        if lease is None:
            return False
        ctx = TaskContext(self, lease)
        # Only the handler runs concurrently. Stop renewing before settlement.
        attempt = asyncio.create_task(ctx._run())
        try:
            interval = self.lease_ms / 3000
            while not attempt.done():
                done, _ = await asyncio.wait([attempt], timeout=interval)
                if done:
                    break
                async with asyncio.timeout(interval):
                    await self.client.settle(lease, SettlementAction.RENEW, delay_ms=self.lease_ms)
            await attempt
        finally:
            if not attempt.done():
                attempt.cancel()
                await asyncio.gather(attempt, return_exceptions=True)
        await ctx._settle()
        return True


class TaskContext:
    """A single attempt. Await named operations sequentially in replay order."""

    def __init__(self, worker: TaskWorker, lease: Lease):
        self._worker = worker
        self._lease = lease
        self.task_id = lease.record.event["task_id"]
        self._key = worker.prefix + self.task_id
        self._index = 0
        self._calling = False
        self._until: int | None = None
        self._terminal: dict[str, Any] = {}
        self._raw: str | None = None
        self._state: dict[str, Any] = {}

    async def _run(self) -> None:
        self._owner = asyncio.current_task()
        w = self._worker
        event = self._lease.record.event
        if event.get("version") != w.definition.version or event.get("event_id") != "submit":
            raise ReplayError("work does not match the task definition")
        binding = _digest(event, self._lease.record.offset, self._lease.group)
        self._raw = await w.store.read(self._key)
        if self._raw is None:
            self._state = {
                "version": "1",
                "operation_version": w.definition.version,
                "revision": 0,
                "state": "ready",
                "deadline_ms": _now() + w.definition.timeout_ms,
                "execution": {
                    "binding": binding,
                    "steps": [],
                    "failures": 0,
                    "budget": asdict(w.definition.budget),
                },
            }
            await self._publish("running")
        else:
            self._state = json.loads(self._raw)
        self._log = self._state.get("execution", {})
        if self._log.get("binding") != binding:
            raise ReplayError("checkpoint belongs to another execution")
        self._steps = self._log["steps"]
        self._log.setdefault("budget", asdict(w.definition.budget))
        if "unwind" in self._log:
            await self._unwind()
            return
        try:
            await self._check()
            if self._log.get("retry_at", 0) > _now():
                raise _Pause(self._log["retry_at"])
            async with asyncio.timeout((self._state["deadline_ms"] - _now()) / 1000):
                result = await w.definition.handler(self, event["request"])
            if self._index != len(self._steps) or any("result" not in s for s in self._steps):
                raise ReplayError("handler skipped recorded operations")
            await self._check()
            encoded = _encode(result)
            if len(encoded) > 900 * 1024:
                raise _Stop("result_too_large")
            self._terminal = {"status": "completed", "result": json.loads(encoded)}
        except _Pause as pause:
            self._until = pause.until
        except _Stop as stop:
            self._fail(stop.reason)
        except (SpooltailError, grpc.RpcError):
            # A lost broker reply may have committed. Never turn it into an
            # application failure or continue dispatching on the old lease.
            raise
        except Exception:  # noqa: BLE001 - apply the task policy to application errors
            policy = w.definition.retry
            self._log["failures"] += 1
            if _now() >= self._state["deadline_ms"]:
                self._fail("timeout")
            elif self._log["failures"] > policy.retries:
                self._fail("retries_exhausted")
            else:
                self._until = _now() + policy.delay(self._log["failures"])
                self._log["retry_at"] = self._until

        if (
            self._terminal.get("failure")
            and self._log.get("undo")
            and self._terminal["failure"] != "outcome_unknown"
        ):
            # Never return to forward execution after choosing to compensate.
            self._log["unwind"] = self._terminal
            await self._publish("compensating")
            await self._unwind()

    async def _unwind(self) -> None:
        undo = self._log["undo"]
        while undo:
            job = undo[-1]
            event = await self._child_status(job, sent=job.get("sent", False))
            job["sent"] = True
            if event is None:
                self._until = _now() + self._worker.poll_ms
                return
            if event["status"] != "completed":
                self._fail("compensation_failed")
                return
            undo.pop()
            await self._publish("compensating", operation=job["name"], child_id=job["id"])
        self._terminal = self._log["unwind"]

    async def _check(self) -> None:
        if _now() >= self._state["deadline_ms"]:
            raise _Stop("timeout")
        if await self._worker.client.latest(self._worker.cancellations, self.task_id):
            raise _Stop("cancelled")

    def _fail(self, reason: str) -> None:
        if self._state["state"] == "reserved":
            reason = "outcome_unknown"
        self._terminal = {
            "status": "cancelled" if reason == "cancelled" else "failed",
            "failure": reason,
        }

    def _event(self, **fields: Any) -> dict[str, Any]:
        return {"task_id": self.task_id, "event_id": f"run-{self._state['revision']}", **fields}

    async def _publish(self, status: str, **fields: Any) -> None:
        self._state["revision"] += 1
        value = _encode(self._state)
        # Leave room below the broker's 900 KiB limit for cursor updates,
        # retry metadata and terminal settlement. JSON is ASCII escaped.
        if len(value) > 880 * 1024 and self._raw is not None:
            self._state = json.loads(self._raw)
            raise _Stop("checkpoint_too_large")
        await self._worker.store.checkpoint_and_publish(
            self._lease,
            self._key,
            self._raw,
            value,
            status_topic=self._worker.status,
            event=self._event(status=status, **fields),
        )
        self._raw = value

    async def _settle(self) -> None:
        state = self._state
        state["revision"] += 1
        if self._until is not None:
            wake = self._until if "unwind" in self._log else min(self._until, state["deadline_ms"])
            remaining = wake - _now()
            await self._worker.store.checkpoint_and_defer(
                self._lease,
                self._key,
                self._raw,
                _encode(state),
                delay_ms=max(1, min(3_600_000, remaining)),
            )
            return
        state["state"] = self._terminal["status"]
        state["failure"] = self._terminal.get("failure")
        await self._worker.store.checkpoint_and_complete(
            self._lease,
            self._key,
            self._raw,
            _encode(state),
            status_topic=self._worker.status,
            event=self._event(**self._terminal),
            finalization_id=state.get("seal"),
        )

    async def _enter(self, name: str, kind: str, inputs: Any, **initial: Any) -> dict[str, Any]:
        if self._calling or asyncio.current_task() is not self._owner:
            raise ReplayError("operations must run in the handler task")
        _name(name)
        signature = _digest(kind, name, inputs)
        index = self._index
        self._index += 1
        if index < len(self._steps):
            entry = self._steps[index]
            if signature != entry["signature"]:
                raise ReplayError("operation order, name or input changed")
            return entry
        if any(s["name"] == name for s in self._steps):
            raise ReplayError("operation names must be unique")
        await self._check()
        entry = {"name": name, "signature": signature, **initial}
        self._steps.append(entry)
        return entry

    async def _save(self, entry: dict[str, Any], result: Any) -> None:
        entry["result"] = json.loads(_encode(result))
        await self._publish("running", operation=entry["name"])

    async def step(
        self, name: str, fn: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any
    ) -> Any:
        """Cache the JSON result. Uncommitted calls must be safe to repeat."""
        entry = await self._enter(name, "step", [args, kwargs])
        if "result" not in entry:
            self._calling = True
            try:
                result = await fn(*args, **kwargs)
            finally:
                self._calling = False
            await self._save(entry, result)
        return json.loads(_encode(entry["result"]))

    def _charge(self, **amounts: int) -> None:
        usage = self._log.setdefault("usage", {})
        updated = {k: usage.get(k, 0) + n for k, n in amounts.items()}
        for key, total in updated.items():
            limit = self._log["budget"][key]
            if limit is not None and total > limit:
                raise _Stop("budget_exceeded")
        usage.update(updated)

    async def charge(self, name: str, *, tokens: int = 0, cost_micros: int = 0) -> None:
        """Reserve a named amount once, before the corresponding external operation."""
        if any(type(n) is not int or n < 0 for n in (tokens, cost_micros)):
            raise ValueError("charges must be nonnegative integers")
        entry = await self._enter(name, "charge", [tokens, cost_micros])
        if "result" not in entry:
            self._charge(tokens=tokens, cost_micros=cost_micros)
            await self._save(entry, None)

    async def stream(self, name: str, chunk: Any) -> None:
        """Append one public status chunk atomically with its replay marker."""
        entry = await self._enter(name, "stream", chunk)
        if "result" not in entry:
            entry["result"] = None
            await self._publish("streaming", operation=name, chunk=chunk)

    def _job(self, name: str, child: Task, index: int, request: Any) -> dict[str, Any]:
        key = _digest(self._worker.namespace, self._key, self._log["binding"], name, index)
        return {
            "id": "child-" + key,
            "name": name,
            "service": child.service,
            "version": child.version,
            "request": request,
        }

    async def _child_status(
        self, job: dict[str, Any], *, sent: bool = False
    ) -> dict[str, Any] | None:
        client = self._worker.client
        service = job["service"]
        task_id = job["id"]
        # Resend the exact durable intent after an ambiguous publish or a restart.
        if not sent:
            await client.publish(
                service + ".tasks",
                {
                    "task_id": task_id,
                    "event_id": "submit",
                    "version": job["version"],
                    "request": job["request"],
                    "parent_id": self.task_id,
                    "parent_service": self._worker.definition.service,
                    "operation": job["name"],
                },
            )
        row = await client.latest(service + ".status", task_id)
        if row and row.event.get("status") in ("failed", "cancelled", "completed"):
            return row.event
        return None

    async def child(self, name: str, child: Task, request: Any) -> Any:
        """Wait for one independently leased child."""
        return (await self.fan_out(name, child, [request]))[0]

    async def fan_out(self, name: str, child: Task, requests: list[Any]) -> list[Any]:
        """Dispatch a bounded batch and join in input order without holding a lease."""
        if not isinstance(requests, list) or not 1 <= len(requests) <= 128:
            raise ValueError("expected 1..128 child requests")
        entry = await self._enter(name, "children", [child.service, child.version, requests])
        if "result" not in entry:
            jobs = [self._job(name, child, i, request) for i, request in enumerate(requests)]
            if "ids" not in entry:
                self._charge(children=len(jobs))
                entry["ids"] = [job["id"] for job in jobs]
                await self._publish("waiting_for_children", operation=name, child_ids=entry["ids"])
            events = [await self._child_status(job, sent=entry.get("sent", False)) for job in jobs]
            entry["sent"] = True
            if None in events:
                raise _Pause(_now() + self._worker.poll_ms)
            if any(e["status"] != "completed" for e in events):
                raise _Stop("child_failed")
            await self._save(entry, [e["result"] for e in events])
        return json.loads(_encode(entry["result"]))

    async def compensate(self, name: str, child: Task, request: Any) -> None:
        """Register an independent recovery task, run in reverse registration order."""
        entry = await self._enter(name, "compensate", [child.service, child.version, request])
        if "result" not in entry:
            self._charge(children=1)
            job = self._job(name, child, 0, json.loads(_encode(request)))
            self._log.setdefault("undo", []).append(job)
            await self._save(entry, None)

    async def sleep(self, name: str, delay_ms: int) -> None:
        """Release the lease until the original wall-clock deadline."""
        _positive(delay_ms)
        entry = await self._enter(name, "sleep", delay_ms, until=_now() + delay_ms)
        if "result" not in entry:
            if entry["until"] > _now():
                raise _Pause(entry["until"])
            await self._save(entry, None)

    async def _feedback(self, entry: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        while page := await self._worker.client.history(
            self._worker.feedback, self.task_id, after=entry.get("cursor")
        ):
            for record in page:
                entry["cursor"] = record.event["event_id"]
                payload = record.event.get("payload")
                if isinstance(payload, dict):
                    yield payload

    def _wait(self, entry: dict[str, Any]) -> None:
        if _now() >= entry["until"]:
            raise _Stop("timeout")
        raise _Pause(min(entry["until"], _now() + self._worker.poll_ms))

    async def wait_for_callback(self, name: str, *, timeout_ms: int) -> Any:
        """Read the first matching callback, including one received before this wait."""
        _positive(timeout_ms)
        entry = await self._enter(name, "callback", timeout_ms, until=_now() + timeout_ms)
        if "result" not in entry:
            if self._state.get("seal"):
                raise ReplayError("callbacks must precede the approval seal")
            if _now() >= entry["until"]:
                raise _Stop("timeout")
            async for command in self._feedback(entry):
                if (
                    command.get("action") == "callback"
                    and command.get("name") == name
                    and "input" in command
                ):
                    await self._save(entry, command["input"])
                    break
            else:
                self._wait(entry)
        return json.loads(_encode(entry["result"]))

    async def approval(self, name: str, *, timeout_ms: int) -> None:
        """Require affirmative feedback and seal its full prefix before continuing."""
        _positive(timeout_ms)
        entry = await self._enter(name, "approval", timeout_ms, until=_now() + timeout_ms)
        if "result" in entry:
            return
        state = self._state
        if "question" not in entry:
            if "question_id" in state or "request_key" in state:
                raise ReplayError("one approval is supported before the effect")
            entry["question"] = uuid.uuid4().hex
            state.update(state="pending", question_id=entry["question"], announced=True)
            await self._publish(
                "waiting_for_approval", operation=name, question_id=entry["question"]
            )
        async for command in self._feedback(entry):
            if (
                command.get("action") == "approve"
                and command.get("question_id") == entry["question"]
                and type(command.get("expected_revision")) is int
                and command["expected_revision"] == 0
                and isinstance(command.get("input"), dict)
            ):
                decision = command["input"].get("approved")
                if decision is False:
                    raise _Stop("rejected")
                if decision is True and command.get("interaction_id") == entry["cursor"]:
                    entry["approved"] = entry["cursor"]
        if "approved" not in entry:
            self._wait(entry)
        if _now() >= entry["until"]:
            raise _Stop("timeout")
        w = self._worker
        try:
            seal = await w.client.seal_feedback(
                self._lease, w.status, w.feedback, after=entry["cursor"]
            )
        except FeedbackPendingError:
            # Another response arrived between reading the tail and sealing it.
            raise _Pause(_now() + 1) from None
        state.update(
            state="ready",
            decision=True,
            decision_id=entry["approved"],
            cursor=entry["cursor"],
            seal=seal,
        )
        await self._save(entry, True)

    async def effect(
        self, name: str, request: Any, *, dispatch: Dispatch, reconcile: Reconcile
    ) -> Any:
        """Reserve one dispatch. After ambiguity only call reconcile with the original key.

        Call dispatch(request, key) once and reconcile(key) after ambiguity.
        Raise OutcomeUnknown while lookup is inconclusive, or EffectRejected
        only when the provider confirms that no effect occurred.
        """
        entry = await self._enter(name, "effect", request)
        if "result" not in entry:
            state = self._state
            w = self._worker
            if "request_key" not in state:
                entry["effect"] = True
                state.update(
                    state="pending",
                    fingerprint=entry["signature"],
                    request_key=_digest(w.namespace, self._key, w.definition.version, name),
                )
                # A pending v1 effect carries the decision but the seal is
                # supplied only at reservation. Keep it for crash recovery.
                if "seal" in state:
                    self._log["seal"] = state.pop("seal")
                await self._publish("pending", operation=name)
            if not entry.get("effect") or state["fingerprint"] != entry["signature"]:
                raise ReplayError("only one effect is supported per task")
            if state["state"] == "pending":
                reserved = dict(
                    state,
                    state="reserved",
                    revision=state["revision"] + 1,
                    seal=self._log.get("seal"),
                )
                raw = _encode(reserved)
                try:
                    await w.store.reserve_effect(self._lease, self._key, self._raw, raw)
                except StaleLeaseError:
                    raise
                except ConflictError:
                    await self._check()  # cancellation or deadline won the race
                    raise
                self._raw = raw
                self._state = state = reserved
                send = True
            else:
                send = False
            self._calling = True
            try:
                key = state["request_key"]
                result = await dispatch(request, key) if send else await reconcile(key)
                result = json.loads(_encode(result))
            except EffectRejected:
                state["state"] = "failed"
                raise _Stop("provider_rejected") from None
            except ReplayError:
                raise
            except Exception:  # noqa: BLE001 - all other provider errors are ambiguous
                # Even a local timeout may follow a successful external write.
                # Persist the reservation and release the worker between lookups.
                raise _Pause(_now() + w.poll_ms) from None
            finally:
                self._calling = False
            state["state"] = "ready"
            await self._save(entry, result)
        return json.loads(_encode(entry["result"]))


class _ReplayContext(TaskContext):
    """Only return recorded results. Never attach a worker, lease or transport."""

    def __init__(self, task_id: str, steps: list[dict[str, Any]]):
        self.task_id = task_id
        self._owner = asyncio.current_task()
        self._steps = steps
        self.consumed = 0
        self.invalid = False

    async def _enter(self, name: str, kind: str, inputs: Any, **initial: Any) -> dict[str, Any]:
        # All context operations short-circuit on a recorded result. A missing
        # result must fail here, before any live-operation fallback can run.
        if self.invalid:
            raise ReplayError("replay already diverged")
        self.invalid = True
        if asyncio.current_task() is not self._owner or self.consumed >= len(self._steps):
            raise ReplayError("unrecorded operation")
        entry = self._steps[self.consumed]
        if (
            entry.get("name") != name
            or entry.get("signature") != _digest(kind, name, inputs)
            or "result" not in entry
        ):
            raise ReplayError("missing result or changed operation")
        self.consumed += 1
        self.invalid = False
        return entry
