"""Async Python API for the Spooltail v1 service."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import grpc

from ._wire import spooltail_pb2 as wire
from ._wire.spooltail_pb2_grpc import SpooltailStub
from .replay import NumericBatch, NumericRow, Record, replay_records


class SpooltailError(Exception):
    """A broker response that the SDK handles explicitly."""


class ConflictError(SpooltailError):
    """An event ID, lease, or checkpoint conflicted with broker state."""


class StaleLeaseError(ConflictError):
    """The broker has no active lease matching this operation."""


class FeedbackPendingError(ConflictError):
    """Resolve newer feedback before trying to seal the task again."""


class CursorGapError(SpooltailError):
    """The requested resume cursor is unavailable."""

    def __init__(self, after: str | None, earliest_event_id: str | None) -> None:
        super().__init__(
            f"Cursor {after!r} unavailable (earliest: {earliest_event_id!r})"
        )
        self.after = after
        self.earliest_event_id = earliest_event_id


class SubscriptionError(SpooltailError):
    """The broker ended a subscription with an error delivery."""


@dataclass(frozen=True, slots=True)
class StreamAssignment:
    partition: int
    member_epoch: int
    assignment_epoch: int


@dataclass(frozen=True, slots=True)
class StreamMembership:
    member_epoch: int
    lease_until_ms: int
    assignments: tuple[StreamAssignment, ...]


@dataclass(frozen=True, slots=True)
class StreamBatch:
    topic: str
    group: str
    after: int
    records: tuple[Record, ...]
    partition: int | None = None
    assignment: StreamAssignment | None = None


@dataclass(frozen=True, slots=True)
class ReplayBatch:
    topic: str
    after: int
    records: tuple[Record, ...]


@dataclass(frozen=True, slots=True)
class Lease:
    topic: str
    group: str
    record: Record
    generation: int
    lease_until_ms: int
    partition: int = 0
    deferrals: int = 0


@dataclass(frozen=True, slots=True)
class DeadLetterSummary:
    offset: int
    task_id: str
    event_id: str
    generation: int
    partition: int = 0
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class DeadLetter:
    record: Record
    generation: int
    partition: int = 0
    reason: str | None = None


class SettlementAction(IntEnum):
    ACK = wire.SETTLEMENT_ACTION_ACK
    RENEW = wire.SETTLEMENT_ACTION_RENEW
    RETRY = wire.SETTLEMENT_ACTION_RETRY
    DEAD_LETTER = wire.SETTLEMENT_ACTION_DEAD_LETTER
    DEFER = wire.SETTLEMENT_ACTION_DEFER


@dataclass(frozen=True, slots=True)
class Delivery:
    kind: str
    event_id: str | None
    data: dict[str, Any]


@dataclass(frozen=True, slots=True)
class BrokerStats:
    payload_reads: int
    recovered_frames: int
    free_bytes: int = 0
    disk_reserve_bytes: int = 0
    raw_journal_bytes: int = 0
    packed_journal_bytes: int = 0
    archive_pending_records: int = 0
    retired_segments: int = 0
    packing_space_pauses: int = 0
    disk_limit_bytes: int = 0
    admission_available_bytes: int = 0
    coordinator_reusable_bytes: int = 0


@dataclass(frozen=True, slots=True)
class WorkStats:
    queue_depth: int
    ready: int
    leased: int
    delayed: int
    dead_lettered: int
    expired_leases: int
    oldest_ready_age_ms: int | None
    expired_lease_redeliveries_total: int
    retries_total: int
    retries_per_minute: int


@dataclass(frozen=True, slots=True)
class StreamLag:
    checkpoint: int
    latest_offset: int | None
    lag: int
    retention_gap: bool


def _publish(
    topic: str, event: Mapping[str, Any], *, owner_service: str | None = None
) -> wire.Publish:
    data = json.dumps(
        dict(event), ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")
    return wire.Publish(topic=topic, event_json=data, owner_service=owner_service)


def _object(data: bytes) -> dict[str, Any]:
    value = json.loads(data)
    if not isinstance(value, dict):
        raise SpooltailError("Expected a JSON object from the broker")
    return value


def _record(message: wire.Record) -> Record:
    return Record(message.offset, _object(message.event_json), message.partition)


def _task(topic: str, task_id: str, after: str | None = None) -> wire.Task:
    request = wire.Task(topic=topic, task_id=task_id)
    if after is not None:
        request.after = after
    return request


def _membership(response: wire.StreamMembership) -> StreamMembership:
    return StreamMembership(
        response.member_epoch,
        response.lease_until_ms,
        tuple(
            StreamAssignment(entry.partition, response.member_epoch, entry.assignment_epoch)
            for entry in response.assignments
        ),
    )


def _stream_scope(
    partition: int | None, assignment: StreamAssignment | None
) -> tuple[int | None, wire.StreamOwnership | None]:
    if assignment is None:
        return partition, None
    if partition is not None and partition != assignment.partition:
        raise ValueError("partition does not match the stream assignment")
    return assignment.partition, wire.StreamOwnership(
        member_epoch=assignment.member_epoch, assignment_epoch=assignment.assignment_epoch
    )


@contextmanager
def _translate_cursor_gap(after: str | None) -> Iterator[None]:
    try:
        yield
    except grpc.aio.AioRpcError as error:
        if error.code() != grpc.StatusCode.FAILED_PRECONDITION:
            raise
        metadata = dict(error.trailing_metadata() or ())
        earliest = metadata.get("spooltail-earliest-event-id-bin")
        raise CursorGapError(
            after, earliest.decode("utf-8") if earliest is not None else None
        ) from error


@contextmanager
def _translate_conflict(stale_detail: str | None = None, *, cursor: str | None = None) -> Iterator[None]:
    try:
        yield
    except grpc.aio.AioRpcError as error:
        if error.code() != grpc.StatusCode.FAILED_PRECONDITION:
            raise
        detail = error.details()
        metadata = dict(error.trailing_metadata() or ())
        conflict = metadata.get("spooltail-conflict")
        # Older brokers have no stale-lease metadata. Only fall back to their
        # exact message for lease operations and never override a typed reason.
        if conflict == "stale-lease" or (
            conflict is None and stale_detail is not None and detail == stale_detail
        ):
            raise StaleLeaseError(detail) from error
        if conflict == "feedback-pending":
            raise FeedbackPendingError(detail) from error
        if conflict == "cursor-gap":
            earliest = metadata.get("spooltail-earliest-event-id-bin")
            raise CursorGapError(cursor, earliest.decode("utf-8") if earliest is not None else None) from error
        raise ConflictError(detail) from error


@dataclass(frozen=True, slots=True)
class BrokerCapabilities:
    version: str
    counted_deferral: bool
    deferred_wakes: bool
    private_checkpoints: bool
    fenced_progress: bool
    atomic_checkpoints: bool = False
    effect_reservations: bool = False
    bridge_profiles: bool = False
    webhook_wakes: bool = False


class SpooltailClient:
    """A reusable gRPC client. Create and use it on the same asyncio loop."""

    def __init__(
        self,
        target: str,
        *,
        tls: bool = True,
        root_certificates: bytes | None = None,
        broker_token: str | None = None,
        timeout: float = 5.0,
    ) -> None:
        """Connect to a gRPC target such as localhost:7443.

        TLS uses the default trust roots unless given PEM-encoded roots.
        broker_token authenticates the channel independently of checkpoint keys.
        The timeout in seconds applies to unary RPCs.
        """
        if not tls and root_certificates is not None:
            raise ValueError("root_certificates requires TLS")
        # Relayna 1.19 constructs the service client internally. Never send
        # ambient credentials to a different target, including another tenant.
        token_file = os.environ.get("SPOOLTAIL_WORKER_TOKEN_FILE")
        if broker_token is None and token_file is not None:
            if not target or target != os.environ.get("SPOOLTAIL_TARGET"):
                raise ValueError("worker token requires the configured SPOOLTAIL_TARGET")
            broker_token = Path(token_file).read_text(encoding="utf-8").rstrip("\r\n")
        if broker_token is not None and (
            not tls
            or not 32 <= len(broker_token) <= 256
            or not all("!" <= ch <= "~" for ch in broker_token)
        ):
            raise ValueError("broker_token requires TLS and 32..256 visible ASCII bytes")
        options = (
            # Match the broker's limit for an encoded history page.
            ("grpc.max_receive_message_length", 70 * 1024 * 1024),
            ("grpc.enable_retries", 0),
        )
        if tls:
            credentials = grpc.ssl_channel_credentials(
                root_certificates=root_certificates
            )
            if broker_token is not None:
                auth = grpc.metadata_call_credentials(
                    lambda _, callback: callback((("x-spooltail-token", broker_token),), None)
                )
                credentials = grpc.composite_channel_credentials(credentials, auth)
            self._channel = grpc.aio.secure_channel(
                target, credentials, options=options
            )
        else:
            self._channel = grpc.aio.insecure_channel(target, options=options)
        self._tls = tls
        self._stub = SpooltailStub(self._channel)
        self._timeout = timeout
        self._legacy_replay = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the channel and cancel outstanding calls."""
        await self._channel.close()

    async def ping(self) -> None:
        """Check that the broker can serve requests."""
        await self._stub.Ping(wire.Empty(), timeout=self._timeout)

    async def get_capabilities(self) -> BrokerCapabilities:
        """Discover broker features. Older servers return gRPC UNIMPLEMENTED."""
        reply = await self._stub.GetCapabilities(wire.Empty(), timeout=self._timeout)
        return BrokerCapabilities(
            reply.version,
            reply.counted_deferral,
            reply.deferred_wakes,
            reply.private_checkpoints,
            reply.fenced_progress,
            reply.atomic_checkpoints,
            reply.effect_reservations,
            reply.bridge_profiles,
            reply.webhook_wakes,
        )

    async def publish_progress(
        self, lease: Lease, status_topic: str, event: Mapping[str, Any]
    ) -> int:
        """Append a nonterminal status only while this lease owns its task."""
        request = wire.ProgressRequest(
            topic=lease.topic,
            group=lease.group,
            offset=lease.record.offset,
            generation=lease.generation,
            status=_publish(status_topic, event),
        )
        with _translate_conflict():
            response = await self._stub.PublishProgress(request, timeout=self._timeout)
        return response.offset

    async def publish(
        self, topic: str, event: Mapping[str, Any], *, owner_service: str | None = None
    ) -> int:
        """Append an event, optionally selecting the owner service for a new task."""
        with _translate_conflict():
            response = await self._stub.Append(
                _publish(topic, event, owner_service=owner_service),
                timeout=self._timeout,
            )
        return response.offset

    async def latest(self, topic: str, task_id: str) -> Record | None:
        """Return the latest retained event for a task, if present."""
        try:
            response = await self._stub.Latest(
                _task(topic, task_id), timeout=self._timeout
            )
        except grpc.aio.AioRpcError as error:
            if error.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise
        return _record(response)

    async def history(
        self, topic: str, task_id: str, *, after: str | None = None
    ) -> list[Record]:
        """Return one page of retained records after the exclusive event ID."""
        with _translate_cursor_gap(after):
            response = await self._stub.History(
                _task(topic, task_id, after), timeout=self._timeout
            )
        return [_record(record) for record in response.records]

    async def audit_history(
        self,
        topic: str,
        task_id: str,
        *,
        after: str | None = None,
        through: int | None = None,
        limit: int = 32,
    ) -> tuple[list[Record], int | None]:
        """Return a bounded page of hot and archived inputs and its snapshot offset."""
        with _translate_cursor_gap(after):
            response = await self._stub.AuditHistory(
                wire.AuditHistoryRequest(
                    topic=topic, task_id=task_id, after=after, through=through, limit=limit
                ),
                timeout=self._timeout,
            )
        return (
            [_record(record) for record in response.records],
            response.through if response.HasField("through") else None,
        )

    async def subscribe(
        self,
        topic: str,
        task_id: str,
        *,
        after: str | None = None,
        timeout: float | None = None,
    ) -> AsyncGenerator[Delivery, None]:
        """Yield ready and status deliveries. Use aclosing when leaving early."""
        call = self._stub.Subscribe(_task(topic, task_id, after), timeout=timeout)
        try:
            async for message in call:
                data = _object(message.data_json)
                if message.kind == "gap":
                    raise CursorGapError(after, data.get("earliest_event_id"))
                if message.kind == "error":
                    raise SubscriptionError(data["error"])
                event_id = message.event_id if message.HasField("event_id") else None
                yield Delivery(message.kind, event_id, data)
        finally:
            call.cancel()

    async def claim(
        self,
        topic: str,
        group: str,
        *,
        lease_ms: int = 30_000,
        wait_ms: int = 0,
        partition: int | None = None,
    ) -> Lease | None:
        """Lease available work, optionally waiting up to 30 seconds for eligibility."""
        if type(wait_ms) is not int or not 0 <= wait_ms <= 30_000:
            raise ValueError("wait_ms must be an integer in 0..30000")
        request = wire.ClaimRequest(
            topic=topic, group=group, lease_ms=lease_ms, partition=partition
        )
        with _translate_conflict():
            if wait_ms:
                response = await self._stub.WaitClaim(
                    wire.WaitClaimRequest(claim=request, wait_ms=wait_ms),
                    timeout=self._timeout + wait_ms / 1000,
                )
            else:
                response = await self._stub.Claim(request, timeout=self._timeout)
        if not response.HasField("record"):
            return None
        return Lease(
            topic,
            group,
            _record(response.record),
            response.generation,
            response.lease_until_ms,
            response.partition,
            response.deferrals,
        )

    async def settle(
        self, lease: Lease, action: SettlementAction, *, delay_ms: int = 0, reason: str | None = None
    ) -> None:
        """Settle a lease. DEFER releases it for 1..3600000 ms without a retry."""
        request = wire.SettleRequest(
            topic=lease.topic,
            group=lease.group,
            offset=lease.record.offset,
            generation=lease.generation,
            action=action,
            delay_ms=delay_ms,
            reason=reason,
        )
        with _translate_conflict("lease expired, settled or superseded"):
            await self._stub.Settle(request, timeout=self._timeout)

    async def work_stats(
        self, topic: str, group: str, *, partition: int | None = None,
        owner_service: str | None = None,
    ) -> WorkStats:
        """Inspect depth, queue age, and retry activity for a work group."""
        stats = await self._stub.GetWorkStats(
            wire.WorkStatsRequest(
                topic=topic, group=group, partition=partition, owner_service=owner_service
            ),
            timeout=self._timeout,
        )
        return WorkStats(
            queue_depth=stats.queue_depth,
            ready=stats.ready,
            leased=stats.leased,
            delayed=stats.delayed,
            dead_lettered=stats.dead_lettered,
            expired_leases=stats.expired_leases,
            oldest_ready_age_ms=(
                stats.oldest_ready_age_ms if stats.HasField("oldest_ready_age_ms") else None
            ),
            expired_lease_redeliveries_total=stats.expired_lease_redeliveries_total,
            retries_total=stats.retries_total,
            retries_per_minute=stats.retries_per_minute,
        )

    async def stream_lag(
        self, topic: str, group: str, *, partition: int | None = None
    ) -> StreamLag:
        """Count retained records behind a stream group's checkpoint."""
        with _translate_conflict():
            lag = await self._stub.GetStreamLag(
                wire.StreamGroup(topic=topic, group=group, partition=partition),
                timeout=self._timeout,
            )
        return StreamLag(
            checkpoint=lag.checkpoint,
            latest_offset=lag.latest_offset if lag.HasField("latest_offset") else None,
            lag=lag.lag,
            retention_gap=lag.retention_gap,
        )

    async def list_dead_letters(
        self,
        topic: str,
        group: str,
        *,
        after: int | None = None,
        limit: int = 32,
    ) -> list[DeadLetterSummary]:
        """List currently dead-lettered work after the exclusive offset."""
        page = await self._stub.ListDeadLetters(
            wire.DeadLetterListRequest(topic=topic, group=group, after=after, limit=limit),
            timeout=self._timeout,
        )
        return [
            DeadLetterSummary(e.offset, e.task_id, e.event_id, e.generation, e.partition, e.reason or None)
            for e in page.entries
        ]

    async def get_dead_letter(self, topic: str, group: str, offset: int) -> DeadLetter | None:
        """Read the original payload if it is still dead-lettered in this group."""
        try:
            entry = await self._stub.GetDeadLetter(
                wire.DeadLetterRequest(topic=topic, group=group, offset=offset),
                timeout=self._timeout,
            )
        except grpc.aio.AioRpcError as error:
            if error.code() == grpc.StatusCode.NOT_FOUND:
                return None
            raise
        return DeadLetter(_record(entry.record), entry.generation, entry.partition, entry.reason or None)

    async def redrive_dead_letter(
        self, topic: str, group: str, offset: int, generation: int
    ) -> None:
        """Requeue this dead-letter generation in the same work group."""
        request = wire.DeadLetterRedriveRequest(
            topic=topic, group=group, offset=offset, generation=generation
        )
        with _translate_conflict():
            await self._stub.RedriveDeadLetter(request, timeout=self._timeout)

    async def seal_feedback(
        self, lease: Lease, status_topic: str, control_topic: str, *, after: str | None = None
    ) -> str:
        """Close feedback at the last resolved event and return a durable finalization ID."""
        request = wire.SealFeedbackRequest(
            topic=lease.topic,
            group=lease.group,
            offset=lease.record.offset,
            generation=lease.generation,
            status_topic=status_topic,
            control_topic=control_topic,
            after=after,
        )
        with _translate_conflict("no active matching lease for this task", cursor=after):
            response = await self._stub.SealFeedback(request, timeout=self._timeout)
        return response.finalization_id

    async def complete(
        self,
        lease: Lease,
        status_topic: str,
        event: Mapping[str, Any],
        *,
        finalization_id: str | None = None,
    ) -> int:
        """Atomically acknowledge a lease and publish its task's terminal status."""
        request = wire.CompleteRequest(
            topic=lease.topic,
            group=lease.group,
            offset=lease.record.offset,
            generation=lease.generation,
            status=_publish(status_topic, event),
            finalization_id=finalization_id,
        )
        with _translate_conflict("no active matching lease for this task"):
            response = await self._stub.Complete(request, timeout=self._timeout)
        return response.offset

    async def request_cancellation(
        self, task_topic: str, task_id: str, *, status_topic: str, cancel_topic: str
    ) -> int:
        """Record cooperative cancellation intent and return its durable offset."""
        request = wire.CancellationRequest(
            task_topic=task_topic,
            task_id=task_id,
            status_topic=status_topic,
            cancel_topic=cancel_topic,
        )
        with _translate_conflict():
            response = await self._stub.RequestCancellation(
                request, timeout=self._timeout
            )
        return response.offset

    async def join_stream_group(
        self, topic: str, group: str, member_id: str, *, lease_ms: int = 30_000
    ) -> StreamMembership:
        """Join a managed group using a unique ID for this consumer instance."""
        request = wire.StreamJoinRequest(topic=topic, group=group, member_id=member_id, lease_ms=lease_ms)
        with _translate_conflict():
            response = await self._stub.JoinStreamGroup(request, timeout=self._timeout)
        return _membership(response)

    async def heartbeat_stream_group(
        self, topic: str, group: str, member_epoch: int
    ) -> StreamMembership:
        """Renew a live membership and fetch the complete current assignment."""
        request = wire.StreamMemberRequest(topic=topic, group=group, member_epoch=member_epoch)
        with _translate_conflict():
            response = await self._stub.HeartbeatStreamGroup(request, timeout=self._timeout)
        return _membership(response)

    async def leave_stream_group(self, topic: str, group: str, member_epoch: int) -> None:
        """Release this membership and rebalance its partitions."""
        request = wire.StreamMemberRequest(topic=topic, group=group, member_epoch=member_epoch)
        await self._stub.LeaveStreamGroup(request, timeout=self._timeout)

    async def next(
        self, topic: str, group: str, *, partition: int | None = None,
        assignment: StreamAssignment | None = None,
    ) -> Record | None:
        """Read the next record after a stream group's durable checkpoint."""
        partition, ownership = _stream_scope(partition, assignment)
        with _translate_conflict():
            response = await self._stub.Next(
                wire.StreamGroup(topic=topic, group=group, partition=partition, ownership=ownership),
                timeout=self._timeout,
            )
        return _record(response.record) if response.HasField("record") else None

    async def commit(
        self, topic: str, group: str, offset: int, *, partition: int | None = None,
        assignment: StreamAssignment | None = None,
    ) -> None:
        """Advance a stream group's checkpoint through its next record."""
        partition, ownership = _stream_scope(partition, assignment)
        request = wire.CommitRequest(
            topic=topic, group=group, offset=offset, partition=partition, ownership=ownership
        )
        with _translate_conflict():
            await self._stub.Commit(request, timeout=self._timeout)

    async def next_batch(
        self, topic: str, group: str, *, limit: int = 32, partition: int | None = None,
        assignment: StreamAssignment | None = None,
    ) -> StreamBatch:
        """Fetch up to 64 records after a group's durable checkpoint."""
        if not 1 <= limit <= 64:
            raise ValueError("limit must be between 1 and 64")
        partition, ownership = _stream_scope(partition, assignment)
        request = wire.StreamBatchRequest(
            topic=topic, group=group, partition=partition, limit=limit, ownership=ownership
        )
        with _translate_conflict():
            response = await self._stub.NextBatch(request, timeout=self._timeout)
        return StreamBatch(
            topic, group, response.after, tuple(map(_record, response.records)), partition, assignment
        )

    async def commit_batch(self, batch: StreamBatch, *, count: int | None = None) -> None:
        """Commit all records or a processed prefix of a fetched batch."""
        if count is None:
            count = len(batch.records)
        if not 1 <= count <= len(batch.records):
            raise ValueError("count must select a nonempty prefix of the batch")
        partition, ownership = _stream_scope(batch.partition, batch.assignment)
        request = wire.StreamBatchCommit(
            topic=batch.topic,
            group=batch.group,
            partition=partition,
            ownership=ownership,
            after=batch.after,
            through=batch.records[count - 1].offset,
            count=count,
        )
        with _translate_conflict():
            await self._stub.CommitBatch(request, timeout=self._timeout)

    async def read_after_batch(
        self, topic: str, *, after: int | None = None, limit: int = 32
    ) -> ReplayBatch:
        """Fetch topic records for a consumer that stores its own checkpoint."""
        if not 1 <= limit <= 64:
            raise ValueError("limit must be between 1 and 64")
        request = wire.TopicReplayRequest(topic=topic, after=after, limit=limit)
        with _translate_conflict():
            if not self._legacy_replay:
                try:
                    page = await self._stub.ReadReplayPage(request, timeout=self._timeout)
                except grpc.aio.AioRpcError as error:
                    if error.code() != grpc.StatusCode.UNIMPLEMENTED:
                        raise
                    self._legacy_replay = True
                else:
                    return ReplayBatch(topic, page.after, replay_records(page))
            response = await self._stub.ReadAfterBatch(request, timeout=self._timeout)
        return ReplayBatch(topic, response.after, tuple(map(_record, response.records)))

    async def read_numeric_batch(
        self, topic: str, *, array_field: str, value_field: str,
        after: int | None = None, limit: int = 32,
    ) -> NumericBatch:
        """Read one float64 column from an array of event objects, grouped by record."""
        if not 1 <= limit <= 64:
            raise ValueError("limit must be between 1 and 64")
        request = wire.NumericRequest(
            replay=wire.TopicReplayRequest(topic=topic, after=after, limit=limit),
            array_field=array_field, value_field=value_field,
        )
        with _translate_conflict():
            page = await self._stub.ReadNumericPage(request, timeout=self._timeout)
        rows = tuple(NumericRow(r.offset, r.partition, r.task_id, r.event_id, r.count) for r in page.rows)
        return NumericBatch(topic, page.after, rows, page.values_f64_le)

    async def list_partitions(self) -> list[int]:
        """List the broker's durable partition IDs."""
        response = await self._stub.ListPartitions(wire.Empty(), timeout=self._timeout)
        return list(response.ids)

    async def ensure_partition(self, partition: int) -> None:
        """Create a partition if its ID is new."""
        await self._stub.EnsurePartition(
            wire.Partition(id=partition), timeout=self._timeout
        )

    async def task_partition(self, task_id: str) -> int:
        """Read a task's current placement."""
        response = await self._stub.TaskPartition(
            wire.TaskId(task_id=task_id), timeout=self._timeout
        )
        return response.id

    async def move_task(
        self, task_id: str, from_partition: int, to_partition: int
    ) -> None:
        """Change the placement of a task and its work claims."""
        request = wire.MoveTaskRequest(
            task_id=task_id, from_partition=from_partition, to_partition=to_partition
        )
        with _translate_conflict():
            await self._stub.MoveTask(request, timeout=self._timeout)

    async def stats(self) -> BrokerStats:
        """Read process counters and a snapshot of journal storage."""
        response = await self._stub.Stats(wire.Empty(), timeout=self._timeout)
        return BrokerStats(
            response.payload_reads,
            response.recovered_frames,
            response.free_bytes,
            response.disk_reserve_bytes,
            response.raw_journal_bytes,
            response.packed_journal_bytes,
            response.archive_pending_records,
            response.retired_segments,
            response.packing_space_pauses,
            response.disk_limit_bytes,
            response.admission_available_bytes,
            response.coordinator_reusable_bytes,
        )


class SpooltailCheckpointStore:
    """Relayna Bridge CheckpointStore backed by a caller-owned TLS client."""

    def __init__(self, client: SpooltailClient, *, namespace: str, token: str) -> None:
        if not client._tls:
            raise ValueError("Private checkpoints require TLS")
        if not 32 <= len(token) <= 256 or not all("!" <= c <= "~" for c in token):
            raise ValueError("Invalid checkpoint token")
        self._client = client
        self._namespace = namespace
        self._metadata = (("authorization", f"Bearer {token}"),)

    def _key(self, key: str) -> wire.CheckpointKey:
        return wire.CheckpointKey(namespace=self._namespace, key=key)

    async def read(self, key: str) -> str | None:
        """Return the exact string, or None if the key has never been created."""
        response = await self._client._stub.ReadCheckpoint(
            self._key(key), metadata=self._metadata, timeout=self._client._timeout
        )
        return response.value if response.HasField("value") else None

    async def compare_and_set(self, key: str, expected: str | None, value: str) -> bool:
        """Create if absent when expected is None, otherwise replace an exact match."""
        response = await self._client._stub.CompareAndSetCheckpoint(
            self._update(key, expected, value),
            metadata=self._metadata,
            timeout=self._client._timeout,
        )
        return response.applied

    def _update(self, key: str, expected: str | None, value: str) -> wire.CheckpointUpdate:
        if not isinstance(value, str):
            raise TypeError("Checkpoint value must be a string")
        return wire.CheckpointUpdate(key=self._key(key), expected=expected, value=value)

    def _transition(
        self, lease: Lease, key: str, expected: str | None, value: str
    ) -> wire.BridgeTransition:
        return wire.BridgeTransition(
            topic=lease.topic,
            group=lease.group,
            offset=lease.record.offset,
            generation=lease.generation,
            task_id=lease.record.event["task_id"],
            update=self._update(key, expected, value),
        )

    async def checkpoint_and_defer(
        self, lease: Lease, key: str, expected: str | None, value: str, *, delay_ms: int
    ) -> None:
        """Conditionally save state and defer this lease once, even after a lost reply."""
        request = wire.BridgeDeferral(
            transition=self._transition(lease, key, expected, value), delay_ms=delay_ms
        )
        with _translate_conflict():
            await self._client._stub.CheckpointAndDefer(
                request, metadata=self._metadata, timeout=self._client._timeout
            )

    async def checkpoint_and_publish(
        self,
        lease: Lease,
        key: str,
        expected: str | None,
        value: str,
        *,
        status_topic: str,
        event: Mapping[str, Any],
    ) -> int:
        """Conditionally save state with nonterminal progress. Keep the lease active."""
        request = wire.BridgeEvent(
            transition=self._transition(lease, key, expected, value),
            status=_publish(status_topic, event),
        )
        with _translate_conflict():
            reply = await self._client._stub.CheckpointAndPublish(
                request, metadata=self._metadata, timeout=self._client._timeout
            )
        return reply.offset

    async def checkpoint_and_complete(
        self,
        lease: Lease,
        key: str,
        expected: str | None,
        value: str,
        *,
        status_topic: str,
        event: Mapping[str, Any],
        finalization_id: str | None = None,
    ) -> int:
        """Conditionally save state, publish a terminal status and settle the lease."""
        request = wire.BridgeEvent(
            transition=self._transition(lease, key, expected, value),
            status=_publish(status_topic, event),
            finalization_id=finalization_id,
        )
        with _translate_conflict():
            reply = await self._client._stub.CheckpointAndComplete(
                request, metadata=self._metadata, timeout=self._client._timeout
            )
        return reply.offset

    async def reserve_effect(self, lease: Lease, key: str, expected: str, value: str) -> None:
        """Reserve a v1 effect once. A lost response requires provider reconciliation."""
        with _translate_conflict():
            await self._client._stub.ReserveEffect(
                self._transition(lease, key, expected, value),
                metadata=self._metadata,
                timeout=self._client._timeout,
            )
