"""Kill a fault-injection broker at Bridge commit boundaries, then reopen normally."""

import asyncio
import tempfile
from pathlib import Path

import grpc

from bridge_acceptance import client, conflict, credentials, effect_states, env, identity, stale
from packed_journal_acceptance import BROKER
from relayna_spooltail import SettlementAction, SpooltailCheckpointStore, SpooltailClient


async def crash(directory, mode, stage, operation):
    cert, key = identity(directory)
    config = env(directory, cert, key)
    config.update(SPOOLTAIL_INDEX_MODE=mode)
    token = credentials(directory, config)["reports"]
    task = "report"
    name = "relayna:bridge:prod:reports:report"
    topic = "reports.tasks"
    status = "reports.status"
    terminal = operation == "complete"
    event = {
        "task_id": task,
        "event_id": "status",
        "status": "completed" if terminal else "running",
    }
    old, new = effect_states() if operation == "effect" else ("prior", "private-next")
    process = await asyncio.create_subprocess_exec(
        BROKER,
        env={**config, "SPOOLTAIL_PACK_STOP_AT": stage},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    def store(c):
        return SpooltailCheckpointStore(c, namespace="reports", token=token)

    async def commit(db):
        if operation == "effect":
            return await db.reserve_effect(lease, name, old, new)
        if operation == "defer":
            return await db.checkpoint_and_defer(lease, name, old, new, delay_ms=60000)
        action = db.checkpoint_and_complete if terminal else db.checkpoint_and_publish
        return await action(lease, name, old, new, status_topic=status, event=event)

    try:
        await process.stdout.readline()
        port = (await process.stdout.readline()).decode().strip().rsplit(":", 1)[1]
        async with SpooltailClient(f"localhost:{port}", root_certificates=cert.read_bytes()) as c:
            await c.publish(topic, {"task_id": task, "event_id": "job"})
            lease = await c.claim(topic, "workers", lease_ms=60000)
            db = store(c)
            assert await db.compare_and_set(name, None, old)
            call = asyncio.create_task(commit(db))
            try:
                while True:
                    line = await asyncio.wait_for(process.stderr.readline(), 5)
                    assert line, "fault-injection broker exited before the requested stop"
                    if line.strip() == f"PACK_STOP {stage}".encode():
                        break
            finally:
                if process.returncode is None:
                    process.kill()
                await process.wait()
                (result,) = await asyncio.gather(call, return_exceptions=True)
            assert isinstance(result, grpc.aio.AioRpcError), result
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()

    persisted = stage in {"bridge_synced", "bridge_committed", "bridge_reserved", "bridge_deferred"}
    async with client(config) as (c, _):
        db = store(c)
        assert await db.read(name) == (new if persisted else old)
        history = [record.event for record in await c.history(status, task)]
        assert history == ([event] if persisted and operation in ("complete", "publish") else [])
        if persisted and operation == "effect":
            await conflict(commit(db))
        else:
            await commit(db)
        assert await db.read(name) == new
        if operation in ("complete", "publish"):
            assert [record.event for record in await c.history(status, task)] == [event]
        if terminal or operation == "defer":
            await stale(c.settle(lease, SettlementAction.ACK))
        else:
            await c.settle(lease, SettlementAction.ACK)


async def main():
    for mode in ("shared", "partitioned"):
        for operation, stages in (
            ("complete", ("staged", "synced", "committed")),
            ("publish", ("staged", "synced", "committed")),
            ("defer", ("defer", "deferred")),
            ("effect", ("reserving", "reserved")),
        ):
            for stage in stages:
                with tempfile.TemporaryDirectory() as temp:
                    await asyncio.wait_for(
                        crash(Path(temp), mode, f"bridge_{stage}", operation), 15
                    )
    print("PASS: 20 Bridge crash and restart cases")


if __name__ == "__main__":
    asyncio.run(main())
