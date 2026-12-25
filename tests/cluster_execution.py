"""Kill a real writer after dispatch but before the effect receipt is saved."""

import asyncio
import json
import secrets
import socket
import subprocess
import tempfile
from pathlib import Path

from bridge_acceptance import credentials, env, identity
from grpc_acceptance import BROKER
from relayna_spooltail import SpooltailClient, task


def peer_keys(directory):
    def run(args):
        subprocess.run(["openssl", *args.split()], cwd=directory, check=True, capture_output=True)

    run(
        "req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 "
        "-subj /CN=voters -addext basicConstraints=critical,CA:TRUE -keyout ca.key -out ca.pem"
    )
    run(
        "req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj /CN=voter "
        "-keyout peer.key -out request"
    )
    (directory / "extensions").write_text(
        "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n"
    )
    run(
        "x509 -req -in request -CA ca.pem -CAkey ca.key -CAcreateserial -days 1 "
        "-extfile extensions -out peer.pem"
    )


async def exercise(directory):
    cert, key = identity(directory)
    settings = env(directory, cert, key)
    token = credentials(directory, settings)["reports"]
    auth = directory / "access.json"
    worker = secrets.token_hex(32)
    auth.write_text(
        json.dumps({"tenant": "demo", "operator": secrets.token_hex(32), "worker": worker})
    )
    peer_keys(directory)
    sockets = [socket.socket() for _ in range(3)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    peers = [f"127.0.0.1:{s.getsockname()[1]}" for s in sockets]
    for s in sockets:
        s.close()
    nodes = []
    calls = []
    reads = []

    async def leader(node):
        line = await node.stdout.readline()
        assert line.startswith(b"Listening 127.0.0.1:"), line
        grpc = await node.stdout.readline()
        port = int(grpc.strip().rsplit(b":", 1)[1])
        return node, SpooltailClient(
            f"localhost:{port}", root_certificates=cert.read_bytes(), broker_token=worker
        )

    @task("issue", version="1")
    async def issue(ctx, request):
        async def send(body, request_key):
            calls.append(request_key)
            sent.set()
            await asyncio.Event().wait()

        async def lookup(request_key):
            reads.append(request_key)
            return "confirmed"

        return await ctx.effect("send", request, dispatch=send, reconcile=lookup)

    def bind(connection):
        return issue.bind(connection, namespace="reports", token=token, deployment="prod")

    pending = set()
    sent = asyncio.Event()
    try:
        for i in range(3):
            config = directory / f"config{i}"
            config.write_text(
                json.dumps(
                    {
                        "cluster": "demo",
                        "node": i,
                        "peers": peers,
                        "ca": str(directory / "ca.pem"),
                        "cert": str(directory / "peer.pem"),
                        "key": str(directory / "peer.key"),
                    }
                )
            )
            settings.update(
                SPOOLTAIL_DATA=str(directory / f"member{i}"), SPOOLTAIL_ACCESS_FILE=str(auth)
            )
            initializer = await asyncio.create_subprocess_exec(
                BROKER, "cluster-init", config, env=settings
            )
            assert await initializer.wait() == 0
            node = await asyncio.create_subprocess_exec(
                BROKER, "cluster", config, env=settings, stdout=asyncio.subprocess.PIPE
            )
            nodes.append(node)
            pending.add(asyncio.create_task(leader(node)))
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        active, connection = await done.pop()
        async with connection:
            runner = bind(connection)
            await runner.submit("order", {"total": 5})
            attempt = asyncio.create_task(runner.run_once())
            await sent.wait()
            active.kill()
            await active.wait()
            attempt.cancel()
            await asyncio.gather(attempt, return_exceptions=True)
        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
        _, connection = await done.pop()
        async with connection:
            runner = bind(connection)
            assert await runner.run_once()
            assert (await runner.verify_replay("order")).matches
            assert reads == calls and len(calls) == 1
    finally:
        for waiter in pending:
            waiter.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for node in nodes:
            if node.returncode is None:
                node.kill()
                await node.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        asyncio.run(asyncio.wait_for(exercise(Path(root)), 35))
    print("PASS new leader reconciles the reserved provider key without a second dispatch")
