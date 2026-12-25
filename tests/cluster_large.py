"""Exercise replication above 256 MiB with a stalled voter and a real failover."""

import json
import os
import secrets
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path

import httpx
from cluster_execution import BROKER, peer_keys


def exercise(root):
    peer_keys(root)
    token = secrets.token_hex(32)
    access = root / "access"
    access.write_text(
        json.dumps(
            {"tenant": "test", "operator": token, "worker": secrets.token_hex(32)}
        )
    )
    sockets = [socket.socket() for _ in range(6)]
    for sock in sockets:
        sock.bind(("127.0.0.1", 0))
    ports = [f"127.0.0.1:{s.getsockname()[1]}" for s in sockets]
    for sock in sockets:
        sock.close()
    urls = [f"http://{addr}" for addr in ports[3:]]
    nodes = {}

    def launch(i, init=False):
        config = root / f"config{i}"
        config.write_text(
            json.dumps(
                {
                    "cluster": "large",
                    "node": i,
                    "peers": ports[:3],
                    "ca": str(root / "ca.pem"),
                    "cert": str(root / "peer.pem"),
                    "key": str(root / "peer.key"),
                }
            )
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("SPOOLTAIL_")}
        env.update(
            SPOOLTAIL_DATA=str(root / f"data{i}"),
            SPOOLTAIL_LISTEN=ports[i + 3],
            SPOOLTAIL_ACCESS_FILE=str(access),
        )
        if init:
            subprocess.run([BROKER, "cluster-init", config], env=env, check=True)
        nodes[i] = subprocess.Popen([BROKER, "cluster", config], env=env)

    def health(count, skip=None):
        end = time.monotonic() + 90
        while time.monotonic() < end:
            for url in urls:
                if url == skip:
                    continue
                try:
                    info = client.get(url + "/cluster").raise_for_status().json()
                    if len(info["in_sync"]) == count:
                        return url, info
                except httpx.HTTPError:
                    pass
            time.sleep(0.2)
        raise AssertionError(f"no writer with {count} synchronized voters")

    def publish(i, data):
        event = {"task_id": str(i), "event_id": str(i), "body": data}
        client.post(url + "/topics/load/records", json=event).raise_for_status()
        return event

    try:
        for i in range(3):
            launch(i, init=True)
        with httpx.Client(
            headers={"Authorization": f"Bearer {token}"}, timeout=15, trust_env=False
        ) as client:
            url, info = health(3)
            leader = info["leader"]
            other = (leader + 1) % 3
            nodes[other].send_signal(signal.SIGSTOP)
            # A stalled TLS endpoint must not serialize the healthy pair.
            start = time.monotonic()
            for i in range(5):
                publish(f"probe{i}", "test")
            assert time.monotonic() - start < 8
            nodes[other].kill()
            nodes[other].wait()
            payload = secrets.token_urlsafe(750_000)
            first = publish(0, payload)
            for i in range(1, 272):
                publish(i, payload)
            last = publish("tail", "after the former ceiling")
            _, info = health(2)
            assert info["image_bytes"] > 256 * 1024 * 1024, info
            assert 0 < info["last_transfer_bytes"] < 2 * 1024 * 1024, info
            print("Large state and small final transfer", info, flush=True)
            # Kill the receiver with a partially written transaction. The
            # last accepted sequence on the stopped disk must stay behind.
            launch(other)
            directory = root / f"data{other}"
            wal = directory / "quorum.sqlite-wal"
            deadline = time.monotonic() + 30
            while not wal.exists() or wal.stat().st_size < 16 * 1024 * 1024:
                assert time.monotonic() < deadline, "catch-up did not start"
                time.sleep(0.01)
            nodes[other].kill()
            nodes[other].wait()
            with sqlite3.connect(
                f"{(directory / 'quorum.sqlite').as_uri()}?mode=ro", uri=True
            ) as db:
                assert (
                    db.execute("SELECT seq FROM voter").fetchone()[0] < info["sequence"]
                )
            db.close()
            launch(other)
            health(3)
            nodes[leader].kill()
            nodes[leader].wait()
            url, recovered = health(2)
            assert recovered["ballot"] > info["ballot"]
            for event in (first, last):
                path = f"/topics/load/tasks/{event['task_id']}/latest"
                assert (
                    client.get(url + path).raise_for_status().json()["event"] == event
                )
            publish("new", "after failover")
            # The old writer has a different ballot and needs a full copy.
            # Verify another handoff with a stalled rather than dead process.
            launch(leader)
            health(3)
            paused = nodes[recovered["leader"]]
            paused.send_signal(signal.SIGSTOP)
            url, successor = health(2, skip=url)
            assert successor["ballot"] > recovered["ballot"]
            publish("newer", "while predecessor is stalled")
            paused.send_signal(signal.SIGCONT)
            assert paused.wait(timeout=10) == 75
    finally:
        for node in nodes.values():
            if node.poll() is None:
                node.kill()
            node.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
    print("PASS large replication, stalled voter, catch-up and failover")
