# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==15.0.1"]
# ///
"""Exercise deferred work on a fresh real broker and measure targeted wakes."""

import argparse
import json
import math
import random
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from threading import Barrier
from uuid import uuid4

from acceptance import Broker, ws_event
from websockets.sync.client import connect

WORK = "/topics/chat.tasks/work/workers"
OVERVIEW = "/dashboard/api/overview"
KINDS = ("feedback", "cancel")
DELAY_MS = 3_600_000


def request(client, path, body=None, status=200):
    client.request(
        "GET" if body is None else "POST",
        path,
        None if body is None else json.dumps(body),
        {"Content-Type": "application/json"},
    )
    response = client.getresponse()
    data = response.read()
    assert response.status == status, (path, response.status, data)
    return json.loads(data)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).strip()


@contextmanager
def isolated_broker(args):
    settings = {
        "SPOOLTAIL_INDEX_MODE": args.mode,
        "SPOOLTAIL_WAKE_DEFERRED": "1",
        "SPOOLTAIL_DASHBOARD": "1",
        "TOKIO_WORKER_THREADS": "2",
    }
    with ExitStack() as cleanup:
        if args.image:
            network = docker("network", "create", f"spooltail-wake-{uuid4().hex}")
            cleanup.callback(docker, "network", "rm", network)
            # The writable layer is the test volume. No host data or shared ports.
            container = docker(
                "create",
                "--pull=never",
                "--network",
                network,
                "--publish",
                "127.0.0.1::7474",
                "--cpus=1",
                "--memory=384m",
                "--pids-limit=128",
                *(f"--env={k}={v}" for k, v in settings.items()),
                args.image,
            )
            cleanup.callback(docker, "rm", "-fv", container)
            source = docker("inspect", "--format={{.Image}}", container)

            def start(restart=False):
                if restart:
                    docker("kill", container)
                docker("start", container)
                address = docker("port", container, "7474/tcp")
                assert address.startswith("127.0.0.1:"), address
                deadline = time.monotonic() + 20
                while True:
                    try:
                        with closing(HTTPConnection(address, timeout=2)) as client:
                            request(client, "/stats")
                        return address
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError(docker("logs", container))
                        time.sleep(0.05)
        else:
            directory = cleanup.enter_context(tempfile.TemporaryDirectory())
            broker = Broker(args.binary.resolve(), directory)
            for key in list(broker.env):
                if key.startswith("SPOOLTAIL_") and key not in (
                    "SPOOLTAIL_DATA",
                    "SPOOLTAIL_LISTEN",
                ):
                    del broker.env[key]
            broker.env.update(settings)
            cleanup.callback(broker.kill)
            source = args.binary.name

            def start(restart=False):
                if restart:
                    broker.kill()
                broker.start()
                return broker.address

        yield start, source


@contextmanager
def clients(address):
    with (
        closing(HTTPConnection(address, timeout=15)) as api,
        closing(HTTPConnection(address, timeout=15)) as worker,
        connect(f"ws://{address}/ws", proxy=None, close_timeout=1) as ws,
    ):
        yield api, worker, ws


def check_queue(api, delayed, ready=0, leased=0):
    stats = request(api, WORK + "/stats")
    expected = {
        "queue_depth": delayed + ready + leased,
        "delayed": delayed,
        "ready": ready,
        "leased": leased,
        "dead_lettered": 0,
        "expired_leases": 0,
        "expired_lease_redeliveries_total": 0,
        "retries_total": 0,
    }
    assert expected.items() <= stats.items(), (expected, stats)
    return stats


def claim(worker, wait_ms=0):
    job = request(worker, WORK + "/claim", {"lease_ms": 60_000, "wait_ms": wait_ms})
    return job, time.perf_counter()


def check_claim(job, task, offset, deferrals):
    assert job and job["record"] == {
        "offset": offset,
        "event": {"task_id": task, "event_id": "queued"},
    }, (task, offset, job)
    assert (job["generation"], job["deferrals"]) == (1 + 2 * deferrals, deferrals), job
    return {"offset": offset, "generation": job["generation"]}


def submit(api, task):
    offset = request(
        api, "/topics/chat.tasks/records", {"task_id": task, "event_id": "queued"}
    )["offset"]
    return check_claim(claim(api)[0], task, offset, 0)


def defer(api, lease):
    request(api, WORK + "/settle", lease | {"action": "defer", "delay_ms": DELAY_MS})


def control(api, ws, task, kind):
    if kind == "cancel":
        return request(
            api,
            f"/topics/chat.tasks/tasks/{task}/cancel",
            {"status_topic": "chat.status", "cancel_topic": "chat.cancel"},
            202,
        )
    ws.send(
        json.dumps(
            {
                "op": "send_control",
                "task_topic": "chat.tasks",
                "status_topic": "chat.status",
                "control_topic": "chat.feedback",
                "task_id": task,
                "feedback_id": "edit",
                "payload": {"edit": task},
            }
        )
    )
    reply = ws_event(ws)
    assert reply["type"] == "control_accepted" and reply["task_id"] == task, reply
    return reply["data"]


def history(api, task, kind):
    return request(api, f"/topics/chat.{kind}/tasks/{task}/history")


def check_control(api, task, kind, receipt):
    event = {"task_id": task, "event_id": "cancel"}
    if kind == "feedback":
        event = {"task_id": task, "event_id": "edit", "payload": {"edit": task}}
    assert history(api, task, kind) == [receipt | {"event": event}], (task, kind)


def finish(api, task, lease, kind, receipt):
    check_control(api, task, kind, receipt)
    terminal = {
        "task_id": task,
        "event_id": "done",
        "status": "cancelled" if kind == "cancel" else "completed",
    }
    result = request(
        api,
        WORK + "/complete",
        lease | {"status_topic": "chat.status", "event": terminal},
    )
    assert history(api, task, "status") == [result | {"event": terminal}], task


def check_idle(api, count):
    check_queue(api, count)
    reads = request(api, "/stats")["payload_reads"]
    started = time.perf_counter()
    for _ in range(3):
        job, _ = claim(api, 1000)
        assert job is None, job
    elapsed = time.perf_counter() - started
    assert elapsed >= 2.9, elapsed
    delta = request(api, "/stats")["payload_reads"] - reads
    assert delta == 0, delta
    check_queue(api, count)
    return {"seconds": round(elapsed, 3), "empty_waits": 3, "payload_reads": delta}


def race(pool, first, second):
    gate = Barrier(2, timeout=5)

    def run_first():
        gate.wait()
        return first()

    pending = pool.submit(run_first)
    gate.wait()
    result = second()
    return pending.result(), result


def race_probes(api, worker, ws, pool, count):
    for kind in KINDS:
        for order in ("before", "concurrent"):
            task = f"{kind}-{order}"
            lease = submit(api, task)
            if order == "before":
                receipt = control(api, ws, task, kind)
                check_queue(api, count, leased=1)
                defer(worker, lease)
            else:
                _, receipt = race(
                    pool,
                    lambda lease=lease: defer(worker, lease),
                    lambda task=task, kind=kind: control(api, ws, task, kind),
                )
            resumed = check_claim(claim(worker)[0], task, lease["offset"], 1)
            stale = request(api, WORK + "/settle", lease | {"action": "ack"}, 409)
            assert stale["code"] == "stale_lease", stale
            finish(api, task, resumed, kind, receipt)
            check_queue(api, count)

    # Two different controls on the same parked record give one lease.
    task = "both"
    lease = submit(api, task)
    defer(worker, lease)
    cancel, feedback = race(
        pool,
        lambda: control(worker, ws, task, "cancel"),
        lambda: control(api, ws, task, "feedback"),
    )
    check_queue(api, count, ready=1)
    resumed = check_claim(claim(worker)[0], task, lease["offset"], 1)
    assert claim(worker)[0] is None
    check_control(api, task, "feedback", feedback)
    finish(api, task, resumed, "cancel", cancel)
    check_queue(api, count)


def distribution(samples):
    times = sorted(samples)
    return {
        "count": len(times),
        **{
            f"p{p}_ms": round(times[math.ceil(len(times) * p / 100) - 1], 3)
            for p in (50, 95, 99)
        },
        "max_ms": round(times[-1], 3),
    }


def measure(api, worker, ws, pool, tasks, offsets):
    samples = {kind: [] for kind in KINDS}
    started = time.perf_counter()
    for i, task in enumerate(tasks):
        kind = KINDS[i % 2]
        waiting = pool.submit(claim, worker, 10_000)
        # Synchronize on actual broker registration, not a guessed network delay.
        deadline = time.monotonic() + 5
        while request(api, OVERVIEW)["waiting_workers"] != 1:
            assert not waiting.done() and time.monotonic() < deadline, task
            time.sleep(0.001)
        sent = time.perf_counter()
        receipt = control(api, ws, task, kind)
        job, received = waiting.result()
        lease = check_claim(job, task, offsets[task], 1)
        assert received >= sent, task
        samples[kind].append((received - sent) * 1000)
        finish(api, task, lease, kind, receipt)
    elapsed = time.perf_counter() - started
    return {
        "wake": {kind: distribution(values) for kind, values in samples.items()},
        "drain_seconds": round(elapsed, 3),
        "completed_per_second": round(len(tasks) / elapsed, 2),
    }


def run(args):
    count = args.tasks
    tasks = [f"task-{i}" for i in range(count)]
    with (
        isolated_broker(args) as (start, source),
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        with clients(start()) as (api, worker, ws):
            offsets = {}
            begin = time.perf_counter()
            for task in tasks:
                lease = submit(api, task)
                defer(api, lease)
                offsets[task] = lease["offset"]
            park_time = time.perf_counter() - begin
            # Right ID on the wrong service and unknown ID on the right service.
            for topic, task in (
                ("other.feedback", tasks[0]),
                ("chat.cancel", "absent"),
            ):
                request(
                    api,
                    f"/topics/{topic}/records",
                    {"task_id": task, "event_id": "noise"},
                )
            idle = check_idle(api, count)
            race_probes(api, worker, ws, pool, count)

            # Leave both committed wakes unclaimed across a hard process kill.
            probes = {}
            for kind in KINDS:
                task = f"recover-{kind}"
                lease = submit(api, task)
                defer(api, lease)
                probes[kind] = (task, lease["offset"])
            receipts = {
                kind: control(api, ws, task, kind) for kind, (task, _) in probes.items()
            }
            check_queue(api, count, ready=2)

        started = time.perf_counter()
        with clients(start(restart=True)) as (api, worker, ws):
            check_queue(api, count, ready=2)
            restart_time = time.perf_counter() - started
            for kind, (task, offset) in probes.items():
                lease = check_claim(claim(worker)[0], task, offset, 1)
                check_control(api, task, kind, receipts[kind])
                defer(worker, lease)
                assert control(api, ws, task, kind) == receipts[kind]
            # Exact receipt replays must leave both probes parked. Use a new
            # control to resume each again and fence the old generations.
            check_queue(api, count + 2)
            for kind, (task, offset) in probes.items():
                other = "cancel" if kind == "feedback" else "feedback"
                receipt = control(api, ws, task, other)
                lease = check_claim(claim(worker)[0], task, offset, 2)
                cancel = receipts["cancel"] if kind == "cancel" else receipt
                finish(api, task, lease, "cancel", cancel)
            check_queue(api, count)
            random.Random(42).shuffle(tasks)
            results = measure(api, worker, ws, pool, tasks, offsets)
            assert claim(worker)[0] is None
            final = check_queue(api, 0)
            assert time.perf_counter() - begin < DELAY_MS / 1000, (
                "fallback timer reached"
            )
            return {
                "broker": source,
                "index_mode": args.mode,
                "parked": count,
                "parked_per_second": round(count / park_time, 2),
                "idle": idle,
                "restart_seconds": round(restart_time, 3),
                "recovered_ready": len(probes),
                "race_probes": 5,
                **results,
                "final_queue": final,
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--binary", type=Path, default=Path("target/release/spooltail"))
    target.add_argument(
        "--image", help="Local Docker image containing the release broker"
    )
    parser.add_argument("--mode", choices=("shared", "partitioned"), default="shared")
    parser.add_argument("--tasks", type=int, default=2000)
    args = parser.parse_args()
    if not 2 <= args.tasks <= 10000:
        parser.error("--tasks must be between 2 and 10000")
    if not __debug__:
        parser.error("Python assertions must be enabled")
    print(json.dumps(run(args), indent=2))
