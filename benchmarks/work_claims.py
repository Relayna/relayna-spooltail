# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets==15.0.1"]
# ///
"""Time work claims and stats on a drained queue, including first use after restart."""

import argparse
import json
import math
import sqlite3
import statistics
import sys
import tempfile
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path
from time import perf_counter_ns

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from acceptance import Broker, fixture

GROUP = "/topics/status/work/workers"
LEASE = {"lease_ms": 30_000}


def request(client, route, body=None):
    payload = None if body is None else json.dumps(body).encode()
    start = perf_counter_ns()
    client.request(
        "GET" if payload is None else "POST",
        route,
        payload,
        {"Content-Type": "application/json"},
    )
    response = client.getresponse()
    data = response.read()
    elapsed = (perf_counter_ns() - start) / 1_000_000
    assert response.status == 200, (route, response.status, data)
    return elapsed, json.loads(data)


def run(args, size):
    with tempfile.TemporaryDirectory() as path:
        directory = Path(path)
        fixture(directory, size)
        broker = Broker(args.binary.resolve(), directory)
        for key in list(broker.env):
            if key.startswith("SPOOLTAIL_") and key not in (
                "SPOOLTAIL_DATA",
                "SPOOLTAIL_LISTEN",
            ):
                del broker.env[key]
        try:
            recovered = broker.start()
            assert recovered == size
            broker.kill()
            # The journal was indexed by the broker. Seed only acknowledged
            # leases, on this disposable volume while the process is stopped.
            with closing(sqlite3.connect(directory / "index.sqlite")) as db:
                db.execute(
                    "INSERT INTO leases(topic,name,offset,generation,visible_at,state) "
                    "SELECT topic,'workers',offset,1,0,'done' FROM records"
                )
                db.commit()
            broker.env["SPOOLTAIL_INDEX_MODE"] = args.mode
            recovered = broker.start()
            assert recovered == 0
            with closing(HTTPConnection(broker.address, timeout=30)) as client:
                request(client, "/stats")  # Warm TCP without touching work state.
                first, job = request(client, GROUP + "/claim", LEASE)
                assert job is None
                samples = {"empty_claim": [], "empty_stats": [], "claim": []}
                for i in range(args.samples):
                    empty, job = request(client, GROUP + "/claim", LEASE)
                    assert job is None
                    stats, queue = request(client, GROUP + "/stats")
                    assert queue["queue_depth"] == 0
                    _, receipt = request(
                        client,
                        "/topics/status/records",
                        {"task_id": f"new-{i}", "event_id": "start"},
                    )
                    claim, job = request(client, GROUP + "/claim", LEASE)
                    assert job["record"]["offset"] == receipt["offset"]
                    request(
                        client,
                        GROUP + "/settle",
                        {
                            "offset": receipt["offset"],
                            "generation": job["generation"],
                            "action": "ack",
                        },
                    )
                    samples["empty_claim"].append(empty)
                    samples["empty_stats"].append(stats)
                    samples["claim"].append(claim)
                return {
                    "acknowledged_at_restart": size,
                    "first_empty_claim_ms": first,
                    "samples_per_operation": args.samples,
                    "mode": args.mode,
                    **{
                        name: {
                            "p50_ms": statistics.median(times),
                            "p95_ms": sorted(times)[math.ceil(len(times) * 0.95) - 1],
                        }
                        for name, times in samples.items()
                    },
                }
        finally:
            broker.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary", type=Path, default=ROOT / "target/release/spooltail"
    )
    parser.add_argument("--mode", choices=("shared", "partitioned"), default="shared")
    parser.add_argument("--sizes", type=int, nargs="+", default=[1000, 10000, 100000])
    parser.add_argument("--samples", type=int, default=50)
    arguments = parser.parse_args()
    if min(*arguments.sizes, arguments.samples) < 1:
        parser.error("sizes and sample counts must be positive")
    print(json.dumps([run(arguments, n) for n in arguments.sizes], indent=2))
