"""Publish, lease, complete and resume one task on a local Spooltail broker."""

import json
import sys
from urllib.request import Request, urlopen
from uuid import uuid4


def post(url, **body):
    request = Request(
        url,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def main(base_url):
    # Isolate each run so this example never claims another worker's tasks.
    task = uuid4().hex
    work = f"{base_url}/topics/demo.tasks.{task}"
    workers = f"{work}/work/workers"
    status = f"{base_url}/topics/demo.status"

    post(f"{work}/records", task_id=task, event_id="queued")
    lease = post(f"{workers}/claim", lease_ms=30_000, wait_ms=5_000)
    if lease is None:
        raise SystemExit("No task available before the wait expired.")
    print(f"Claimed {task} at offset {lease['record']['offset']}")

    post(f"{status}/records", task_id=task, event_id="started", status="running")
    receipt = post(
        f"{workers}/complete",
        offset=lease["record"]["offset"],
        generation=lease["generation"],
        status_topic="demo.status",
        event={"task_id": task, "event_id": "done", "status": "completed"},
    )
    print(f"Completed at offset {receipt['offset']}")

    # The reader saw 'started' before it disconnected. A completed task ends
    # this SSE response. A live client should also handle gaps and reconnects.
    resume = Request(
        f"{status}/tasks/{task}/events", headers={"Last-Event-ID": "started"}
    )
    with urlopen(resume, timeout=10) as stream:
        print(stream.read().decode())


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:7474")
