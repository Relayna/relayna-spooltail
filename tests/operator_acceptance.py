"""Exercise opt-in monitoring on a real, disposable broker with no service dependencies."""
import json
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BINARY = Path("target/release/spooltail")
API = "/dashboard/api/"
WORK = "/topics/jobs/work/operators/"


@contextmanager
def broker(directory, mode, enabled, wakes=False):
    env = {k: v for k, v in os.environ.items() if not k.startswith("SPOOLTAIL_")}
    env.update(SPOOLTAIL_LISTEN="127.0.0.1:0", SPOOLTAIL_DATA=directory, SPOOLTAIL_INDEX_MODE=mode)
    if wakes:
        env["SPOOLTAIL_WAKE_DEFERRED"] = "1"
    if enabled:
        env["SPOOLTAIL_DASHBOARD"] = "1"
    with subprocess.Popen([BINARY], env=env, stdout=subprocess.PIPE, text=True) as process:
        try:
            first = process.stdout.readline().split()
            assert first and first[0] == "Listening", first
            url = "http://" + first[1]

            def request(path, body=None, status=200):
                req = Request(url + path, data=json.dumps(body).encode() if body is not None else None,
                              headers={"Content-Type": "application/json"})
                try:
                    response = urlopen(req, timeout=10)
                except HTTPError as exc:
                    response = exc
                with response:
                    assert response.status == status, (path, response.status, response.read())
                    if status == 200 and path.startswith(API):
                        assert response.headers["Cache-Control"] == "no-store"
                    if status == 200:
                        return json.load(response)

            yield url, request
        finally:
            process.terminate()
            process.wait(timeout=10)


def check(mode):
    with tempfile.TemporaryDirectory() as data:
        task = "invoice/<test> + ☕"
        event = {"task_id": task, "event_id": "received"}
        timeline = API + "tasks?" + urlencode({"task_id": task})
        with broker(data, mode, False) as (url, api):
            api(API + "overview", status=404)
            api("/dashboard/", status=404)
            offset = api("/topics/jobs/records", event)["offset"]
            lease = api(WORK + "claim", {"lease_ms": 60000})
            generation = lease["generation"]
            snapshot = subprocess.check_output([
                sys.executable, "tools/monitor.py", "--broker", url, "--once",
                "--queue", "jobs", "operators",
            ], text=True, timeout=10, env={**os.environ, "COLUMNS": "60"})
            assert "'jobs' / 'operators'" in snapshot
            assert "Depth 1  Ready 0  Leased 1  Delayed 0" in snapshot
            api(API + "queues", status=404)
        with broker(data, mode, True) as (url, api):
            for path, mime, marker in [
                ("/dashboard", "text/html", b"Spooltail"),
                ("/dashboard/app.js", "text/javascript", b"redrive"),
                ("/dashboard/style.css", "text/css", b"@media"),
                ("/dashboard/fonts/Manrope-4.505.woff2", "font/woff2", b"wOF2"),
                ("/dashboard/fonts/Manrope-OFL.txt", "text/plain", b"SIL Open Font License"),
            ]:
                with urlopen(url + path, timeout=5) as response:
                    assert response.headers.get_content_type() == mime
                    assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]
                    assert response.headers["X-Content-Type-Options"] == "nosniff"
                    assert marker in response.read()
            api("/dashboard/index.sqlite", status=404)
            assert api(API + "overview")["active_leases"] == 1
            assert api(timeline)["items"][0]["leases"][0]["at_ms"] is None
            queues = api(API + "queues")
            assert queues["items"][0]["leased"] == 1
            assert queues["capacity"]["usable_bytes"] > 0
            assert 0 <= queues["capacity"]["available_bytes"] <= queues["capacity"]["usable_bytes"]
            assert queues["capacity"]["usable_bytes"] == api(API + "overview")["capacity"]["usable_bytes"]
            filtered = api(API + "queues?topic=jobs&state=leased&min_depth=1&max_depth=1&q=OPER")
            assert filtered["items"] == queues["items"] and filtered["matching_queues"] == 1
            assert api(API + "queues?state=ready")["total_queue_depth"] == 0
            api(API + "queues?min_depth=4&max_depth=3", status=400)
            api(API + "queues?state=unknown", status=400)
            api(API + "queues?after=broken", status=400)
            api(API + "tasks?before=0", status=400)
            body = {"offset": offset, "generation": generation, "action": "dead-letter"}
            api(WORK + "settle", {**body, "reason": " "}, status=400)
            api(WORK + "settle", {**body, "reason": "No matching customer"})
            item, = api(API + "dead-letters")["items"]
            assert item["reason"] == "No matching customer" and item["task_id"] == task
            filtered = api(API + "dead-letters?" + urlencode({
                "topic": "jobs", "group": "operators", "state": "reason", "q": "CUSTOMER",
                "min_offset": offset, "max_offset": offset, "partition": 0,
            }))
            assert filtered["items"] == [item]
            assert api(API + "dead-letters?state=missing")["items"] == []
            assert api(API + "dead-letters?q=%25")["items"] == []
            inspect = [sys.executable, "tools/inspect_task.py", task, "--broker", url,
                       "--work-topic", "jobs", "--group", "operators"]
            report = subprocess.check_output(inspect, text=True)
            assert "dead letters 1" in report and "reason hidden" in report
            assert item["reason"] not in report
            assert item["reason"] in subprocess.check_output([*inspect, "--show-reasons"], text=True)
            assert api(API + "dead-letters")["items"] == [item]
            with ThreadPoolExecutor(max_workers=1) as pool:
                claim = pool.submit(api, WORK + "claim", {"lease_ms": 30000, "wait_ms": 3000})
                deadline = monotonic() + 2
                while not api(API + "overview")["waiting_workers"]:
                    assert monotonic() < deadline
                    sleep(0.02)
                redrive = WORK + f"dead-letters/{offset}/redrive"
                api(redrive, {"generation": generation + 1}, status=409)
                api(redrive, {"generation": generation})
                second = claim.result(timeout=3)
                assert second["generation"] > generation
            assert api(API + "dead-letters")["items"] == []
            api(WORK + "complete", {
                "offset": offset, "generation": second["generation"], "status_topic": "status",
                "event": {"task_id": task, "event_id": "end", "status": "completed"},
            })
            assert api(API + "overview")["published_total"] == 1
            streams = "/topics/status/streams/"
            record = api(streams + "audit/next")
            api(streams + "audit/commit", {"offset": record["offset"]})
            api(streams + "managed/members", {"member_id": "one", "lease_ms": 30000})
            consumers = api(API + "consumers")
            assert consumers["partition_counts"] == [{"partition": 0, "retained": 2}]
            assert consumers["partition_counts_by_topic"] == {"jobs": {"0": 1}, "status": {"0": 1}}
            plain, managed = consumers["items"]
            assert plain["partition"] is None and plain["lag"] == 0
            assert managed["member_id"] == "one" and managed["lag"] == 1
            assigned = api(API + "consumers?topic=status&q=ONE&partition=0&state=assigned&health=behind&min_lag=1")
            assert assigned["items"] == [managed]
            assert assigned["partition_counts"] == consumers["partition_counts"]
            assert api(API + "consumers?state=manual&partition=-1&health=caught-up")["items"] == [plain]
            assert api(API + "consumers?health=gap")["items"] == []
            for _ in range(2):
                matches = api(timeline + "&status=completed&topic=status&q=END&partition=0")
                assert [r["event_id"] for r in matches["items"]] == ["end"]
                assert api(timeline + "&status=Event")["items"][0]["event_id"] == "received"
                assert not api(timeline + "&status=running")["items"]
            api(API + "tasks?min_offset=3&max_offset=1", status=400)
        with broker(data, mode, True) as (_, api):
            assert not api(API + "tasks?status=absent")["items"]
            assert [r["event_id"] for r in api(API + "tasks?status=COMPLETED")["items"]] == ["end"]
            status, work = api(timeline)["items"]
            assert status["event"]["status"] == "completed"
            assert [lease["state"] for lease in work["leases"]] == ["done", "pending", "retry", "dead"]
            assert api(API + "overview")["published_total"] == 0
            restarted = api(API + "consumers")
            assert restarted["partition_counts"] == consumers["partition_counts"]
            assert restarted["partition_counts_by_topic"] == consumers["partition_counts_by_topic"]
        print(f"PASS operator API, initial opt-out, restart, leases, lag and redrive ({mode})")


def waiting(mode):
    work = "/topics/review.tasks/work/"
    tasks = API + "tasks?activity=waiting"
    with tempfile.TemporaryDirectory() as data:
        with broker(data, mode, True, wakes=True) as (_, api):
            event = {"task_id": "T7", "event_id": "request", "status": "queued"}
            offset = api("/topics/review.tasks/records", event)["offset"]
            for group in ("one", "two", "retry"):
                job = api(work + group + "/claim", {"lease_ms": 30000})
                api(work + group + "/settle", {
                    "offset": offset, "generation": job["generation"], "delay_ms": 60000,
                    "action": "retry" if group == "retry" else "defer",
                })
            assert api(API + "overview")["waiting_input"] == {"tasks": 1, "deliveries": 2}
            queues = api(API + "queues?state=waiting")["items"]
            assert [q["group"] for q in queues] == ["one", "two"]
            assert all(q["waiting_input"] == q["delayed"] == q["queue_depth"] == 1 for q in queues)
            assert api(tasks + "&group=retry")["items"] == []
            item, = api(tasks + "&group=two&topic=review.tasks&status=queued")["items"]
            wait, = item["waits"]
            assert wait["group"] == "two" and wait["wake_on_control"] and wait["deferrals"] == 1
            api(API + "tasks?activity=bad", status=400)
            feedback = {"task_id": "T7", "event_id": "answer", "payload": {"choice": "yes"}}
            api("/topics/other.feedback/records", feedback)
            assert api(tasks)["items"][0]["latest_feedback"] is None
        with broker(data, mode, True, wakes=True) as (_, api):
            assert len(api(tasks)["items"][0]["waits"]) == 2
            api("/topics/review.feedback/records", feedback)
            assert not api(tasks)["items"]
            assert not api(API + "overview")["waiting_input"]["tasks"]
            assert api(API + "tasks?activity=feedback&topic=review.feedback")["items"][0]["event"] == feedback
            item, = api(API + "tasks?task_id=T7&topic=review.tasks")["items"]
            assert [row["state"] for row in item["leases"]].count("woken") == 2
            for group in ("one", "two"):
                job = api(work + group + "/claim", {"lease_ms": 30000})
                assert job["deferrals"] == 1
                api(work + group + "/settle", {
                    "offset": offset, "generation": job["generation"], "delay_ms": 60000,
                    "action": "retry" if group == "one" else "defer",
                })
            item, = api(tasks)["items"]
            assert item["latest_feedback"]["event_id"] == "answer"
            wait, = item["waits"]
            assert wait["deferrals"] == 2 and wait["group"] == "two"
            api("/topics/review.cancel/records", {"task_id": "T7", "event_id": "cancel"})
            assert not api(tasks)["items"]
            assert len(api(API + "tasks?activity=cancel")["items"]) == 1
            assert api(work + "one/stats")["delayed"] == 1
        with broker(data, mode, True) as (_, api):
            job = api(work + "two/claim", {"lease_ms": 30000})
            api(work + "two/settle", {"offset": offset, "generation": job["generation"],
                                      "action": "defer", "delay_ms": 60000})
            assert not api(tasks)["items"][0]["waits"][0]["wake_on_control"]
        with broker(data, mode, True) as (_, api):
            assert api(tasks)["items"][0]["waits"][0]["deferrals"] == 3
        print(f"PASS deferred dashboard, feedback, cancellation, restart and explicit retries ({mode})")


if __name__ == "__main__":
    for index_mode in ("shared", "partitioned"):
        check(index_mode)
        waiting(index_mode)
