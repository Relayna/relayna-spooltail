"""Isolated tests for the read-only operator command."""

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from tools import inspect_task

TASK = "invoice/<test> + ☕"
ARGS = [TASK, "--work-topic", "jobs/a", "--group", "worker #1"]
QUEUE = {
    "queue_depth": 3,
    "ready": 1,
    "leased": 1,
    "delayed": 1,
    "dead_lettered": 1,
    "oldest_ready_age_ms": 765,
    "expired_leases": 0,
    "retries_per_minute": 2,
}


def event(topic="jobs/a", offset=12, **fields):
    return {
        "task_id": TASK,
        "topic": topic,
        "offset": offset,
        "partition": 2,
        "event_id": "received",
        "accepted_at_ms": 1000,
        "leases": [],
        "event": {"payload": "secret", **fields},
    }


def lease(state, deadline=0, **fields):
    return {
        "group": "worker #1",
        "generation": 4,
        "state": state,
        "at_ms": None,
        "visible_at_ms": deadline,
        **fields,
    }


def response(body, status=200):
    stream = io.BytesIO(json.dumps(body).encode())
    stream.status = status
    return stream


class InspectorTests(unittest.TestCase):
    def run_cli(self, args, replies):
        out, err = io.StringIO(), io.StringIO()
        with (
            patch.object(inspect_task, "HTTPConnection") as connect,
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            client = connect.return_value
            client.getresponse.side_effect = replies
            result = inspect_task.main(args)
            self.assertTrue(all(c.args[0] == "GET" for c in client.request.call_args_list))
            paths = [c.args[1] for c in client.request.call_args_list]
            return result, out.getvalue(), err.getvalue(), paths

    def query(self, *pages, args=ARGS, queue=QUEUE):
        return self.run_cli(
            args, [response({"at_ms": 5000}), response(queue), *map(response, pages)]
        )

    def test_paginated_timeline_scopes_group_and_status_and_hides_sensitive_data(self):
        work = event()
        work["leases"] = [
            lease("pending", 7000, group="private"),
            lease("dead", reason="secret"),
            lease("pending", 6000),
            lease("retry", 3000),
        ]
        code, text, err, paths = self.query(
            {
                "items": [
                    event("audit", 40, status="secret"),
                    event("status", 27, status="failed"),
                ],
                "next": 27,
            },
            {"items": [work], "next": None},
            args=[*ARGS, "--status-topic", "status", "--broker", "http://localhost:7474/prefix/"],
        )
        self.assertEqual((code, err), (0, ""))
        lookup = "/prefix/dashboard/api/tasks?task_id=invoice%2F%3Ctest%3E+%2B+%E2%98%95"
        self.assertEqual(
            paths,
            [
                "/prefix/dashboard/api/overview",
                "/prefix/topics/jobs%2Fa/work/worker%20%231/stats",
                lookup,
                lookup + "&before=27",
            ],
        )
        self.assertIn("ready 1 · leased 1 · delayed 1 · dead letters 1", text)
        self.assertIn("Oldest ready 765 ms", text)
        self.assertIn("status 'failed'", text)
        self.assertIn("generation 4 · dead letter · reason hidden", text)
        self.assertIn("time unknown", text)
        self.assertIn("retry from 1970-01-01T00:00:03.000Z", text)
        self.assertNotIn("lease expired", text)
        self.assertNotIn("secret", text)
        self.assertNotIn("private", text)

    def test_missing_lease_and_absent_dead_letter_reason(self):
        row = event()
        row["leases"] = [lease("dead")]
        page = {"items": [row, event(offset=5)], "next": None}
        code, text, _, _ = self.query(page)
        self.assertEqual(code, 0)
        self.assertIn("No recorded lease for this group", text)
        self.assertIn("generation 4 · dead letter", text)
        self.assertNotIn("reason hidden", text)

    def test_reject_wrong_task_and_unknown_lease_state(self):
        for change in [{"task_id": "other"}, {"leases": [lease("invalid")]}]:
            row = {**event(), **change}
            code, _, err, _ = self.query({"items": [row], "next": None})
            self.assertEqual(code, 2)
            self.assertIn("Invalid broker", err)

    def test_dead_letter_reason_is_opt_in_and_terminal_controls_are_escaped(self):
        row = event()
        row["leases"] = [lease("dead", reason="missing\n\x1b[1mfile")]
        _, text, _, _ = self.query({"items": [row], "next": None}, args=[*ARGS, "--show-reasons"])
        self.assertIn(r"missing\n\x1b[1mfile", text)
        self.assertNotIn("secret", text)

    def test_broker_time_classifies_expiry_and_retry_eligibility(self):
        for state, deadline, expected in [
            ("pending", 5000, "lease expired"),
            ("pending", 9000, "lease until"),
            ("retry", 9000, "retry from"),
            ("retry", 3000, "retry eligible"),
            ("done", 0, "settled"),
        ]:
            with self.subTest(state=state, deadline=deadline):
                row = event()
                row["leases"] = [lease(state, deadline)]
                code, text, _, _ = self.query(
                    {"items": [event("status", 21, status="running"), row], "next": None}
                )
                self.assertEqual(code, 0)
                self.assertIn("status 'running'", text)
                self.assertIn(expected, text)

    def test_no_matching_events_and_unknown_ready_age(self):
        code, text, _, _ = self.query(
            {"items": [event("audit")], "next": None},
            queue={**QUEUE, "oldest_ready_age_ms": None},
        )
        self.assertEqual(code, 1)
        self.assertIn("No matching retained events", text)
        self.assertIn("Oldest ready unknown", text)

    def test_stop_on_repeated_cursor_without_exposing_broker_errors(self):
        page = {"items": [], "next": 123}
        code, _, err, paths = self.query(page, page)
        self.assertEqual((code, len(paths)), (2, 4))
        self.assertIn("Invalid broker", err)
        for status in [302, 404, 500]:
            code, _, err, paths = self.run_cli(ARGS, [response({"error": "secret"}, status)])
            self.assertEqual((code, len(paths)), (2, 1))
            self.assertIn(f"HTTP {status}", err)
            self.assertNotIn("secret", err)
            if status == 404:
                self.assertIn("SPOOLTAIL_DASHBOARD=1", err)

    def test_reject_credentials_and_unusable_broker_urls(self):
        for url in ["http://user:secret@example.com", "file:///tmp", "http://host?token=secret"]:
            code, _, err, paths = self.run_cli([*ARGS, "--broker", url], [])
            self.assertEqual((code, paths), (2, []))
            self.assertNotIn("secret", err)
        code, _, err, paths = self.run_cli([*ARGS, "--work-topic", ".."], [])
        self.assertEqual((code, paths), (2, []))
        with self.assertRaises(SystemExit):
            self.run_cli([*ARGS, "--group", ""], [])
        code, _, err, _ = self.run_cli(ARGS, [TimeoutError()])
        self.assertEqual(code, 2)
        self.assertIn("unavailable", err)


if __name__ == "__main__":
    unittest.main()
