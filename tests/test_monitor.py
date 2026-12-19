"""Terminal dashboard checks using only the standard library."""

import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from tools import monitor

DISK = dict(free_bytes=1024, disk_reserve_bytes=2048, raw_journal_bytes=4, packed_journal_bytes=6)
ROW = dict(queue_depth=7, ready=4, leased=2, delayed=1, dead_lettered=3,
           retries_per_minute=2, oldest_ready_age_ms=65000)


def response(obj, status=200):
    stream = io.BytesIO(json.dumps(obj).encode())
    stream.status = status
    return stream


class MonitorTests(unittest.TestCase):
    def run_monitor(self, args, replies):
        out = io.StringIO()
        with patch.object(monitor, "HTTPConnection") as connect, redirect_stdout(out):
            client = connect.return_value
            client.getresponse.side_effect = replies
            code = monitor.main(args)
            requests = client.request.call_args_list
            self.assertTrue(all(c.args[0] == "GET" for c in requests))
            return code, out.getvalue(), [c.args[1] for c in requests]

    def test_explicit_queues_use_core_api_only(self):
        code, body, paths = self.run_monitor([
            "--broker", "http://localhost:7000/ops/", "--once",
            "--queue", "jobs/a", "worker #1", "--queue", "ops", "x\x1b[2J",
        ], [response(DISK), response(ROW), response(ROW)])
        self.assertEqual(code, 0)
        self.assertEqual(paths, [
            "/ops/stats", "/ops/topics/jobs%2Fa/work/worker%20%231/stats",
            "/ops/topics/ops/work/x%1B%5B2J/stats",
        ])
        self.assertNotIn("\x1b", body)
        self.assertIn("below reserve", body)
        self.assertIn("10.0 B", body)
        self.assertIn("1m", body)

    def test_paginated_discovery(self):
        code, body, paths = self.run_monitor(["--once"], [
            response(DISK),
            response(dict(items=[dict(ROW, topic="orders", group="a")], next="+%")),
            response(dict(items=[dict(ROW, topic="jobs", group="b")], next=None)),
        ])
        self.assertEqual(code, 0)
        self.assertEqual(paths[-1], "/dashboard/api/queues?after=%2B%25")
        self.assertIn("'orders' / 'a'", body)
        self.assertIn("'jobs' / 'b'", body)

    def test_no_redirect_and_no_zero_counts_on_error(self):
        code, body, paths = self.run_monitor(["--once"], [response({}, 302)])
        self.assertEqual(code, 2)
        self.assertEqual(paths, ["/stats"])
        self.assertIn("UNAVAILABLE", body)
        self.assertNotIn("Depth", body)
        code, body, _ = self.run_monitor(["--once"], [response(DISK), response({}, 404)])
        self.assertEqual(code, 2)
        self.assertIn("--queue TOPIC GROUP", body)

    def test_retry_then_stop(self):
        with patch.object(monitor.time, "sleep", side_effect=[None, KeyboardInterrupt]) as sleep:
            code, body, paths = self.run_monitor(["--interval", "3"], [
                OSError(), response(DISK), response(dict(items=[], next=None)),
            ])
        self.assertEqual(code, 0)
        self.assertIn("UNAVAILABLE", body)
        self.assertIn("No known queues", body)
        self.assertEqual(paths, ["/stats", "/stats", "/dashboard/api/queues"])
        sleep.assert_called_with(3)
