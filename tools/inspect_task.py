#!/usr/bin/env python3
"""Read a Spooltail task timeline and queue summary. Requires SPOOLTAIL_DASHBOARD=1."""

import argparse
import json
import sys
from contextlib import closing
from datetime import UTC, datetime
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import quote, urlencode, urlsplit


def get(connection, path):
    # Do not follow redirects. Even GET on a different broker route may affect a cursor.
    connection.request("GET", path, headers={"Accept": "application/json"})
    with connection.getresponse() as response:
        if response.status != 200:
            hint = (
                " Check SPOOLTAIL_DASHBOARD=1 and the broker URL." if response.status == 404 else ""
            )
            raise RuntimeError(f"Broker returned HTTP {response.status}.{hint}")
        return json.load(response)


def timestamp(ms):
    if ms is None:
        return "time unknown"
    return (
        datetime.fromtimestamp(ms / 1000, UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def lease_line(lease, current, now_ms, show_reasons):
    state = lease["state"]
    deadline = lease["visible_at_ms"]
    if state == "pending":
        label = "lease expired" if current and deadline <= now_ms else "lease until"
        text = f"{label} {timestamp(deadline)}"
    elif state == "retry":
        if current and deadline <= now_ms:
            text = "retry eligible"
        else:
            text = f"retry from {timestamp(deadline)}" if deadline else "retry immediately"
    elif state == "dead":
        text = "dead letter"
        if lease.get("reason"):
            text += f" · {lease['reason']!r}" if show_reasons else " · reason hidden"
    elif state == "done":
        text = "settled"
    else:
        raise ValueError("unexpected lease state")
    return f"    {timestamp(lease['at_ms'])}  generation {lease['generation']:d} · {text}"


def timeline(read, args, now_ms):
    query = {"task_id": args.task_id}
    while True:
        page = read("/dashboard/api/tasks?" + urlencode(query))
        for row in page["items"]:
            if row["task_id"] != args.task_id:
                raise ValueError("unexpected task ID")
            topic = row["topic"]
            work = topic == args.work_topic
            status = row["event"].get("status")
            include_status = (
                topic == args.status_topic if args.status_topic else isinstance(status, str)
            )
            if not work and not include_status:
                continue
            line = (
                f"#{row['offset']:d}  {timestamp(row['accepted_at_ms'])}  "
                f"{topic!r} · partition {row['partition']:d} · event {row['event_id']!r}"
            )
            if isinstance(status, str):
                line += f" · status {status!r}"
            yield line
            if work:
                leases = [entry for entry in row["leases"] if entry["group"] == args.group]
                if not leases:
                    yield "    No recorded lease for this group"
                for i, lease in enumerate(leases):
                    yield lease_line(lease, i == 0, now_ms, args.show_reasons)
        cursor = page["next"]
        if cursor is None:
            return
        if type(cursor) is not int or cursor <= 0 or cursor >= query.get("before", 2**63):
            raise ValueError("invalid task cursor")
        query["before"] = cursor


def inspect(args):
    base = urlsplit(args.broker)
    if (
        base.scheme not in ("http", "https")
        or not base.hostname
        or base.username is not None
        or base.query
        or base.fragment
    ):
        raise RuntimeError("Expected an HTTP(S) broker URL without credentials, query or fragment.")
    if args.group in (".", "..") or args.work_topic in (".", ".."):
        raise RuntimeError("The work topic and group cannot be dot path segments.")
    client = HTTPSConnection if base.scheme == "https" else HTTPConnection
    work = quote(args.work_topic, safe="")
    group = quote(args.group, safe="")
    with closing(client(base.hostname, base.port, timeout=10)) as connection:

        def read(path):
            return get(connection, base.path.rstrip("/") + path)

        now_ms = read("/dashboard/api/overview")["at_ms"]
        queue = read(f"/topics/{work}/work/{group}/stats")
        oldest = queue["oldest_ready_age_ms"]
        age = f"{oldest:d} ms" if oldest is not None else "unknown" if queue["ready"] else "none"
        print(f"Task {args.task_id!r} · work {args.work_topic!r} · group {args.group!r}")
        print(
            f"Queue depth {queue['queue_depth']:d} · ready {queue['ready']:d} · leased {queue['leased']:d}"
            f" · delayed {queue['delayed']:d} · dead letters {queue['dead_lettered']:d}"
        )
        print(
            f"Oldest ready {age} · expired leases {queue['expired_leases']:d}"
            f" · retries in last minute {queue['retries_per_minute']:d}"
        )
        print("Retained events, newest first (UTC)")
        found = False
        for line in timeline(read, args, now_ms):
            print(line)
            found = True
        if not found:
            print("No matching retained events.")
            return 1
        return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task_id", help="Exact task ID")
    parser.add_argument("--broker", default="http://127.0.0.1:7474", help="Broker HTTP base URL")
    parser.add_argument("--work-topic", required=True)
    parser.add_argument("--group", required=True, help="Work group to inspect")
    parser.add_argument(
        "--status-topic", help="Only include this topic alongside work, otherwise show all statuses"
    )
    parser.add_argument(
        "--show-reasons",
        action="store_true",
        help="Include potentially sensitive dead-letter reasons",
    )
    args = parser.parse_args(argv)
    if not args.task_id or not args.work_topic or not args.group or args.status_topic == "":
        parser.error("Task IDs, topics and groups must be nonempty.")
    try:
        return inspect(args)
    except RuntimeError as exc:
        print(exc, file=sys.stderr)
    except (OSError, HTTPException):
        print("Broker unavailable. Check its address, TLS and listener.", file=sys.stderr)
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
        print(
            "Invalid broker URL or response. Check the broker version and dashboard configuration.",
            file=sys.stderr,
        )
    return 2


if __name__ == "__main__":
    sys.exit(main())
