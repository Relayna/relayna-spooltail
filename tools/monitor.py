#!/usr/bin/env python3
"""Watch Spooltail queue health over read-only HTTP. No web UI required."""

import argparse
import json
import os
import shutil
import sys
import time
from contextlib import closing
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import quote, urlencode, urlsplit


def read(connection, path):
    # Never follow a redirect into a route that may change a cursor.
    connection.request("GET", path, headers={"Accept": "application/json"})
    with connection.getresponse() as response:
        if response.status == 404 and "/dashboard/api/queues" in path:
            raise RuntimeError("Queue discovery unavailable. Specify --queue TOPIC GROUP.")
        if response.status != 200:
            raise RuntimeError(f"Broker returned HTTP {response.status}.")
        return json.load(response)


def queues(get, selected):
    if selected:
        for topic, group in selected:
            path = f"/topics/{quote(topic, safe='')}/work/{quote(group, safe='')}/stats"
            yield topic, group, get(path)
        return
    # Optional discovery uses all pages. Explicit queues only need the core API.
    path = "/dashboard/api/queues"
    cursor = ""
    seen = set()
    while True:
        page = get(path + cursor)
        for row in page["items"]:
            yield row["topic"], row["group"], row
        token = page["next"]
        if token is None:
            break
        if not isinstance(token, str) or token in seen:
            raise ValueError("invalid cursor")
        seen.add(token)
        cursor = "?" + urlencode({"after": token})


def size(value):
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if value < 1024:
            break
        value /= 1024
    return f"{value:.1f} {unit}"


def age(ms):
    if ms is None:
        return "-"
    if ms < 1000:
        return f"{ms:d}ms"
    if ms < 60000:
        return f"{ms // 1000:d}s"
    if ms < 3600000:
        return f"{ms // 60000:d}m"
    return f"{ms // 3600000:d}h"


def snapshot(get, selected, width):
    stats = get("/stats")
    free, reserve = stats["free_bytes"], stats["disk_reserve_bytes"]
    journal = stats["raw_journal_bytes"] + stats["packed_journal_bytes"]
    lines = [
        f"Disk free {size(free)}   Reserve {size(reserve)}   Journal {size(journal)}",
    ]
    if free < reserve:
        lines.append("WARNING  Free disk below reserve")
    rows = []
    for topic, group, row in queues(get, selected):
        # repr escapes control characters and directional overrides in identifiers.
        name = f"{topic!r} / {group!r}"
        values = [f"{row[key]:d}" for key in (
            "queue_depth", "ready", "leased", "delayed", "dead_lettered", "retries_per_minute"
        )]
        values.append(age(row["oldest_ready_age_ms"]))
        rows.append((name, values))
    if not rows:
        return "\n".join(lines + ["No known queues. Use --queue TOPIC GROUP to inspect a pair."])
    headers = ["Depth", "Ready", "Leased", "Delayed", "Dead", "Retry/m", "Oldest"]
    widths = [max(map(len, col)) for col in zip(headers, *(v for _, v in rows))]
    label = "Topic / group"
    label_width = max(len(label), *(len(name) for name, _ in rows))
    lines.append("")
    if label_width + sum(widths) + len(headers) * 2 <= width:
        for name, values in [(label, headers), *rows]:
            lines.append(name.ljust(label_width) + "".join(
                "  " + value.rjust(n) for value, n in zip(values, widths)
            ))
    else:
        for name, values in rows:
            fields = [f"{key} {value}" for key, value in zip(headers, values)]
            lines.extend([name, "  " + "  ".join(fields[:4]), "  " + "  ".join(fields[4:])])
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="http://127.0.0.1:7474", help="Broker HTTP(S) base URL")
    parser.add_argument("--queue", nargs=2, action="append", metavar=("TOPIC", "GROUP"),
                        help="Repeat for each queue. Omit for discovery if the web dashboard is enabled.")
    parser.add_argument("--interval", type=int, default=2, help="Seconds between snapshots (default 2)")
    parser.add_argument("--once", action="store_true", help="Print one snapshot and exit")
    args = parser.parse_args(argv)
    if args.interval < 1:
        parser.error("--interval must be at least one second")
    if any(not s or s in (".", "..") for pair in args.queue or [] for s in pair):
        parser.error("Queue identifiers must be nonempty and cannot be dot segments")
    try:
        base = urlsplit(args.broker)
        port = base.port
        if (base.scheme not in ("http", "https") or not base.hostname
                or base.username is not None or base.query or base.fragment):
            raise ValueError
    except ValueError:
        parser.error("Expected an HTTP(S) broker URL without credentials, query or fragment")
    client = HTTPSConnection if base.scheme == "https" else HTTPConnection
    interactive = sys.stdout.isatty() and os.getenv("TERM") != "dumb" and not args.once
    mode = "Snapshot" if args.once else f"Every {args.interval}s  |  Ctrl+C to stop"
    try:
        while True:
            try:
                with closing(client(base.hostname, port, timeout=5)) as connection:
                    def get(path):
                        return read(connection, base.path.rstrip("/") + path)

                    body = snapshot(get, args.queue, shutil.get_terminal_size().columns)
                status = 0
            except (OSError, HTTPException, ValueError, KeyError, TypeError, RuntimeError) as exc:
                reason = str(exc) if isinstance(exc, RuntimeError) else "Check broker address and response."
                body = "UNAVAILABLE  " + reason
                status = 2
            prefix = "\033[2J\033[H" if interactive else ""
            print(f"{prefix}SPOOLTAIL  |  {time.strftime('%H:%M:%S')}  |  {mode}\n{body}\n", flush=True)
            if args.once:
                return status
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
