"""Enforce >95% changed-line coverage independently for broker, CLI and Python SDK."""

import argparse
import re
import subprocess
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path


def changes(diff):
    result = defaultdict(set)
    for line in diff.splitlines():
        if line.startswith("+++ b/"):
            path = line[6:]
        elif match := re.match(r"@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", line):
            start = int(match[1])
            count = int(match[2] or 1)
            if count:
                result[path].update(range(start, start + count))
    return result


def rust_lines(report):
    lines = defaultdict(dict)
    for row in report.read_text().splitlines():
        if row.startswith("SF:"):
            path = Path(row[3:]).resolve()
            name = str(path.relative_to(Path.cwd())) if path.is_relative_to(Path.cwd()) else None
        elif row.startswith("DA:") and name:
            number, hits, *_ = row[3:].split(",")
            lines[name][int(number)] = int(hits) > 0
    return lines


def python_lines(report):
    lines = {}
    for entry in ET.parse(report).iter("class"):
        # CI measures the installed wheel. Its package paths match the source.
        _, package, suffix = entry.attrib["filename"].rpartition("relayna_spooltail/")
        if package:
            lines["python/src/" + package + suffix] = {
                int(row.attrib["number"]): int(row.attrib["hits"]) > 0 for row in entry.iter("line")
            }
    return lines


def check(label, patch, coverage):
    covered = total = 0
    missing = []
    for path, changed in sorted(patch.items()):
        if path not in coverage:
            missing.append(path)
            continue
        lines = coverage[path]
        for number in sorted(changed.intersection(lines)):
            total += 1
            if lines[number]:
                covered += 1
            else:
                print(f"Uncovered {path}:{number}")
    if missing:
        print("Missing coverage for", *missing)
        return False
    if total:
        print(f"{label} changed lines covered {covered}/{total} ({covered / total:.2%})")
        return covered * 100 > total * 95
    print(f"{label} has no changed executable lines")
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="Base commit to compare with the current tree")
    parser.add_argument("--reports", type=Path, default=Path("coverage"))
    args = parser.parse_args()
    patch = changes(
        subprocess.check_output(
            [
                "git",
                "diff",
                "--no-color",
                "--no-renames",
                "--unified=0",
                args.base,
                "--",
                "src",
                "python/src",
                "cli/src",
            ],
            text=True,
        )
    )
    rust = {
        p: lines for p, lines in patch.items()
        if p.startswith("src/") and p.endswith(".rs") and not p.endswith("/tests.rs")
    }
    cli = {p: lines for p, lines in patch.items() if p.startswith("cli/src/") and p.endswith(".rs")}
    python = {p: lines for p, lines in patch.items() if p.endswith(".py") and "/_wire/" not in p}
    broker_ok = check("Rust", rust, rust_lines(args.reports / "rust.lcov"))
    sdk_ok = check("Python", python, python_lines(args.reports / "python.xml"))
    cli_ok = check("CLI", cli, rust_lines(args.reports / "cli.lcov"))
    if not broker_ok or not sdk_ok or not cli_ok:
        raise SystemExit("Each changed component must exceed 95% line coverage")


if __name__ == "__main__":
    main()
