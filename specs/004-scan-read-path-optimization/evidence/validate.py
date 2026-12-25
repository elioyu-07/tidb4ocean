#!/usr/bin/env python3
"""Validate the required columns in perf-p3-read-path.md without judging speedups."""
from __future__ import annotations

import csv
import pathlib
import sys

REQUIRED = {
    "Scenario", "Mode", "Warmups", "Repetitions", "P50 ms", "P95 ms",
    "Remote requests", "Bytes", "Cache hits", "Cache misses", "Evictions",
    "Selected", "Pruned", "Uncertain", "Rows", "Result equivalent",
    "Error/fallback",
}


def main() -> int:
    path = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else pathlib.Path(__file__).with_name("perf-p3-read-path.md"))
    text = path.read_text(encoding="utf-8")
    all_lines = text.splitlines()
    try:
        header_index = next(i for i, line in enumerate(all_lines) if line.startswith("| Scenario | Mode |"))
    except StopIteration:
        header_index = -1
    lines = []
    if header_index >= 0:
        for line in all_lines[header_index:]:
            if line.startswith("|"):
                lines.append(line)
            elif lines:
                break
    if len(lines) < 3:
        raise SystemExit(f"{path}: no evidence table found")
    header = [item.strip() for item in lines[0].strip("|").split("|")]
    missing = REQUIRED.difference(header)
    if missing:
        raise SystemExit(f"{path}: missing columns: {', '.join(sorted(missing))}")
    rows = []
    for line in lines[2:]:
        values = [item.strip() for item in line.strip("|").split("|")]
        while len(values) > len(header) and values[-1] == "":
            values.pop()
        if len(values) != len(header):
            raise SystemExit(f"{path}: malformed evidence row: {line}")
        rows.append(dict(zip(header, values)))
    if not rows:
        raise SystemExit(f"{path}: no evidence rows")
    failures = [row for row in rows if row.get("Result equivalent") not in ("", "true", "TRUE", "yes", "YES")]
    if failures:
        raise SystemExit(f"{path}: result equivalence failed for {len(failures)} rows")
    print(f"validated {len(rows)} evidence rows with {len(header)} required columns")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
