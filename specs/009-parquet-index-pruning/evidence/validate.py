#!/usr/bin/env python3
"""Validate the checked-in Parquet index-pruning evidence schema.

The real Catalog/S3 gate supplies timings and counters at release time, so this
validator intentionally checks structure, scenario coverage, and redaction
without requiring those deployment-specific values to be populated locally.
"""
from pathlib import Path
import re


EXPECTED_COLUMNS = [
    "Scenario", "Mode", "Warmups", "Repetitions", "P50 ms", "P95 ms",
    "Remote requests", "Bytes", "Selected pages", "Pruned pages",
    "Uncertain pages", "Rows", "Result equivalent", "Error/fallback",
]
EXPECTED_SCENARIOS = {
    "equality dictionary miss",
    "equality Bloom miss",
    "selective range page index",
    "absent/malformed index",
    "cancellation/early close",
}


def validate(text: str) -> list[str]:
    errors: list[str] = []
    table = next((line for line in text.splitlines() if line.startswith("| Scenario |")), "")
    if not table:
        return ["acceptance table header is missing"]
    columns = [part.strip() for part in table.strip("|").split("|")]
    if columns != EXPECTED_COLUMNS:
        errors.append(f"unexpected acceptance columns: {columns!r}")
    scenarios: set[str] = set()
    for line in text.splitlines():
        if not line.startswith("|") or line.startswith("|---") or line == table:
            continue
        cells = [part.strip() for part in line.strip("|").split("|")]
        if len(cells) != len(EXPECTED_COLUMNS):
            # Additional comparison tables may use a different schema; this
            # validator owns only the canonical acceptance matrix above.
            continue
        scenarios.add(cells[0])
    missing = EXPECTED_SCENARIOS - scenarios
    if missing:
        errors.append(f"missing scenarios: {sorted(missing)!r}")
    for secret in ("authorization", "Bearer ", "signed.example", "sig=", "password"):
        if secret.lower() in text.lower():
            errors.append(f"possible secret material in evidence: {secret}")
    if not re.search(r"go test .*PASS", text):
        errors.append("focused test result is not recorded")
    return errors

if __name__ == "__main__":
    evidence = Path(__file__).with_name("acceptance.md")
    if not evidence.exists():
        raise SystemExit(f"missing evidence file: {evidence}")
    errors = validate(evidence.read_text())
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"validated acceptance evidence: {evidence}")
