"""REPORTING — checks the exchange's CSV log against the rate limit. Used by demo.py and tests."""

import csv
from collections import Counter
from pathlib import Path


def read_log(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def max_in_any_window(times: list[float], window_s: float) -> int:
    """Largest number of events inside any half-open window [t, t + window_s).

    Two pointers over the sorted times: O(n log n) for the sort, O(n) for the scan.
    Two events exactly `window_s` apart are NOT in the same window.
    """
    times = sorted(times)
    best = start = 0
    for end, t in enumerate(times):
        while t - times[start] >= window_s:
            start += 1
        best = max(best, end - start + 1)
    return best


def per_second(rows: list[dict[str, str]]) -> list[tuple[int, Counter]]:
    """Counts of each action type in consecutive one-second buckets, for display."""
    buckets: dict[int, Counter] = {}
    for row in rows:
        buckets.setdefault(int(float(row["elapsed_s"])), Counter())[row["action"]] += 1
    return sorted(buckets.items())
