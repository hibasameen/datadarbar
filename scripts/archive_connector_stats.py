#!/usr/bin/env python3
"""Archive the connector's daily totals, which the server keeps in memory only.

Run every few hours by .github/workflows/connector-stats.yml. Reads
https://mcp.adaad.org/stats and writes two CSVs into the directory given as
the first argument:

  runs.csv    one row per UTC day, server start and metric: the count that
              server process had reached when last seen. A restart (every
              deploy is one) begins a new set of rows for the same day.
  daily.csv   one row per UTC day and metric: the day's total, which is the
              sum of that day's rows in runs.csv.

Metrics:
  connections:<name>   an assistant opened a session, under the name it gave
                       for itself (claude-ai, codex-mcp-client, ...). An
                       assistant connects when it is added and again in later
                       chats, so this counts sessions, not people or installs.
  calls:<tool>         a tool was used.
  refused:<reason>     a request was turned away by a limit.
  requests:<kind>      other accepted requests.

What is lost: anything counted between the last run of this script and a
server restart. Running every three hours bounds that to three hours.

The address can be changed with ATLAS_STATS_URL.
"""
import csv
import json
import os
import sys
import urllib.request
from pathlib import Path

URL = os.environ.get("ATLAS_STATS_URL") or "https://mcp.adaad.org/stats"
RUN_FIELDS = ["date", "started", "metric", "count"]
DAILY_FIELDS = ["date", "metric", "count"]


def fetch(url):
    request = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "atlas-stats-archive"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def read_rows(path):
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_rows(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def merge_runs(existing, stats):
    """Lay the server's current totals over the archive.

    A server process only ever counts upwards, so for one day, start time and
    metric the larger figure is the later one. Rows from earlier processes
    are left as they are.
    """
    runs = {(r["date"], r["started"], r["metric"]): int(r["count"]) for r in existing}
    started = str(stats["started"])
    for day, counts in stats.get("days", {}).items():
        for metric, count in counts.items():
            key = (str(day), started, str(metric))
            runs[key] = max(runs.get(key, 0), int(count))
    return [dict(zip(RUN_FIELDS, (*key, count))) for key, count in sorted(runs.items())]


def daily(runs):
    totals = {}
    for r in runs:
        key = (r["date"], r["metric"])
        totals[key] = totals.get(key, 0) + int(r["count"])
    return [dict(zip(DAILY_FIELDS, (*key, count))) for key, count in sorted(totals.items())]


def main():
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "connector-stats")
    out.mkdir(parents=True, exist_ok=True)
    stats = fetch(URL)
    runs = merge_runs(read_rows(out / "runs.csv"), stats)
    write_rows(out / "runs.csv", RUN_FIELDS, runs)
    days = daily(runs)
    write_rows(out / "daily.csv", DAILY_FIELDS, days)
    latest = max((r["date"] for r in days), default=None)
    today = {r["metric"]: r["count"] for r in days if r["date"] == latest}
    print(f"{len(runs)} run rows, {len(days)} daily rows; server started {stats['started']}")
    if latest:
        print(f"{latest}: " + ", ".join(f"{m}={c}" for m, c in today.items()))


if __name__ == "__main__":
    main()
