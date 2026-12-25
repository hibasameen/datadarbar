"""The connector-stats archive keeps a day's total across server restarts."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import archive_connector_stats as a  # noqa: E402


def stats(started, **days):
    return {"started": started, "days": days}


def test_totals_survive_a_restart_and_never_go_down():
    runs = a.merge_runs([], stats("T1", **{"2026-12-26": {"connections:claude-ai": 5, "calls:query_sql": 9}}))
    # Same process, later the same day: counts have grown.
    runs = a.merge_runs(runs, stats("T1", **{"2026-12-26": {"connections:claude-ai": 8, "calls:query_sql": 9}}))
    # The server restarts and starts again from nothing.
    runs = a.merge_runs(runs, stats("T2", **{"2026-12-26": {"connections:claude-ai": 2},
                                              "2026-12-27": {"connections:codex-mcp-client": 1}}))
    # A stale answer from the first process must not lower anything.
    runs = a.merge_runs(runs, stats("T1", **{"2026-12-26": {"connections:claude-ai": 6}}))
    assert a.daily(runs) == [
        {"date": "2026-12-26", "metric": "calls:query_sql", "count": 9},
        {"date": "2026-12-26", "metric": "connections:claude-ai", "count": 10},
        {"date": "2026-12-27", "metric": "connections:codex-mcp-client", "count": 1},
    ]


def test_round_trip_through_the_files(tmp_path):
    runs = a.merge_runs([], stats("T1", **{"2026-12-26": {"calls:query_sql": 3}}))
    a.write_rows(tmp_path / "runs.csv", a.RUN_FIELDS, runs)
    again = a.merge_runs(a.read_rows(tmp_path / "runs.csv"), stats("T1", **{"2026-12-26": {"calls:query_sql": 4}}))
    assert a.daily(again) == [{"date": "2026-12-26", "metric": "calls:query_sql", "count": 4}]
