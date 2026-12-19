"""Data-quality report straight from the catalog tables."""

from __future__ import annotations

from pathlib import Path

import duckdb


def _md_table(rows: list[tuple], headers: list[str]) -> str:
    if not rows:
        return "_none_\n"
    fmt = lambda x: f"{x:.2f}" if isinstance(x, float) else ("" if x is None else str(x))
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(fmt(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def build_report(con: duckdb.DuckDBPyConnection) -> str:
    status = con.execute("SELECT status, count(*), sum(n_rows) FROM ingest_ledger GROUP BY 1 ORDER BY 1").fetchall()
    signals = con.execute("""
        SELECT signal, count(*) AS segments, sum(n_rows) AS rows, max(width) AS width,
               median(rate_hz) AS median_hz, max(max_gap_s) AS worst_gap_s, max(nan_frac) AS max_nan_frac
        FROM signal_stats GROUP BY 1 ORDER BY 1
    """).fetchall()
    total = con.execute("SELECT count(*) FROM ingest_ledger").fetchone()[0]
    missing = con.execute("""
        WITH sigs AS (SELECT DISTINCT signal FROM signal_stats),
             segs AS (SELECT segment_id FROM ingest_ledger)
        SELECT s.signal, count(*) FROM sigs s CROSS JOIN segs g
        WHERE NOT EXISTS (SELECT 1 FROM signal_stats x WHERE x.signal = s.signal AND x.segment_id = g.segment_id)
        GROUP BY 1 ORDER BY 2 DESC
    """).fetchall()
    quarantine = con.execute("SELECT reason, signal, count(*) FROM quarantine GROUP BY 1, 2 ORDER BY 3 DESC").fetchall()
    gaps = con.execute("""
        SELECT segment_id, signal, max_gap_s FROM signal_stats
        WHERE max_gap_s > 5.0 / NULLIF(rate_hz, 0) ORDER BY max_gap_s DESC LIMIT 20
    """).fetchall()
    return "\n".join([
        "# Data-quality report\n",
        f"Segments in catalog: **{total}**\n",
        "## Segment status\n", _md_table(status, ["status", "segments", "rows"]),
        "## Signals\n", _md_table(signals, ["signal", "segments", "rows", "width", "median Hz", "worst gap s", "max NaN frac"]),
        "## Signals missing from some segments\n", _md_table(missing, ["signal", "segments missing it"]),
        "## Quarantine\n", _md_table(quarantine, ["reason", "signal", "count"]),
        "## Gaps longer than 5 sample periods\n", _md_table(gaps, ["segment", "signal", "gap s"]),
    ])
