from pathlib import Path

from drivelog.catalog import connect
from drivelog.ingest import run
from drivelog.quality import build_report

QUERIES = Path(__file__).resolve().parent.parent / "queries"


def test_fast_and_turning_query(raw, paths):
    run(raw, paths.bronze, paths.catalog, log=lambda *_: None)
    con = connect(paths.catalog)
    rows = con.execute((QUERIES / "fast_and_turning.sql").read_text()).fetchall()
    assert rows, "synthetic highway segments each contain a >5 deg lane change"
    assert all(r[3] > 60 and r[4] > 5 for r in rows)
    # only the highway route (route 0) is above 60 mph
    assert {r[0] for r in rows} == {con.execute("SELECT min(route_id) FROM ingest_ledger").fetchone()[0]}


def test_alignment_is_tight(raw, paths):
    run(raw, paths.bronze, paths.catalog, log=lambda *_: None)
    con = connect(paths.catalog)
    p50, p99, mx, missing = con.execute((QUERIES / "alignment_check.sql").read_text()).fetchone()
    assert mx <= 12.5 + 0.01  # steering runs at 80 Hz, so at most one period stale
    assert missing <= 4  # first few ms of each segment, before the first steering sample


def test_quality_report(raw, paths):
    run(raw, paths.bronze, paths.catalog, log=lambda *_: None)
    md = build_report(connect(paths.catalog))
    assert "CAN/speed" in md and "Segments in catalog: **4**" in md
