from pathlib import Path

import numpy as np

from drivelog.catalog import connect
from drivelog.ingest import run
from drivelog.layout import discover_segments
from drivelog.synth import _save


def _ingest(raw, paths, **kw):
    return run(raw, paths.bronze, paths.catalog, log=lambda *_: None, **kw)


def _bronze_snapshot(paths):
    return {p.relative_to(paths.bronze): p.read_bytes() for p in sorted(paths.bronze.rglob("*.parquet"))}


def test_ingest_builds_queryable_store(raw, paths):
    s = _ingest(raw, paths)
    assert (s.seen, s.ingested, s.quarantined_signals) == (4, 4, 0)
    con = connect(paths.catalog)
    assert con.execute("SELECT count(*) FROM ingest_ledger WHERE status='ok'").fetchone()[0] == 4
    assert con.execute("SELECT count(*) FROM sig_can_speed").fetchone()[0] == 4 * 6000
    assert con.execute("SELECT max(width) FROM signal_stats WHERE signal='CAN/wheel_speed'").fetchone()[0] == 4


def test_rerun_is_a_noop(raw, paths):
    _ingest(raw, paths)
    before = _bronze_snapshot(paths)
    s = _ingest(raw, paths)
    assert (s.ingested, s.skipped) == (0, 4)
    assert _bronze_snapshot(paths) == before


def test_changed_segment_is_reingested(raw, paths):
    _ingest(raw, paths)
    seg = discover_segments(raw)[0]
    t = np.load(seg.path / "processed_log/CAN/speed/t")
    _save(seg.path / "processed_log/CAN/speed/value", np.full((t.size, 1), 5.0))
    s = _ingest(raw, paths)
    assert (s.ingested, s.skipped) == (1, 3)


def test_bad_signals_are_quarantined_not_dropped(raw, paths):
    segs = discover_segments(raw)
    # truncated file
    (segs[0].path / "processed_log/IMU/gyro/value").write_bytes(b"\x93NUMPY garbage")
    # length mismatch
    _save(segs[1].path / "processed_log/CAN/radar/value", np.zeros((3, 3)))
    # time running backwards
    t = np.load(segs[2].path / "processed_log/CAN/steering_angle/t")
    t[100] = t[99] - 1
    _save(segs[2].path / "processed_log/CAN/steering_angle/t", t)

    s = _ingest(raw, paths)
    assert s.quarantined_signals == 3
    con = connect(paths.catalog)
    reasons = dict(con.execute("SELECT reason, count(*) FROM quarantine GROUP BY 1").fetchall())
    assert reasons == {"LOAD_ERROR": 1, "LENGTH_MISMATCH": 1, "NON_MONOTONIC_TIME": 1}
    statuses = sorted(r[0] for r in con.execute("SELECT status FROM ingest_ledger").fetchall())
    assert statuses == ["ok", "partial", "partial", "partial"]
    # the good signals of a partial segment still load
    assert con.execute(f"SELECT count(*) FROM sig_can_speed WHERE route_id = '{segs[0].route_id}' AND segment_num = {segs[0].segment_num}").fetchone()[0] == 6000


def test_crash_midway_then_rerun_completes(raw, paths, monkeypatch):
    import drivelog.ingest as ing
    real = ing.ingest_segment
    calls = {"n": 0}

    def flaky(seg, bronze):
        calls["n"] += 1
        if calls["n"] == 3:
            raise KeyboardInterrupt("simulated crash")
        return real(seg, bronze)

    monkeypatch.setattr(ing, "ingest_segment", flaky)
    monkeypatch.setattr(ing, "BATCH", 1)  # commit every segment, so exactly 2 survive the crash
    try:
        _ingest(raw, paths)
    except KeyboardInterrupt:
        pass
    monkeypatch.setattr(ing, "ingest_segment", real)
    s = _ingest(raw, paths)
    assert (s.ingested, s.skipped) == (2, 2)
    assert connect(paths.catalog).execute("SELECT count(*) FROM ingest_ledger").fetchone()[0] == 4


def test_crash_loses_only_the_open_batch(raw, paths, monkeypatch):
    """With batched commits, a crash rolls back the open batch; the rerun redoes just those."""
    import drivelog.ingest as ing
    real = ing.ingest_segment
    calls = {"n": 0}

    def flaky(seg, bronze):
        calls["n"] += 1
        if calls["n"] == 4:
            raise KeyboardInterrupt("simulated crash")
        return real(seg, bronze)

    monkeypatch.setattr(ing, "ingest_segment", flaky)
    monkeypatch.setattr(ing, "BATCH", 2)  # segments 1-2 committed, 3 pending when 4 crashes
    try:
        _ingest(raw, paths)
    except KeyboardInterrupt:
        pass
    monkeypatch.setattr(ing, "ingest_segment", real)
    s = _ingest(raw, paths)
    assert (s.ingested, s.skipped) == (2, 2)


def test_multi_track_radar_rate_and_gaps():
    """Radar: several tracks per 20 Hz scan, each track's timestamp jittered by a few ms."""
    from drivelog.ingest import signal_stats

    rng = np.random.default_rng(1)
    scans = np.arange(0, 60, 0.05)
    scans = scans[(scans < 30) | (scans >= 32.0)]  # one real 2 s dropout
    rows = []
    for s in scans:
        n = rng.integers(2, 7)                           # 2-6 tracks this scan
        jitter = np.sort(rng.choice([0, 0, 0.0028, 0.0083, 0.011], n))
        rows.extend(s + jitter)
    t = np.array(rows)
    st = signal_stats(t, np.zeros((t.size, 7)))
    assert 19 < st["rate_hz"] < 21
    assert abs(st["max_gap_s"] - 2.05) < 0.02             # the dropout, not a scan period
    # single-row 100 Hz signals are untouched by scan merging
    t100 = np.arange(0, 10, 0.01)
    assert abs(signal_stats(t100, np.zeros((t100.size, 1)))["rate_hz"] - 100) < 0.5
