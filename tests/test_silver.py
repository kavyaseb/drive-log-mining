import numpy as np
import pyarrow.parquet as pq

from drivelog.catalog import connect
from drivelog.ingest import run as ingest
from drivelog.silver import TABLE, alignment_check, lead_per_scan, run as silver


def _build(raw, paths, **kw):
    ingest(raw, paths.bronze, paths.catalog, log=lambda *_: None)
    return silver(paths.bronze, paths.silver, paths.catalog, log=lambda *_: None, **kw)


def test_silver_grid_and_view(raw, paths):
    s = _build(raw, paths)
    assert (s.seen, s.built, s.empty) == (4, 4, 0)
    con = connect(paths.catalog)
    n, dt_min, dt_max = con.execute("""
        SELECT count(*), min(dt), max(dt) FROM (
          SELECT t - lag(t) OVER (PARTITION BY route_id, segment_num ORDER BY t) AS dt FROM vehicle_state_10hz)
    """).fetchone()
    assert abs(dt_min - 0.1) < 1e-6 and abs(dt_max - 0.1) < 1e-6
    assert n > 4 * 590  # ~60 s per segment at 10 Hz
    # every source is fresh: speed/IMU 100 Hz, steering 80 Hz, radar 20 Hz
    ages = con.execute("SELECT max(speed_age_ms), max(steer_age_ms), max(imu_age_ms), max(lead_age_ms) FROM vehicle_state_10hz").fetchone()
    assert ages[0] <= 10.01 and ages[1] <= 12.51 and ages[2] <= 10.01 and ages[3] <= 60


def test_silver_rerun_is_noop_and_force_rebuilds(raw, paths):
    _build(raw, paths)
    files = sorted((paths.silver / TABLE).glob("*.parquet"))
    before = {f: f.read_bytes() for f in files}
    s = silver(paths.bronze, paths.silver, paths.catalog, log=lambda *_: None)
    assert (s.built, s.skipped) == (0, 4)
    assert {f: f.read_bytes() for f in files} == before
    s = silver(paths.bronze, paths.silver, paths.catalog, force=True, log=lambda *_: None)
    assert s.built == 4


def test_silver_signals_make_physical_sense(raw, paths):
    _build(raw, paths)
    con = connect(paths.catalog)
    # synthetic hard brake: 6 m/s^2 ramp for ~1.3 s, seen in CAN accel and IMU x alike
    min_acc, min_ax = con.execute("SELECT min(accel_mps2), min(imu_ax) FROM vehicle_state_10hz").fetchone()
    assert min_acc < -4.5 and min_ax < -4.5
    corr = con.execute("SELECT corr(accel_mps2, imu_ax) FROM vehicle_state_10hz").fetchone()[0]
    assert corr > 0.9
    # yaw rate has the steering sign (left positive)
    assert con.execute("SELECT corr(steering_deg * speed_mps, yaw_rate_dps) FROM vehicle_state_10hz").fetchone()[0] > 0.8
    # lead track 528: 40 m, then 18 m (tailgating) from t0+22 to t0+28
    d_before, d_after = con.execute("""
        SELECT avg(lead_dist_m) FILTER (WHERE t - min_t BETWEEN 5 AND 15),
               avg(lead_dist_m) FILTER (WHERE t - min_t BETWEEN 23 AND 27)
        FROM (SELECT *, min(t) OVER (PARTITION BY route_id, segment_num) AS min_t FROM vehicle_state_10hz)
    """).fetchone()
    assert abs(d_before - 40) < 0.5 and abs(d_after - 18) < 0.5


def test_lead_picks_nearest_in_lane_track_per_scan():
    # two scans, tracks spread by a few ms inside each scan
    t = np.array([0.000, 0.003, 0.008, 0.050, 0.052, 0.058])
    v = np.full((6, 7), np.nan)
    v[:, 0] = [30, 20, 10, 25, 50, 12]   # dRel
    v[:, 1] = [0.2, -0.5, 3.5, 0.1, 0.0, -4]  # yRel: 10 m and 12 m tracks are next lane
    v[:, 2] = [-1, -2, 0, -3, 0, 0]
    v[:, 5] = [528, 529, 530, 528, 529, 530]
    scan_t, dist, rel, track = lead_per_scan(t, v)
    assert list(scan_t) == [0.0, 0.05]
    assert list(dist) == [20, 25] and list(rel) == [-2, -3] and list(track) == [529, 528]


def test_alignment_check_finds_brake_with_no_lag(raw, paths):
    _build(raw, paths)
    rows = alignment_check(paths.bronze, top=4)
    assert len(rows) == 4
    assert all(r["can_min_accel"] < -4 for r in rows)
    assert all(abs(r["xcorr_lag_ms"]) <= 20 for r in rows)


def test_missing_values_are_sql_null(raw, paths):
    _build(raw, paths)
    con = connect(paths.catalog)
    # first 0.1 s or so has no radar scan yet; it must be NULL, not NaN
    assert con.execute("SELECT count(*) FROM vehicle_state_10hz WHERE isnan(lead_dist_m)").fetchone()[0] == 0

