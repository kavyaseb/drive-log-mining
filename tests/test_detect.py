import numpy as np

from drivelog.catalog import connect
from drivelog.detect import build_events_report, merge_runs, run as detect, runs
from drivelog.ingest import run as ingest
from drivelog.silver import run as silver


def _all(raw, paths, **kw):
    q = lambda *_: None
    ingest(raw, paths.bronze, paths.catalog, log=q)
    silver(paths.bronze, paths.silver, paths.catalog, log=q)
    return detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=q, **kw)


def _events(paths):
    con = connect(paths.catalog)
    cols = [d[0] for d in con.execute("SELECT * FROM events LIMIT 0").description]
    return [dict(zip(cols, r)) for r in con.execute("SELECT * FROM events ORDER BY route_id, segment_num, t_start").fetchall()]


def test_runs_and_merge():
    m = np.array([0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 1, 1], bool)
    assert runs(m) == [(1, 3), (5, 6), (10, 12)]
    assert merge_runs(runs(m), gap=3) == [(1, 6), (10, 12)]


def test_routes_get_a_vehicle(raw, paths):
    _all(raw, paths)
    con = connect(paths.catalog)
    rows = dict(con.execute("SELECT route_id, vehicle FROM routes").fetchall())
    # synth: route 0 is highway with Toyota radar addresses, route 1 urban with Honda's
    assert sorted(rows.values()) == ["honda_civic", "toyota_rav4"]


def test_synthetic_script_is_detected(raw, paths):
    s = _all(raw, paths)
    assert (s.seen, s.built) == (4, 4)
    ev = _events(paths)
    by = {}
    for e in ev:
        by.setdefault((e["vehicle"], e["event_type"]), []).append(e)
    hw, city = "toyota_rav4", "honda_civic"
    # every segment brakes once at 6 m/s^2 (~1.3 s)
    assert len(by[(hw, "hard_brake")]) == 2 and len(by[(city, "hard_brake")]) == 2
    assert all(e["severity"] > 4.5 and e["duration_s"] >= 0.5 for e in by[(hw, "hard_brake")])
    # highway: one lane change near t0+8, a swerve at t0+52, tailgating 22-28 s, cut-in at ~41.5 s
    assert len(by[(hw, "lane_change")]) == 2
    assert len(by[(hw, "swerve")]) == 2
    tg = by[(hw, "tailgating")]
    assert len(tg) == 2 and all(e["duration_s"] >= 3 and e["min_headway_s"] < 0.8 for e in tg)
    ci = by[(hw, "cut_in")]
    assert len(ci) == 2 and all(e["severity"] > 10 and e["min_lead_dist"] < 30 for e in ci)
    # the urban route (27 mph) is too slow for swerve and tailgating rules
    assert (city, "swerve") not in by and (city, "tailgating") not in by
    # nothing unexpected
    assert set(t for _, t in by) <= {"hard_brake", "lane_change", "swerve", "cut_in", "tailgating"}
    assert len({e["event_id"] for e in ev}) == len(ev)


def test_detect_is_idempotent_and_ids_are_stable(raw, paths):
    _all(raw, paths)
    ids = [e["event_id"] for e in _events(paths)]
    s = detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=lambda *_: None)
    assert (s.built, s.skipped) == (0, 4)
    s = detect(paths.silver, paths.gold, paths.catalog, paths.bronze, force=True, log=lambda *_: None)
    assert s.built == 4
    assert [e["event_id"] for e in _events(paths)] == ids


def test_events_report(raw, paths):
    _all(raw, paths)
    md = build_events_report(connect(paths.catalog))
    assert "## Events per type" in md and "hard_brake" in md and "Top 5: cut_in" in md


def _cut_in_arrays(prev_m=40.0, new_m=20.0, rel=-1.0, yaw=0.0):
    import numpy as np
    n = 100
    dist = np.r_[np.full(50, prev_m), np.full(50, new_m)]
    track = np.r_[np.full(50, 530.0), np.full(50, 531.0)]
    speed = np.full(n, 25.0)
    return dist, track, speed, np.full(n, rel), np.full(n, yaw)


def test_cut_in_plausibility_filters():
    from drivelog.detect import detect_cut_ins
    d, tr, sp, rel, yaw = _cut_in_arrays()
    assert len(detect_cut_ins(d, tr, sp, [], rel, yaw)) == 1          # a closing car from 40 m to 20 m
    d, tr, sp, rel, yaw = _cut_in_arrays(prev_m=205.0)
    assert detect_cut_ins(d, tr, sp, [], rel, yaw) == []              # previous "lead" too far to trust
    d, tr, sp, rel, yaw = _cut_in_arrays(rel=3.0)
    assert detect_cut_ins(d, tr, sp, [], rel, yaw) == []              # new car pulls away: it was already there
    d, tr, sp, rel, yaw = _cut_in_arrays(yaw=4.0)
    assert detect_cut_ins(d, tr, sp, [], rel, yaw) == []              # on a curve
