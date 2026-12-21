import numpy as np
import pyarrow.parquet as pq
import pytest

pytest.importorskip("sklearn")

from drivelog.catalog import connect
from drivelog.detect import run as detect
from drivelog.ingest import run as ingest
from drivelog.rank import FEATURES, compare, run as rank, to_candidates, top_unflagged
from drivelog.silver import run as silver


def _all(raw, paths):
    q = lambda *_: None
    ingest(raw, paths.bronze, paths.catalog, log=q)
    silver(paths.bronze, paths.silver, paths.catalog, log=q)
    detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=q)
    return rank(paths.silver, paths.gold, paths.catalog, paths.bronze)


def test_scores_are_finite_and_deterministic(raw, paths):
    s = _all(raw, paths)
    assert s.seconds > 100 and set(s.by_vehicle) == {"toyota_rav4", "honda_civic"}
    out = paths.gold / "surprise" / "surprise.parquet"
    a = pq.read_table(out)
    for k in FEATURES + ["score", "pct"]:
        assert np.isfinite(a.column(k).to_numpy()).all(), k
    assert rank(paths.silver, paths.gold, paths.catalog, paths.bronze).skipped  # idempotent
    rank(paths.silver, paths.gold, paths.catalog, paths.bronze, force=True)
    b = pq.read_table(out)
    assert a.column("score").to_pylist() == b.column("score").to_pylist()


def test_scripted_events_rank_near_the_top(raw, paths):
    _all(raw, paths)
    con = connect(paths.catalog)
    # the hardest synthetic brake (6 m/s^2) is among each car's most surprising seconds
    worst = con.execute("""
        SELECT s.vehicle, max(s.pct) FROM surprise s JOIN events e
          ON s.route_id = e.route_id AND s.segment_num = e.segment_num AND s.t < e.t_end AND s.t + 1 > e.t_start
        WHERE e.event_type = 'hard_brake' GROUP BY 1""").fetchall()
    assert len(worst) == 2 and all(p >= 90 for _, p in worst)
    res = compare(con, ks=(5,))
    # the script packs five events into each minute, so the very top should mostly be them
    assert res["precision_at"][5] >= 0.6
    found = top_unflagged(con, n=3)
    assert all(d["route_id"] for d in found)
    c = to_candidates(found)
    assert len({x["candidate_id"] for x in c}) == len(c) and all(x["source"] == "surprise" for x in c)
