import json

from drivelog.catalog import connect
from drivelog.detect import run as detect
from drivelog.explorer import SPARK_POINTS, export, spark
from drivelog.ingest import run as ingest
from drivelog.silver import run as silver


def test_spark_downsamples_and_keeps_gaps():
    assert spark([1, 2, 3, 4], n=2) == [1.5, 3.5]
    assert spark([None, None, 5.0, 7.0], n=2) == [None, 6.0]
    assert len(spark(list(range(100)))) == SPARK_POINTS and spark([]) == []


def test_export_explorer(raw, paths, tmp_path):
    q = lambda *_: None
    ingest(raw, paths.bronze, paths.catalog, log=q)
    silver(paths.bronze, paths.silver, paths.catalog, log=q)
    detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=q)
    con = connect(paths.catalog, read_only=True)
    n_events = con.execute("SELECT count(*) FROM events").fetchone()[0]
    out = tmp_path / "explorer"
    s = export(con, out, agent_eval=None)
    assert s["events"] == n_events > 0
    events = json.loads((out / "events.json").read_text())
    header, rows = events[0], events[1:]
    assert header["header"] and header["detector_version"] and sum(header["hours"].values()) > 0
    assert header["agent"] == []
    assert len(rows) == n_events and len({r["id"] for r in rows}) == n_events
    first = rows[0]
    assert {"id", "type", "car", "route", "segment", "t0", "t1", "sev", "surprise", "sources", "spark",
            "description", "stats", "version"} <= set(first)
    assert first["surprise"] is None  # no ranking was run
    assert first["sources"] and 0 < len(first["spark"]) <= SPARK_POINTS
    series = {r["id"]: r for r in json.loads((out / "series.json").read_text())}
    assert set(series) == {r["id"] for r in rows}
    sr = series[first["id"]]
    assert len(sr["t_rel"]) == len(sr["speed_mph"]) == len(sr["lead_dist_m"]) > 10
    assert sr["t_rel"][0] < 0 < sr["t_rel"][-1]  # padded on both sides of the event
