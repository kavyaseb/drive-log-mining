import builtins

import pytest

from drivelog.catalog import connect
from drivelog.detect import run as detect
from drivelog.ingest import run as ingest
from drivelog.label import (CANDIDATE_FIELDS, build_candidates, evaluate, evaluation_report, read_csv, run_labelling,
                            wilson, write_csv)
from drivelog.silver import run as silver


@pytest.fixture
def built(raw, paths):
    q = lambda *_: None
    ingest(raw, paths.bronze, paths.catalog, log=q)
    silver(paths.bronze, paths.silver, paths.catalog, log=q)
    detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=q)
    return paths


def test_wilson_known_values():
    lo, hi = wilson(8, 10)
    assert round(lo, 3) == 0.490 and round(hi, 3) == 0.943
    lo, hi = wilson(0, 5)
    assert lo == 0.0 and round(hi, 3) == 0.434
    assert wilson(0, 0) != wilson(0, 0)  # nan


def test_candidates_are_deterministic_and_mixed(built):
    con = connect(built.catalog)
    a = build_candidates(con, built.silver, n=40, seed=0)
    b = build_candidates(con, built.silver, n=40, seed=0)
    assert a == b
    sources = {c["source"] for c in a}
    assert sources == {"event", "near_miss", "random"}
    n_events = con.execute("SELECT count(*) FROM events").fetchone()[0]
    assert sum(c["source"] == "event" for c in a) == n_events
    # 4 short synthetic segments full of scripted events leave room for only a few calm windows
    assert len(a) <= 40 and len({c["candidate_id"] for c in a}) == len(a)
    assert build_candidates(con, built.silver, n=40, seed=1) != a  # seed matters for the sampled part
    # random windows never overlap an event
    ev = [(c["route_id"], c["segment_num"], c["t_start"], c["t_end"]) for c in a if c["source"] == "event"]
    for c in a:
        if c["source"] == "random":
            assert not any(r == c["route_id"] and s == c["segment_num"] and c["t_start"] < e1 and s0 < c["t_end"]
                           for r, s, s0, e1 in ev)


def test_labelling_resumes_and_redo(built, tmp_path):
    con = connect(built.catalog)
    cands = build_candidates(con, built.silver, n=30, seed=0)
    cpath, lpath = tmp_path / "candidates.csv", tmp_path / "labels.csv"
    write_csv(cpath, cands, CANDIDATE_FIELDS)
    # first session: label one as real (default type, default severity, a note), one as not, then quit
    answers = iter(["y", "", "", "looks right", "n", "", "", "q"])
    s = run_labelling(con, cpath, lpath, tmp_path / "plots", opener=None, ask=lambda _: next(answers), show=lambda *_: None)
    assert s["labelled"] == 2 and s["remaining"] == len(cands) - 2
    rows = read_csv(lpath)
    assert [r["is_event"] for r in rows] == ["1", "0"]
    assert rows[0]["true_type"] == cands[0]["event_type"] and rows[0]["severity"] == "2" and rows[0]["note"] == "looks right"
    assert rows[1]["true_type"] == "none"
    assert (tmp_path / "plots" / f"{cands[0]['candidate_id']}.png").exists()
    # second session starts at the third candidate
    seen = []
    def ask(prompt):
        return "q"
    run_labelling(con, cpath, lpath, tmp_path / "plots", opener=None, ask=ask, show=seen.append)
    assert any(cands[2]["candidate_id"] in m for m in seen)
    # redo the first one as a sensor glitch
    answers = iter(["n", "sensor_glitch", "radar dropout"])
    run_labelling(con, cpath, lpath, tmp_path / "plots", opener=None, redo=cands[0]["candidate_id"],
                  ask=lambda _: next(answers), show=lambda *_: None)
    res = evaluate(cands, read_csv(lpath))
    assert res["n_labelled"] == 2
    assert [g[0] for g in res["glitches"]] == [cands[0]["candidate_id"]]


def test_evaluate_math():
    cands = [dict(candidate_id=f"e{i}", source="event", event_type="hard_brake", route_id="r", segment_num="0", t_start="0") for i in range(10)]
    cands += [dict(candidate_id="m0", source="near_miss", event_type="moderate_brake", route_id="r", segment_num="0", t_start="0"),
              dict(candidate_id="r0", source="random", event_type="", route_id="r", segment_num="0", t_start="0"),
              dict(candidate_id="r1", source="random", event_type="", route_id="r", segment_num="0", t_start="0")]
    labels = [dict(candidate_id=f"e{i}", is_event="1" if i < 8 else "0", true_type="hard_brake" if i < 8 else "none") for i in range(10)]
    labels += [dict(candidate_id="m0", is_event="1", true_type="hard_brake"),
               dict(candidate_id="r0", is_event="1", true_type="hard_brake"),
               dict(candidate_id="r1", is_event="0", true_type="none")]
    res = evaluate(cands, labels)
    hb = res["rules"]["hard_brake"]
    assert (hb["labelled"], hb["tp"], hb["missed"]) == (10, 8, 2)
    assert hb["precision"] == 0.8 and round(hb["precision_ci"][0], 3) == 0.490
    assert hb["recall"] == 0.8
    assert res["random"]["with_event"] == 1 and res["random"]["labelled"] == 2
    assert res["confusion"][("hard_brake", "hard_brake")] == 8 and res["confusion"][("(near_miss)", "hard_brake")] == 1
    md = evaluation_report(res)
    assert "13 of 13 candidates labelled" in md and "80%" in md
