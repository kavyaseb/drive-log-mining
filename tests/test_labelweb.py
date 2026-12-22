import json

from drivelog.catalog import connect
from drivelog.detect import run as detect
from drivelog.ingest import run as ingest
from drivelog.label import CANDIDATE_FIELDS, LABEL_FIELDS, build_candidates, evaluate, read_csv, write_csv
from drivelog.labelweb import describe, export, import_answers, question, to_label_row
from drivelog.silver import run as silver


def test_to_label_row_matches_terminal_format():
    yes = to_label_row({"candidate_id": "a", "is_event": True, "true_type": "hard_brake", "severity": 3,
                        "note": " sudden\nstop ", "labeled_at": "2026-12-22T03:00:00Z"})
    assert yes == {"candidate_id": "a", "is_event": 1, "true_type": "hard_brake", "severity": "3",
                   "note": "sudden stop", "labeled_at": "2026-12-22T03:00:00Z"}
    no = to_label_row({"candidate_id": "b", "is_event": False, "true_type": "none", "severity": 2, "labeled_at": "t"})
    assert no["is_event"] == 0 and no["true_type"] == "none" and no["severity"] == ""
    glitch = to_label_row({"candidate_id": "c", "is_event": False, "true_type": "sensor_glitch", "labeled_at": "t"})
    assert glitch["true_type"] == "sensor_glitch" and glitch["severity"] == ""
    # unsure, missing id, unknown type
    assert to_label_row({"candidate_id": "d", "is_event": None}) is None
    assert to_label_row({"is_event": True}) is None
    assert to_label_row({"candidate_id": "e", "is_event": True, "true_type": "banana"})["true_type"] == "other"


def test_import_reads_db_export_skips_unsure_and_dedupes(tmp_path):
    labels = tmp_path / "labels.csv"
    rows = [
        {"candidate_id": "a", "is_event": True, "true_type": "swerve", "severity": 2, "note": "", "labeled_at": "2026-12-22T03:01:00Z"},
        {"candidate_id": "b", "is_event": None, "true_type": "", "severity": None, "note": "", "labeled_at": "2026-12-22T03:02:00Z"},
        {"candidate_id": "zz", "is_event": False, "true_type": "none", "labeled_at": "2026-12-22T03:03:00Z"},
    ]
    # the shape db_query writes: one wrapped document per line
    text = "\n".join(json.dumps({"notice": "data", "id": r["candidate_id"], "data": r, "version": 1}) for r in rows)
    s = import_answers(text, labels, known_ids={"a", "b"})
    assert s == {"added": 1, "unsure": 1, "already": 0, "unknown": 1}
    got = read_csv(labels)
    assert list(got[0].keys()) == LABEL_FIELDS and got[0]["candidate_id"] == "a" and got[0]["is_event"] == "1"
    # importing the same export again adds nothing; a changed answer (new time) is appended and wins
    assert import_answers(text, labels, known_ids={"a", "b"})["added"] == 0
    changed = json.dumps([{**rows[0], "is_event": False, "true_type": "none", "labeled_at": "2026-12-22T04:00:00Z"}])
    assert import_answers(changed, labels)["added"] == 1
    assert [r["is_event"] for r in read_csv(labels)] == ["1", "0"]


def test_imported_labels_feed_evaluate(tmp_path):
    cands = [{"candidate_id": "e1", "source": "event", "event_type": "hard_brake", "route_id": "r", "segment_num": "0",
              "vehicle": "v", "t_start": "1", "t_end": "2"},
             {"candidate_id": "e2", "source": "event", "event_type": "hard_brake", "route_id": "r", "segment_num": "0",
              "vehicle": "v", "t_start": "5", "t_end": "6"}]
    labels = tmp_path / "labels.csv"
    answers = [{"candidate_id": "e1", "is_event": True, "true_type": "hard_brake", "severity": 2, "labeled_at": "1"},
               {"candidate_id": "e2", "is_event": False, "true_type": "none", "labeled_at": "2"}]
    import_answers(json.dumps(answers), labels)
    res = evaluate(cands, read_csv(labels))
    assert res["n_labelled"] == 2 and res["rules"]["hard_brake"]["precision"] == 0.5


def test_describe_says_what_the_numbers_show():
    t = [round(-2 + 0.2 * k, 1) for k in range(31)]                     # -2 .. 4 s
    mph = [40 - max(0, x) * 10 for x in t]                               # 40 -> 0 mph over the span
    acc = [-4.5 if 0 <= x <= 3 else 0 for x in t]
    s = {"t_rel": t, "speed_mph": mph, "accel_mps2": acc, "steering_deg": [0.0] * 31,
         "lead_dist_m": [30 - max(0, x) * 6 for x in t]}
    d = describe(s, 3.0)
    assert "Speed drops from 40" in d and "very strong" in d and "nearly straight" in d and "Car ahead" in d
    assert "real" not in d.lower()                                       # describes, never judges
    assert question({"source": "event", "event_type": "cut_in"}) == "Did a car pull in close ahead?"
    assert question({"source": "random", "event_type": ""}) == "Did anything notable happen?"


def test_export_writes_every_candidate(raw, paths, tmp_path):
    q = lambda *_: None
    ingest(raw, paths.bronze, paths.catalog, log=q)
    silver(paths.bronze, paths.silver, paths.catalog, log=q)
    detect(paths.silver, paths.gold, paths.catalog, paths.bronze, log=q)
    con = connect(paths.catalog)
    cands = build_candidates(con, paths.silver, n=20, seed=0)
    lab = tmp_path / "labels"
    write_csv(lab / "candidates.csv", cands, CANDIDATE_FIELDS)
    out = tmp_path / "web" / "candidates.json"
    assert export(con, lab, out) == len(cands)
    data = json.loads(out.read_text())
    first = data[0]
    assert {"id", "batch", "flagged", "car", "span", "question", "stats", "description", "series"} <= set(first)
    assert first["stats"]["decel_peak"] is None or first["stats"]["decel_peak"] >= 0
    sr = first["series"]
    assert len(sr["t_rel"]) == len(sr["speed_mph"]) == len(sr["lead_dist_m"]) > 10
    assert all(v is None or v <= 150 for v in sr["lead_dist_m"])
