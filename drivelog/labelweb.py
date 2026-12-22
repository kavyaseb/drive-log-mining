"""A web page for hand labels: export the candidates, import the answers.

The Terminal labeller (`drivelog label`) works, but judging a chart is easier in a
browser. Two commands connect the page to the rest of the pipeline:

  drivelog export-labelling [--out labels/web/candidates.json]
      Writes every candidate (labels/candidates.csv, then labels/candidates_m5.csv) as
      one JSON array, one candidate per line:
        id, batch, source, flagged type, car, date, segment, the span to shade,
        a +-6 s series at 5 Hz (t_rel, speed_mph, accel_mps2, steering_deg,
        lead_dist_m; lead is null with no car ahead or beyond 150 m),
        a one-line question for the flagged type, and a plain-English
        description built from the numbers (it describes; it never gives a verdict).

  drivelog import-labels --from answers.json
      Reads the answers the page saved (a JSON array, JSON lines, or rows wrapped as
      {"id":..., "data": {...}}) and appends them to labels/labels.csv in the same
      format the Terminal labeller writes, so `drivelog evaluate` works unchanged.
      "Not sure" answers (is_event null) are left out, as a skip is in the Terminal.
      Rows already in labels.csv (same candidate and time) are not added twice.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import numpy as np

from .detect import CONFIG
from .label import EVENT_TYPES, LABEL_FIELDS, MPH, TRUE_TYPES, append_label, read_csv, window

PAD_S = 6.0
STEP = 2                 # Silver is 10 Hz; every 2nd row gives 5 Hz
LEAD_MAX_M = 150.0

CARS = {"honda_civic": "Honda Civic", "toyota_rav4": "Toyota RAV4"}

QUESTIONS = {
    "hard_brake": "Did the car brake hard here?",
    "moderate_brake": "Did the car brake firmly here (not an emergency)?",
    "cut_in": "Did a car pull in close ahead?",
    "tailgating": "Was the car ahead dangerously close for several seconds?",
    "lane_change": "Did the car move over a lane (steer one way, then back)?",
    "swerve": "Was there a sudden sharp jerk of the wheel?",
}
OPEN_QUESTION = "Did anything notable happen?"


def _r(x, nd=2):
    return None if x is None or not math.isfinite(x) else round(float(x), nd)


def _fmt(x, nd=0):
    s = f"{abs(x):.{nd}f}"
    return ("\u2212" if x < 0 and float(s) != 0 else "") + s


def question(c: dict) -> str:
    if c["source"] in ("event", "near_miss") and c["event_type"] in QUESTIONS:
        return QUESTIONS[c["event_type"]]
    return OPEN_QUESTION


def describe(s: dict, span: float) -> str:
    """Plain-English account of what the numbers show around the shaded span (t_rel 0..span)."""
    t = np.asarray(s["t_rel"], float)
    get = lambda k: np.array([np.nan if v is None else v for v in s[k]], float)
    mph, acc, steer, lead = get("speed_mph"), get("accel_mps2"), get("steering_deg"), get("lead_dist_m")
    inside = (t >= -0.5) & (t <= span + 0.5)
    if not inside.any():
        return "No data in the shaded part."
    out = []

    # speed: from just before the span to just after it
    sp = mph[inside & np.isfinite(mph)]
    if sp.size:
        a, b = sp[0], sp[-1]
        secs = span + 1.0
        if abs(b - a) >= 3:
            verb = "drops" if b < a else "rises"
            out.append(f"Speed {verb} from {_fmt(a)} to {_fmt(b)} mph in about {_fmt(secs)} s.")
        else:
            out.append(f"Speed holds around {_fmt(np.mean(sp))} mph.")

    # braking / accelerating
    ac = acc[inside & np.isfinite(acc)]
    if ac.size:
        lo, hi = ac.min(), ac.max()
        if lo <= -0.8:
            word = ("very strong" if lo <= -4 else "strong" if lo <= -2.5 else "moderate" if lo <= -1.5 else "light")
            out.append(f"Braking peaks at {_fmt(lo, 1)} m/s\u00b2 ({word}).")
        if hi >= 1.5:
            out.append(f"Speeding up peaks at +{_fmt(hi, 1)} m/s\u00b2" + (" (hard)." if hi >= 3 else "."))
        if lo > -0.8 and hi < 1.5:
            out.append("No real braking or speeding up.")

    # steering: how far the wheel moves and how fast
    st = steer[inside & np.isfinite(steer)]
    if st.size >= 2:
        rng = st.max() - st.min()
        rate = np.nanmax(np.abs(np.diff(st))) / (STEP / 10.0)
        if rng < 5:
            out.append("The wheel stays nearly straight.")
        else:
            speed_word = "sharply" if rate >= 60 else "quickly" if rate >= 25 else "gently"
            back = ""
            if st.size >= 5:
                mid = st[np.argmax(np.abs(st - st[0]))]
                if abs(mid - st[0]) > 5 and abs(st[-1] - st[0]) < abs(mid - st[0]) / 2:
                    back = ", then back"
            side = "left" if (st[np.argmax(np.abs(st - st[0]))] - st[0]) > 0 else "right"
            out.append(f"The wheel turns {speed_word} {_fmt(rng)}\u00b0 to the {side}{back}.")

    # the car ahead
    ld = lead[inside]
    have = np.isfinite(ld)
    if not have.any():
        out.append("No car detected ahead within 150 m.")
    else:
        v = ld[have]
        first, last, close = v[0], v[-1], v.min()
        line = f"Car ahead: {_fmt(first)} m away at the start, closest {_fmt(close)} m, {_fmt(last)} m at the end."
        jumps = np.diff(v)
        if jumps.size and jumps.min() <= -8:
            j = int(np.argmin(jumps))
            line += f" The distance jumps from {_fmt(v[j])} to {_fmt(v[j + 1])} m in one step."
        out.append(line)
        flips = int(np.sum(have[1:] != have[:-1]))
        if flips >= 4:
            out.append("The car-ahead reading drops in and out (possible radar noise).")
        sp_close = mph[inside][have][int(np.argmin(v))]
        if np.isfinite(sp_close) and sp_close > 5:
            gap = close / (sp_close / 2.23694)
            out.append(f"At its closest that is a {_fmt(gap, 1)} s gap at {_fmt(sp_close)} mph.")
    return " ".join(out)


# ---------- the numbers behind each question ----------

G = 9.81


def _run_s(mask, dt: float = 0.1) -> float:
    """Longest unbroken stretch where mask is true, in seconds."""
    best = cur = 0
    for m in mask:
        cur = cur + 1 if m else 0
        best = max(best, cur)
    return best * dt


def _first(a):
    f = a[np.isfinite(a)]
    return float(f[0]) if f.size else None


def _last(a):
    f = a[np.isfinite(a)]
    return float(f[-1]) if f.size else None


def stats(con, c: dict) -> dict:
    """Key numbers for one candidate, from the full 10 Hz data. Each is None when it can't be measured.

    Over the span padded 0.5 s each side: peak deceleration and how long it stayed past 3 m/s^2,
    speeds, distance travelled while braking, time headway (min, mean, time under 1 s), the gap
    to the car ahead at the start and end, the biggest jump in that gap (cut-ins) with the new
    car's relative speed and our braking in the 3 s after, an estimated sideways shift (heading
    from yaw rate minus a 20 s median, integrated twice with speed), steering, yaw each way, and
    lateral acceleration (speed x yaw rate).
    """
    t0, t1 = float(c["t_start"]), float(c["t_end"])
    w = window(con, c, pad=10.0)
    rel = con.execute("""SELECT t, lead_rel_speed FROM vehicle_state_10hz
                         WHERE route_id = ? AND segment_num = ? AND t BETWEEN ? AND ? ORDER BY t""",
                      [c["route_id"], int(c["segment_num"]), t0 - 10, t1 + 10]).fetchall()
    relmap = {round(t, 1): v for t, v in rel}
    w["rel"] = np.array([np.nan if relmap.get(round(t, 1)) is None else relmap[round(t, 1)] for t in w["t"]], float)
    m = (w["t"] >= t0 - 0.5) & (w["t"] <= t1 + 0.5)
    if not m.any():
        return {}
    g = lambda k: w[k][m]
    fin = lambda a: a[np.isfinite(a)]
    r = lambda x, nd=2: None if x is None or not np.isfinite(x) else round(float(x), nd)

    acc, spd, mph = g("accel"), g("speed"), g("mph")
    lead = np.where(g("lead") <= LEAD_MAX_M, g("lead"), np.nan)
    hw = np.where(np.isfinite(lead) & (spd > 1), lead / np.where(spd > 1, spd, 1), np.nan)
    out = {"span_s": r(t1 - t0, 1), "max_mph": r(np.nanmax(mph), 0) if fin(mph).size else None}

    # braking
    out["decel_peak"] = r(max(0.0, -np.nanmin(acc))) if fin(acc).size else None
    out["s_past_3"] = r(_run_s(acc < -3.0), 1)
    out["mph_start"], out["mph_end"] = r(_first(mph), 0), r(_last(mph), 0)
    out["mph_min"] = r(np.nanmin(mph), 0) if fin(mph).size else None
    braking = (acc < -1.0) & np.isfinite(spd)
    out["brake_dist_m"] = r(np.sum(spd[braking]) * 0.1, 0) if braking.any() else 0

    # following distance
    out["gap_start_m"], out["gap_end_m"] = r(_first(lead), 0), r(_last(lead), 0)
    out["gap_min_m"] = r(np.nanmin(lead), 0) if fin(lead).size else None
    out["hw_start"], out["hw_end"] = r(_first(hw)), r(_last(hw))
    out["hw_min"] = r(np.nanmin(hw)) if fin(hw).size else None
    out["hw_avg"] = r(np.nanmean(hw)) if fin(hw).size else None
    out["s_under_1"] = r(_run_s(hw < 1.0), 1)

    # cut-in: the biggest drop in the gap from one reading to the next
    li = np.where(np.isfinite(lead))[0]
    out["jump_before_m"] = out["jump_after_m"] = out["hw_after"] = out["rel_mph"] = out["decel_after"] = None
    if li.size >= 2:
        d = np.diff(lead[li])
        j = int(np.argmin(d))
        if d[j] < 0:
            a, b = li[j], li[j + 1]
            out["jump_before_m"], out["jump_after_m"] = r(lead[a], 0), r(lead[b], 0)
            out["hw_after"] = r(hw[b])
            tj = g("t")[b]
            after = (w["t"] >= tj) & (w["t"] <= tj + 1.0)
            rv = fin(w["rel"][after])
            out["rel_mph"] = r(rv.mean() * MPH, 1) if rv.size else None
            after3 = (w["t"] >= tj) & (w["t"] <= tj + 3.0)
            a3 = fin(w["accel"][after3])
            out["decel_after"] = r(-a3.min()) if a3.size else None

    # lane change / swerve
    # sideways shift over the span itself: the road's own curve is the span's mean yaw rate,
    # which a lane change (out and back to the same heading) leaves untouched
    core = (w["t"] >= t0) & (w["t"] <= t1)
    yc = w["yaw"][core]
    base = float(np.nanmean(yc)) if fin(yc).size else 0.0
    heading = np.cumsum(np.nan_to_num(yc - base)) * 0.1         # deg, left +
    lateral = np.cumsum(np.nan_to_num(w["speed"][core]) * np.sin(np.radians(heading))) * 0.1 if core.any() else np.zeros(1)
    out["shift_m"] = r(np.max(np.abs(lateral)), 1) if lateral.size else None
    st = fin(g("steer"))
    out["steer_peak"] = r(np.max(np.abs(st - np.median(st))), 0) if st.size else None
    yv = fin(g("yaw"))
    out["yaw_left"] = r(max(0.0, yv.max() - base), 1) if yv.size else None
    out["yaw_right"] = r(max(0.0, base - yv.min()), 1) if yv.size else None
    rate = fin(np.abs(g("steer_rate")))
    out["rate_peak"] = r(rate.max(), 0) if rate.size else None
    lat = np.abs(spd * np.radians(g("yaw"))) / G
    out["lat_g"] = r(np.nanmax(lat)) if fin(lat).size else None
    return out

def series(con, c: dict) -> dict:
    w = window(con, c, pad=PAD_S)
    t0 = float(c["t_start"])
    idx = slice(None, None, STEP)
    lead = np.where(np.isfinite(w["lead"]) & (w["lead"] <= LEAD_MAX_M), w["lead"], np.nan)
    pick = lambda arr: [_r(x) for x in arr[idx]]
    return {"t_rel": pick(w["t"] - t0), "speed_mph": pick(w["mph"]), "accel_mps2": pick(w["accel"]),
            "steering_deg": pick(w["steer"]), "lead_dist_m": pick(lead)}


def export_candidate(con, c: dict, batch: str) -> dict:
    s = series(con, c)
    span = _r(float(c["t_end"]) - float(c["t_start"]))
    route = c["route_id"]
    date = route.split("|")[-1][:10] if "|" in route else ""
    return {"id": c["candidate_id"], "batch": batch, "source": c["source"], "flagged": c["event_type"] or None,
            "car": CARS.get(c["vehicle"], c["vehicle"]), "date": date, "segment": int(c["segment_num"]),
            "span": [0.0, span], "question": question(c), "stats": stats(con, c), "description": describe(s, span), "series": s}


def export(con, labels_dir: Path, out: Path) -> int:
    labels_dir = Path(labels_dir)
    rows = []
    for name, batch in (("candidates.csv", "m4"), ("candidates_m5.csv", "m5")):
        rows += [export_candidate(con, c, batch) for c in read_csv(labels_dir / name)]
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    # one array, one candidate per line: small diffs, easy to read
    out.write_text("[\n" + ",\n".join(json.dumps(r, separators=(",", ":")) for r in rows) + "\n]\n")
    return len(rows)


# ---------- answers back into labels.csv ----------

def _load(text: str) -> list[dict]:
    text = text.strip()
    if not text:
        return []
    try:
        data = json.loads(text)
        items = data if isinstance(data, list) else data.get("documents", data.get("rows", [data]))
    except json.JSONDecodeError:
        items = [json.loads(line) for line in text.splitlines() if line.strip().startswith("{")]
    return [i.get("data", i) if isinstance(i, dict) and isinstance(i.get("data"), dict) else i for i in items]


def to_label_row(a: dict) -> dict | None:
    """One saved answer -> a labels.csv row, or None for 'not sure' and malformed answers."""
    cid = str(a.get("candidate_id") or "").strip()
    is_event = a.get("is_event")
    if not cid or is_event is None or not isinstance(is_event, bool):
        return None
    ttype = (a.get("true_type") or "").strip().lower() or ("other" if is_event else "none")
    if ttype not in TRUE_TYPES:
        ttype = "other" if is_event else "none"
    sev = a.get("severity")
    sev = str(int(sev)) if is_event and ttype not in ("none", "sensor_glitch") and sev in (1, 2, 3, "1", "2", "3") else ""
    note = " ".join(str(a.get("note") or "").split())
    return {"candidate_id": cid, "is_event": int(is_event), "true_type": ttype, "severity": sev, "note": note,
            "labeled_at": str(a.get("labeled_at") or "")}


def import_answers(text: str, labels_path: Path, known_ids: set | None = None) -> dict:
    labels_path = Path(labels_path)
    have = {(r["candidate_id"], r["labeled_at"]) for r in read_csv(labels_path)}
    stats = {"added": 0, "unsure": 0, "already": 0, "unknown": 0}
    answers = [a for a in _load(text) if isinstance(a, dict)]
    rows = [r for r in (to_label_row(a) for a in answers) if r is not None]
    stats["unsure"] = sum(1 for a in answers if a.get("candidate_id") and a.get("is_event") is None)
    for r in sorted(rows, key=lambda r: r["labeled_at"]):       # latest answer ends up last, so it wins
        if known_ids is not None and r["candidate_id"] not in known_ids:
            stats["unknown"] += 1
            continue
        if (r["candidate_id"], r["labeled_at"]) in have:
            stats["already"] += 1
            continue
        append_label(labels_path, r)
        have.add((r["candidate_id"], r["labeled_at"]))
        stats["added"] += 1
    return stats


__all__ = ["export", "import_answers", "to_label_row", "describe", "question", "EVENT_TYPES", "LABEL_FIELDS"]
