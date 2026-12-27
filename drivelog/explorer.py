"""Export everything the event-explorer page needs, from the Gold and Silver tables.

    drivelog export-explorer [--out explorer/data] [--agent-eval reports/agent_eval.json]

Writes two files, both a JSON array with one record per line:

  events.json   one record per detected event: type, car, date, segment, time range,
                severity, peak values, the plain-English description and key numbers
                (the same ones the labelling page shows), the highest isolation-forest
                surprise percentile of any second it overlaps (null if none was scored),
                a 24-point sparkline of its main signal, and lineage (source signals,
                detector version). The first line is a header record with the totals the
                summary charts need (hours per car), the detector thresholds and, when
                an agent eval report exists, a few recorded agent questions.
  series.json   per event, a +-6 s series at 5 Hz (speed, acceleration, steering,
                distance to the car ahead), loaded by the page only when an event is opened.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from .detect import CONFIG, DETECTOR_VERSION
from .labelweb import CARS, describe, series, stats

SPARK_POINTS = 24
# which signal the sparkline shows, and which raw signals each rule reads (via Silver)
SPARK = {"hard_brake": "speed_mph", "moderate_brake": "speed_mph", "tailgating": "lead_dist_m",
         "cut_in": "lead_dist_m", "lane_change": "steering_deg", "swerve": "steering_deg"}
SOURCES = {
    "hard_brake": ["CAN/speed (acceleration = its derivative)"],
    "moderate_brake": ["CAN/speed (acceleration = its derivative)"],
    "lane_change": ["IMU/gyro (yaw rate)", "CAN/speed"],
    "swerve": ["CAN/steering_angle (angle and rate)", "CAN/speed"],
    "cut_in": ["CAN/radar (lead distance, track, relative speed)", "CAN/speed", "IMU/gyro (yaw rate)"],
    "tailgating": ["CAN/radar (lead distance)", "CAN/speed"],
}
AGENT_EXAMPLES = ("m05", "m06", "h05", "h02", "c03")

EVENT_SQL = """
    SELECT e.*, max(s.pct) AS surprise_pct
    FROM events e
    LEFT JOIN surprise s ON s.route_id = e.route_id AND s.segment_num = e.segment_num
                        AND s.t < e.t_end + 1 AND s.t + 1 > e.t_start - 1
    GROUP BY ALL
    ORDER BY e.route_id, e.segment_num, e.t_start, e.event_type
"""


def _r(x, nd=2):
    return None if x is None or not np.isfinite(x) else round(float(x), nd)


def spark(values: list, n: int = SPARK_POINTS) -> list:
    """Downsample to n points by averaging equal slices; None where a slice has no data."""
    a = np.array([np.nan if v is None else v for v in values], float)
    if a.size == 0:
        return []
    out = []
    for part in np.array_split(a, min(n, a.size)):
        f = part[np.isfinite(part)]
        out.append(_r(f.mean(), 1) if f.size else None)
    return out


def _has(con, table: str) -> bool:
    return bool(con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = ?", [table]).fetchone()[0])


def agent_examples(path: Path | None, model: str = "claude-opus-5-6") -> list[dict]:
    if path is None or not Path(path).exists():
        return []
    runs = json.loads(Path(path).read_text())
    run = next((r for r in runs if r.get("model") == model), runs[0] if runs else None)
    if not run:
        return []
    items = {i["id"]: i for i in run["items"]}
    return [{"id": k, "question": items[k]["question"], "sql": items[k]["sql"], "answer": items[k]["answer"],
             "correct": items[k]["correct"], "latency_s": items[k]["latency_s"], "cost_usd": items[k]["cost_usd"],
             "model": run["model"], "effort": run["effort"]} for k in AGENT_EXAMPLES if k in items]


def export(con, out_dir: Path, agent_eval: Path | None = None) -> dict:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    sql = EVENT_SQL if _has(con, "surprise") else "SELECT *, NULL AS surprise_pct FROM events ORDER BY route_id, segment_num, t_start, event_type"
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    events = [dict(zip(names, row)) for row in cur.fetchall()]
    hours = dict(con.execute("""SELECT r.vehicle, count(*) / 36000.0 FROM vehicle_state_10hz v
                                JOIN routes r USING (route_id) GROUP BY 1""").fetchall())
    header = {"header": True, "detector_version": DETECTOR_VERSION,
              "hours": {CARS.get(k, k): round(v, 3) for k, v in hours.items()},
              "segments": con.execute("SELECT count(*) FROM (SELECT DISTINCT route_id, segment_num FROM vehicle_state_10hz)").fetchone()[0],
              "rules": {k: v for k, v in CONFIG.items()}, "agent": agent_examples(agent_eval)}
    recs, ser = [header], []
    for e in events:
        c = dict(e, candidate_id=e["event_id"], source="event")
        s = series(con, c)
        span = _r(float(e["t_end"]) - float(e["t_start"]))
        route = e["route_id"]
        recs.append({
            "id": e["event_id"], "type": e["event_type"], "car": CARS.get(e["vehicle"], e["vehicle"]),
            "route": route, "date": route.split("|")[-1][:10] if "|" in route else "",
            "start": route.split("|")[-1][12:17].replace("-", ":") if "|" in route else "",
            "segment": int(e["segment_num"]), "t0": _r(e["t_start"]), "t1": _r(e["t_end"]),
            "dur": _r(e["duration_s"], 1), "sev": _r(e["severity"]), "mph": _r(e["speed_mph"], 0),
            "min_accel": _r(e["min_accel"]), "steer_rate": _r(e["max_steer_rate"], 0),
            "lead": _r(e["min_lead_dist"], 1), "headway": _r(e["min_headway_s"]),
            "surprise": _r(e["surprise_pct"], 1), "version": e["detector_version"],
            "sources": SOURCES.get(e["event_type"], []),
            "spark": spark(s[SPARK.get(e["event_type"], "speed_mph")]),
            "description": describe(s, span), "stats": stats(con, c),
        })
        ser.append({"id": e["event_id"], "span": [0.0, span], **s})
    write_lines(out_dir / "events.json", recs)
    write_lines(out_dir / "series.json", ser)
    return {"events": len(events), "events_bytes": (out_dir / "events.json").stat().st_size,
            "series_bytes": (out_dir / "series.json").stat().st_size}


def write_lines(path: Path, rows: list) -> None:
    path.write_text("[\n" + ",\n".join(json.dumps(r, separators=(",", ":"), allow_nan=False) for r in rows) + "\n]\n")
