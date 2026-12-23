"""Silver -> Gold: rule-based driving events, one Parquet file per segment.

Input is Silver (vehicle_state_10hz, one row per 0.1 s). Output is
data/gold/events/<segment>.parquet plus an `events` DuckDB view. Idempotent like
the other stages: each file records a fingerprint of its Silver input and
DETECTOR_VERSION, and is skipped while that is unchanged.

Rules (every threshold lives in CONFIG):

  hard_brake      accel_mps2 < -3.0 sustained >= 0.5 s; runs closer than 1 s merge.
                  severity = peak deceleration, m/s^2.
  moderate_brake  the same with -2.5 (and not already a hard brake), so the
                  threshold can be judged against labels. severity as above.
  lane_change     from yaw rate, with road curvature removed (yaw minus its rolling
                  20 s median). A lane change is a pair of opposite-sign yaw lobes:
                  each |yaw| > 0.8 deg/s for >= 0.6 s, the second starting within
                  2.5 s of the first ending, whole manoeuvre 2.5-10 s, the two
                  heading changes cancelling (ratio 0.4-2.5), and an integrated
                  lateral shift of 1.5-7 m. At > 25 mph. A curve is one long lobe
                  and an S-bend has no lateral shift, so neither qualifies.
                  severity = peak |yaw deviation|, deg/s.
  swerve          a fast, short steering jab: |steering_rate| >= 25 deg/s at > 40 mph,
                  where the steering excursion (|steering - rolling 3 s median| > 1.5 deg)
                  lasts <= 1.5 s, and not inside a lane change. severity = peak
                  |steering rate|, deg/s.
  cut_in          the radar lead changes track and the new lead is much closer: the
                  previous lead (seen within 0.5 s) was >= 10 m further away and the new
                  one is < 30 m, at > 25 mph. Lead changes during our own lane change
                  are excluded (that is us cutting in, not them). De-flicker: the new
                  lead must not have been the lead in the previous 3 s and must stay the
                  lead for >= 1 s; at most one cut-in per 3 s. Window = 3 s from the
                  switch. severity = distance drop, m. A car cutting into an empty lane
                  (no previous lead) is not caught.
                  Plausibility (v3, after reviewing real false alarms): the previous lead
                  was < 80 m away (radar lane assignment of far targets is unreliable);
                  the new lead is closing or matching speed (mean lead_rel_speed over the
                  first 1 s < +0.5 m/s; a car that pulls away was usually already there in
                  the next lane); and |yaw rate| < 3 deg/s from 2 s before to 1 s after
                  (on curves the radar's lane picture slips).
  tailgating      time headway (lead_dist / speed) < 0.8 s sustained >= 3 s at > 30 mph;
                  dips shorter than 1 s merge. severity = 1 / min headway (1/s), so
                  higher means closer.

Peak columns over each event window: speed_mph (max), min_accel, max_steer_rate,
min_lead_dist, min_headway_s.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .ingest import write_parquet_atomic
from .silver import TABLE as SILVER_TABLE

DETECTOR_VERSION = "3"
MPS_TO_MPH = 2.236936
DT = 0.1

CONFIG = {
    "hard_brake": {"accel": -3.0, "min_s": 0.5, "merge_s": 1.0},
    "moderate_brake": {"accel": -2.5, "min_s": 0.5, "merge_s": 1.0},
    "lane_change": {"min_mph": 25, "baseline_s": 20.0, "smooth_s": 0.5, "yaw_dps": 0.8, "lobe_min_s": 0.6,
                    "max_gap_s": 2.5, "min_s": 2.5, "max_s": 10.0, "cancel_ratio": (0.4, 2.5),
                    "lateral_m": (1.5, 7.0)},
    "swerve": {"min_mph": 40, "rate_dps": 25.0, "baseline_s": 3.0, "excursion_deg": 1.5, "max_s": 1.5},
    "cut_in": {"min_mph": 25, "drop_m": 10.0, "max_new_m": 30.0, "prev_within_s": 0.5, "new_track_s": 3.0,
               "persist_s": 1.0, "window_s": 3.0,
               "max_prev_m": 80.0, "max_rel_mps": 0.5, "rel_avg_s": 1.0, "max_yaw_dps": 3.0, "yaw_before_s": 2.0},
    "tailgating": {"min_mph": 30, "headway_s": 0.8, "min_s": 3.0, "merge_s": 1.0},
}

FIELDS = [
    ("event_id", pa.string()), ("event_type", pa.string()),
    ("route_id", pa.string()), ("segment_num", pa.int16()), ("vehicle", pa.string()),
    ("t_start", pa.float64()), ("t_end", pa.float64()), ("duration_s", pa.float64()),
    ("severity", pa.float64()),
    ("speed_mph", pa.float64()), ("min_accel", pa.float64()), ("max_steer_rate", pa.float64()),
    ("min_lead_dist", pa.float64()), ("min_headway_s", pa.float64()),
    ("detector_version", pa.string()),
]
SCHEMA = pa.schema(FIELDS)


@dataclass
class DetectSummary:
    seen: int = 0
    built: int = 0
    skipped: int = 0
    events: int = 0
    seconds: float = 0.0


# ---------- helpers on 10 Hz arrays ----------

def runs(mask: np.ndarray) -> list[tuple[int, int]]:
    """[start, end) index pairs of consecutive True values."""
    m = np.concatenate([[False], np.asarray(mask, bool), [False]])
    d = np.diff(m.astype(np.int8))
    return list(zip(np.flatnonzero(d == 1), np.flatnonzero(d == -1)))


def merge_runs(rs: list[tuple[int, int]], gap: int) -> list[tuple[int, int]]:
    out: list[list[int]] = []
    for a, b in rs:
        if out and a - out[-1][1] < gap:
            out[-1][1] = b
        else:
            out.append([a, b])
    return [tuple(x) for x in out]


def rolling_median(x: np.ndarray, n: int) -> np.ndarray:
    """Centred rolling median ignoring NaN (n samples)."""
    if x.size == 0:
        return x
    n = max(1, min(n, x.size))
    pad = n // 2
    xp = np.pad(x, (pad, n - 1 - pad), mode="edge")
    win = np.lib.stride_tricks.sliding_window_view(xp, n)
    with np.errstate(all="ignore"):
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            return np.nanmedian(win, axis=1)


def moving_avg(x: np.ndarray, n: int) -> np.ndarray:
    if n <= 1:
        return x
    xf = np.where(np.isfinite(x), x, 0.0)
    w = np.isfinite(x).astype(float)
    k = np.ones(n)
    num = np.convolve(xf, k, mode="same")
    den = np.convolve(w, k, mode="same")
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(den > 0, num / den, np.nan)


def _nanmin(x):
    x = x[np.isfinite(x)]
    return float(x.min()) if x.size else None


def _nanmax(x):
    x = x[np.isfinite(x)]
    return float(x.max()) if x.size else None


# ---------- detectors: each returns [(type, i0, i1, severity)] with i1 exclusive ----------

def detect_brakes(acc: np.ndarray) -> list[tuple]:
    out = []
    hard = []
    for kind in ("hard_brake", "moderate_brake"):
        c = CONFIG[kind]
        rs = merge_runs(runs(acc < c["accel"]), int(round(c["merge_s"] / DT)))
        for a, b in rs:
            # duration counts only rows actually below the threshold
            if np.sum(acc[a:b] < c["accel"]) * DT < c["min_s"] - 1e-9:
                continue
            if kind == "moderate_brake" and any(a < hb and ha < b for ha, hb in hard):
                continue
            if kind == "hard_brake":
                hard.append((a, b))
            out.append((kind, a, b, -float(np.nanmin(acc[a:b]))))
    return out


def detect_lane_changes(yaw: np.ndarray, speed: np.ndarray) -> list[tuple]:
    c = CONFIG["lane_change"]
    if not np.isfinite(yaw).any():
        return []
    dev = yaw - rolling_median(yaw, int(c["baseline_s"] / DT))
    dev = moving_avg(dev, int(round(c["smooth_s"] / DT)))
    lobes = []
    for sign in (1, -1):
        for a, b in runs(sign * dev > c["yaw_dps"]):
            if (b - a) * DT >= c["lobe_min_s"]:
                lobes.append((a, b, sign))
    lobes.sort()
    out, used = [], set()
    for k in range(len(lobes) - 1):
        (a1, b1, s1), (a2, b2, s2) = lobes[k], lobes[k + 1]
        if k in used or s1 == s2 or (a2 - b1) * DT > c["max_gap_s"]:
            continue
        dur = (b2 - a1) * DT
        if not (c["min_s"] <= dur <= c["max_s"]):
            continue
        if np.nanmean(speed[a1:b2]) * MPS_TO_MPH <= c["min_mph"]:
            continue
        h1, h2 = np.nansum(dev[a1:b1]) * DT, np.nansum(dev[a2:b2]) * DT  # heading change, deg
        ratio = abs(h1 / h2) if h2 else np.inf
        lo, hi = c["cancel_ratio"]
        if not (lo <= ratio <= hi):
            continue
        heading = np.deg2rad(np.nancumsum(dev[a1:b2]) * DT)
        lateral = abs(float(np.nansum(np.nan_to_num(speed[a1:b2]) * np.sin(heading)) * DT))
        lo, hi = c["lateral_m"]
        if not (lo <= lateral <= hi):
            continue
        used.add(k + 1)
        out.append(("lane_change", a1, b2, float(np.nanmax(np.abs(dev[a1:b2])))))
    return out


def detect_swerves(steer: np.ndarray, rate: np.ndarray, speed: np.ndarray, lane_changes: list[tuple]) -> list[tuple]:
    c = CONFIG["swerve"]
    exc = np.abs(steer - rolling_median(steer, int(c["baseline_s"] / DT))) > c["excursion_deg"]
    out = []
    for a, b in runs(exc):
        if (b - a) * DT > c["max_s"]:
            continue
        peak = _nanmax(np.abs(rate[a:b]))
        if peak is None or peak < c["rate_dps"]:
            continue
        if np.nanmean(speed[a:b]) * MPS_TO_MPH <= c["min_mph"]:
            continue
        if any(a < lb and la < b for _, la, lb, _ in lane_changes):
            continue
        out.append(("swerve", a, b, peak))
    return out


def detect_cut_ins(dist: np.ndarray, track: np.ndarray, speed: np.ndarray, lane_changes: list[tuple],
                   rel: np.ndarray | None = None, yaw: np.ndarray | None = None) -> list[tuple]:
    c = CONFIG["cut_in"]
    back = int(round(c["prev_within_s"] / DT))
    fresh = int(round(c["new_track_s"] / DT))
    hold = int(round(c["persist_s"] / DT))
    win = int(round(c["window_s"] / DT))
    ravg = max(1, int(round(c["rel_avg_s"] / DT)))
    yb = int(round(c["yaw_before_s"] / DT))
    out = []
    n = dist.size
    last = -10 ** 9
    for i in range(1, n):
        if not (np.isfinite(dist[i]) and np.isfinite(track[i])) or i - last < win:
            continue
        prev = [j for j in range(i - 1, max(0, i - back) - 1, -1) if np.isfinite(dist[j]) and np.isfinite(track[j])]
        if not prev or track[prev[0]] == track[i]:
            continue
        pd = dist[prev[0]]
        if not (pd - dist[i] >= c["drop_m"] and dist[i] < c["max_new_m"]):
            continue
        if speed[i] * MPS_TO_MPH <= c["min_mph"]:
            continue
        # de-flicker: the new lead was not the lead just before, and it stays the lead
        if np.any(track[max(0, i - fresh):i] == track[i]):
            continue
        if i + hold > n or not np.all(track[i:i + hold] == track[i]):
            continue
        if any(la <= i < lb for _, la, lb, _ in lane_changes):
            continue
        if pd >= c["max_prev_m"]:
            continue
        if rel is not None:
            r = rel[i:i + ravg]
            r = r[np.isfinite(r)]
            if r.size and float(np.mean(r)) >= c["max_rel_mps"]:
                continue
        if yaw is not None:
            y = np.abs(yaw[max(0, i - yb):i + ravg])
            if np.any(y[np.isfinite(y)] >= c["max_yaw_dps"]):
                continue
        out.append(("cut_in", i, min(n, i + win), float(pd - dist[i])))
        last = i
    return out


def detect_tailgating(headway: np.ndarray, speed: np.ndarray) -> list[tuple]:
    c = CONFIG["tailgating"]
    close = (headway < c["headway_s"]) & (speed * MPS_TO_MPH > c["min_mph"])
    out = []
    for a, b in merge_runs(runs(close), int(round(c["merge_s"] / DT))):
        if np.sum(close[a:b]) * DT < c["min_s"] - 1e-9:
            continue
        out.append(("tailgating", a, b, 1.0 / max(float(np.nanmin(headway[a:b])), 1e-3)))
    return out


# ---------- per segment ----------

def event_id(route_id: str, segment_num: int, event_type: str, t_start: float) -> str:
    return hashlib.sha1(f"{route_id}/{segment_num}/{event_type}/{t_start:.1f}".encode()).hexdigest()[:16]


def detect_segment(tbl: pa.Table, vehicle: str) -> pa.Table:
    col = lambda name: tbl.column(name).to_numpy(zero_copy_only=False).astype(np.float64)
    t = col("t")
    if t.size == 0:
        return SCHEMA.empty_table()
    route_id = tbl.column("route_id")[0].as_py()
    segment_num = int(tbl.column("segment_num")[0].as_py())
    speed, acc = col("speed_mps"), col("accel_mps2")
    steer, rate, yaw = col("steering_deg"), col("steering_rate_dps"), col("yaw_rate_dps")
    dist = col("lead_dist_m")
    track = col("lead_track") if "lead_track" in tbl.column_names else np.full(t.size, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        headway = np.where(speed > 1.0, dist / speed, np.nan)

    found = detect_brakes(acc)
    lcs = detect_lane_changes(yaw, speed)
    found += lcs
    found += detect_swerves(steer, rate, speed, lcs)
    found += detect_cut_ins(dist, track, speed, lcs, col("lead_rel_speed"), yaw)
    found += detect_tailgating(headway, speed)

    rows = {name: [] for name, _ in FIELDS}
    for kind, a, b, sev in sorted(found, key=lambda e: (e[1], e[0])):
        t0, t1 = float(t[a]), float(t[b - 1]) + DT
        vals = {
            "event_id": event_id(route_id, segment_num, kind, t0), "event_type": kind,
            "route_id": route_id, "segment_num": segment_num, "vehicle": vehicle,
            "t_start": round(t0, 2), "t_end": round(t1, 2), "duration_s": round(t1 - t0, 2),
            "severity": round(sev, 3),
            "speed_mph": _nanmax(speed[a:b] * MPS_TO_MPH), "min_accel": _nanmin(acc[a:b]),
            "max_steer_rate": _nanmax(np.abs(rate[a:b])), "min_lead_dist": _nanmin(dist[a:b]),
            "min_headway_s": _nanmin(headway[a:b]), "detector_version": DETECTOR_VERSION,
        }
        for k, v in vals.items():
            rows[k].append(v)
    return pa.Table.from_pydict(rows, schema=SCHEMA)


def fingerprint(src: Path, vehicle: str) -> str:
    st = src.stat()
    payload = json.dumps({"v": DETECTOR_VERSION, "cfg": CONFIG, "veh": vehicle, "src": [st.st_size, st.st_mtime_ns]},
                         sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def _stored_fingerprint(path: Path) -> str | None:
    try:
        md = pq.read_schema(path).metadata or {}
    except Exception:
        return None
    return json.loads(md[b"drivelog"]).get("fingerprint") if b"drivelog" in md else None


def _work(job: tuple) -> tuple:
    """Worker side: detect events in one Silver file and write its Gold file. Never touches DuckDB."""
    src, dest, vehicles, force = job
    route_id = pq.read_table(src, columns=["route_id"]).column("route_id")[0].as_py() if pq.read_metadata(src).num_rows else None
    vehicle = vehicles.get(route_id, "unknown")
    fp = fingerprint(src, vehicle)
    if not force and dest.exists() and _stored_fingerprint(dest) == fp:
        return src.stem, "skipped", 0
    events = detect_segment(pq.read_table(src), vehicle)
    events = events.replace_schema_metadata({"drivelog": json.dumps({"fingerprint": fp, "version": DETECTOR_VERSION})})
    write_parquet_atomic(events, dest)  # written even when empty, so "no events" is recorded
    return src.stem, "built", events.num_rows


def run(silver: Path, gold: Path, catalog: Path, bronze: Path, force: bool = False, log=print,
        workers: int = 1) -> DetectSummary:
    from .catalog import connect, ensure_tables, refresh_views
    from .parallel import Progress, pmap

    started = time.perf_counter()
    s = DetectSummary()
    con = connect(catalog)
    ensure_tables(con)
    try:
        vehicles = dict(con.execute("SELECT route_id, vehicle FROM routes").fetchall())
    except Exception:
        vehicles = {}
    out_dir = Path(gold) / "events"
    live = set()
    jobs = []
    for src in sorted((Path(silver) / SILVER_TABLE).glob("*.parquet")):
        live.add(src.name)
        jobs.append((src, out_dir / src.name, vehicles, force))
    prog = Progress("detect", len(jobs)) if len(jobs) > 50 else None
    for name, outcome, n in pmap(_work, jobs, workers=workers, chunksize=8):
        s.seen += 1
        if prog:
            prog.step()
        if outcome == "skipped":
            s.skipped += 1
            continue
        s.built += 1
        s.events += n
        log(f"  {n:3d} events  {name}")
    for stale in out_dir.glob("*.parquet") if out_dir.exists() else []:
        if stale.name not in live:  # its Silver input is gone
            stale.unlink()
    refresh_views(con, bronze)
    con.close()
    s.seconds = time.perf_counter() - started
    return s


# ---------- summary report ----------

def build_events_report(con) -> str:
    from .quality import _md_table

    hours = con.execute("SELECT count(*) * 0.1 / 3600 FROM vehicle_state_10hz").fetchone()[0] or 0
    hours_by_vehicle = dict(con.execute("""
        SELECT coalesce(r.vehicle, 'unknown'), count(*) * 0.1 / 3600 FROM vehicle_state_10hz v
        LEFT JOIN routes r USING (route_id) GROUP BY 1""").fetchall())
    moving_h = con.execute(f"SELECT count(*) * 0.1 / 3600 FROM vehicle_state_10hz WHERE speed_mps * {MPS_TO_MPH} > 30").fetchone()[0] or 0
    by_type = con.execute(f"""
        SELECT event_type, count(*), round(count(*) / {max(hours, 1e-9)}, 1), round(sum(duration_s), 1),
               round(median(severity), 2), round(max(severity), 2)
        FROM events GROUP BY 1 ORDER BY 1""").fetchall()
    vehicles = sorted(hours_by_vehicle)
    pivot = con.execute(f"""
        SELECT event_type, {", ".join(f"count(*) FILTER (WHERE vehicle = '{v}')" for v in vehicles)}
        FROM events GROUP BY 1 ORDER BY 1""").fetchall()
    rate_rows = [(v, round(h * 60, 1), con.execute(f"SELECT count(*) FROM events WHERE vehicle = '{v}'").fetchone()[0])
                 for v, h in hours_by_vehicle.items()]
    tail_s = con.execute("SELECT coalesce(sum(duration_s), 0) FROM events WHERE event_type = 'tailgating'").fetchone()[0]
    brake_band = con.execute("""
        SELECT count(*) FILTER (WHERE accel_mps2 < -3), count(*) FILTER (WHERE accel_mps2 BETWEEN -3 AND -2.5),
               round(min(accel_mps2), 2) FROM vehicle_state_10hz""").fetchone()
    parts = [
        "# Event report\n",
        f"Driving in Silver: **{hours * 60:.1f} min** ({hours:.2f} h); above 30 mph: {moving_h * 60:.1f} min. "
        f"Detector version {DETECTOR_VERSION}.\n",
        "## Events per type\n",
        _md_table(by_type, ["type", "events", "per hour", "total s", "median severity", "max severity"]),
        "## Events per vehicle\n",
        _md_table(pivot, ["type"] + vehicles),
        _md_table(rate_rows, ["vehicle", "minutes", "events"]),
        "## Brake thresholds\n",
        f"10 Hz rows below -3 m/s^2: {brake_band[0]}; between -3 and -2.5: {brake_band[1]}; "
        f"hardest deceleration: {brake_band[2]} m/s^2.\n",
        "## Tailgating share\n",
        f"Tailgating episodes cover {tail_s:.0f} s, {100 * tail_s / max(moving_h * 3600, 1e-9):.1f}% of time above 30 mph.\n",
    ]
    for (kind,) in con.execute("SELECT DISTINCT event_type FROM events ORDER BY 1").fetchall():
        top = con.execute("""
            SELECT route_id || '/' || segment_num, vehicle, t_start, duration_s, round(severity, 2),
                   round(speed_mph, 1), round(min_accel, 2), round(max_steer_rate, 1),
                   round(min_lead_dist, 1), round(min_headway_s, 2)
            FROM events WHERE event_type = ? ORDER BY severity DESC LIMIT 5""", [kind]).fetchall()
        parts += [f"## Top 5: {kind}\n", _md_table(top, ["segment", "vehicle", "t_start", "dur s", "severity", "max mph",
                                                         "min accel", "max steer rate", "min lead m", "min headway s"])]
    return "\n".join(parts)
