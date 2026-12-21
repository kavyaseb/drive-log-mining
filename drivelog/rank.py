"""Unsupervised "surprise" ranking (milestone 5, part 1: no labels needed).

  drivelog rank [--top 10] [--out reports/surprise.md]

Every 1 s of driving (10 Silver rows) becomes one feature vector:

  speed_mean          m/s
  accel_mean/min/max  m/s^2 (CAN-derived)
  jerk_max            max |d accel / dt|, m/s^3
  steer_rate_max      max |steering rate|, deg/s
  yaw_max             max |yaw rate|, deg/s
  lat_accel_max       max |speed * yaw rate|, m/s^2: the speed-normalised turn
                      (a 10 deg/s yaw is a parking manoeuvre at 5 mph, a swerve at 70)
  headway_min         min lead distance / speed, s; capped at 6 s, and 6 s when no lead
  closing_max         max closing speed to the lead (-lead_rel_speed), m/s; 0 if no lead
  has_lead            share of the second with a radar lead

An IsolationForest is fitted per vehicle (fixed random_state): the Toyota's IMU and
radar differ from the Honda's, and one model across both mostly learns "which car is
this". Features are robust-scaled per vehicle (median / IQR) so a model sees how
unusual a second is for that car. The anomaly score becomes a within-vehicle percentile,
so the two cars' rankings can be merged.

An isolation forest isolates points with random axis-aligned splits; points that
are isolated in few splits (short average path length) are unusual. It needs no
labels, has few knobs, and is cheap: here it fits ~10k seconds in well under a second.

Output: data/gold/surprise/surprise.parquet, one row per second (the `surprise`
view), plus reports/surprise.md, which compares the ranking with the rule events and
lists the most surprising seconds that no rule flagged. `--candidates` writes those
as labels/candidates_m5.csv for `drivelog label --batch m5`.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .detect import MPS_TO_MPH
from .ingest import write_parquet_atomic
from .silver import TABLE as SILVER_TABLE

RANK_VERSION = "1"
WINDOW_ROWS = 10           # 1 s of 10 Hz Silver
MIN_VALID = 8              # rows with a speed value needed to score a second
MIN_MPH = 5.0              # seconds below this are parked/creeping: not scored
HEADWAY_CAP_S = 6.0
SEED = 0
N_TREES = 200
EVENT_PAD_S = 1.0          # a second "overlaps" an event if it is within 1 s of it
FEATURES = ["speed_mean", "accel_mean", "accel_min", "accel_max", "jerk_max", "steer_rate_max", "yaw_max",
            "lat_accel_max", "headway_min", "closing_max", "has_lead"]


def _col(tbl: pa.Table, name: str) -> np.ndarray:
    if name not in tbl.column_names:
        return np.full(tbl.num_rows, np.nan)
    return tbl.column(name).to_numpy(zero_copy_only=False).astype(np.float64)


def _nan(fn, x, default):
    x = x[np.isfinite(x)]
    return float(fn(x)) if x.size else default


def segment_features(tbl: pa.Table) -> dict[str, np.ndarray]:
    """One row per full second of a Silver segment. Never returns NaN in FEATURES."""
    t = _col(tbl, "t")
    n = (t.size // WINDOW_ROWS) * WINDOW_ROWS
    speed, acc = _col(tbl, "speed_mps")[:n], _col(tbl, "accel_mps2")[:n]
    rate, yaw = _col(tbl, "steering_rate_dps")[:n], _col(tbl, "yaw_rate_dps")[:n]
    dist, rel = _col(tbl, "lead_dist_m")[:n], _col(tbl, "lead_rel_speed")[:n]
    jerk = np.r_[np.nan, np.diff(acc) / 0.1] if n else acc
    with np.errstate(divide="ignore", invalid="ignore"):
        lat = np.abs(speed * np.deg2rad(yaw))
        headway = np.where(speed > 1.0, dist / speed, np.nan)
    out = {k: [] for k in ["t"] + FEATURES}
    for a in range(0, n, WINDOW_ROWS):
        s = slice(a, a + WINDOW_ROWS)
        sp = speed[s]
        if np.isfinite(sp).sum() < MIN_VALID or np.nanmean(sp) * MPS_TO_MPH < MIN_MPH:
            continue
        out["t"].append(float(t[a]))
        out["speed_mean"].append(float(np.nanmean(sp)))
        out["accel_mean"].append(_nan(np.mean, acc[s], 0.0))
        out["accel_min"].append(_nan(np.min, acc[s], 0.0))
        out["accel_max"].append(_nan(np.max, acc[s], 0.0))
        out["jerk_max"].append(_nan(lambda x: np.max(np.abs(x)), jerk[s], 0.0))
        out["steer_rate_max"].append(_nan(lambda x: np.max(np.abs(x)), rate[s], 0.0))
        out["yaw_max"].append(_nan(lambda x: np.max(np.abs(x)), yaw[s], 0.0))
        out["lat_accel_max"].append(_nan(np.max, lat[s], 0.0))
        out["headway_min"].append(min(HEADWAY_CAP_S, _nan(np.min, headway[s], HEADWAY_CAP_S)))
        out["closing_max"].append(max(0.0, _nan(lambda x: np.max(-x), rel[s], 0.0)))
        out["has_lead"].append(float(np.isfinite(dist[s]).mean()))
    return {k: np.array(v, dtype=np.float64) for k, v in out.items()}


def robust_scale(X: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    med = np.median(X, axis=0)
    iqr = np.percentile(X, 75, axis=0) - np.percentile(X, 25, axis=0)
    scale = np.where(iqr > 1e-9, iqr, np.maximum(np.std(X, axis=0), 1e-9))
    return (X - med) / scale, med, scale


def score_vehicle(X: np.ndarray, seed: int = SEED) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Returns (score, percentile, top_feature_index) for one vehicle's seconds.
    score: higher = more surprising. percentile in [0, 100]."""
    from sklearn.ensemble import IsolationForest

    Z, _, _ = robust_scale(X)
    model = IsolationForest(n_estimators=N_TREES, random_state=seed, n_jobs=1).fit(Z)
    score = -model.score_samples(Z)
    order = score.argsort(kind="stable")
    pct = np.empty_like(score)
    pct[order] = 100.0 * (np.arange(score.size) + 1) / score.size
    return score, pct, np.abs(Z).argmax(axis=1)


@dataclass
class RankSummary:
    seconds: int = 0
    by_vehicle: dict = field(default_factory=dict)
    skipped: bool = False
    elapsed: float = 0.0


def _fingerprint(files: list[Path], vehicles: dict) -> str:
    payload = json.dumps({"v": RANK_VERSION, "seed": SEED, "trees": N_TREES, "feat": FEATURES, "veh": vehicles,
                          "src": [(f.name, f.stat().st_size, f.stat().st_mtime_ns) for f in files]}, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def build(silver: Path, vehicles: dict[str, str]) -> pa.Table:
    rows: dict[str, list] = {k: [] for k in ["route_id", "segment_num", "vehicle", "t"] + FEATURES}
    for src in sorted((Path(silver) / SILVER_TABLE).glob("*.parquet")):
        tbl = pq.read_table(src)
        if tbl.num_rows < WINDOW_ROWS:
            continue
        f = segment_features(tbl)
        if not f["t"].size:
            continue
        rid = tbl.column("route_id")[0].as_py()
        sn = int(tbl.column("segment_num")[0].as_py())
        rows["route_id"] += [rid] * f["t"].size
        rows["segment_num"] += [sn] * f["t"].size
        rows["vehicle"] += [vehicles.get(rid, "unknown")] * f["t"].size
        for k in ["t"] + FEATURES:
            rows[k] += f[k].tolist()
    veh = np.array(rows["vehicle"], dtype=object)
    X = np.column_stack([np.array(rows[k], dtype=np.float64) for k in FEATURES]) if rows["t"] else np.zeros((0, len(FEATURES)))
    score, pct = np.zeros(len(veh)), np.zeros(len(veh))
    top = np.array([""] * len(veh), dtype=object)
    for v in sorted(set(veh)):
        m = veh == v
        if m.sum() < 20:  # too few seconds to model this car
            continue
        s, p, ti = score_vehicle(X[m])
        score[m], pct[m] = s, p
        top[m] = [FEATURES[i] for i in ti]
    cols = {"route_id": pa.array(rows["route_id"], pa.string()), "segment_num": pa.array(rows["segment_num"], pa.int16()),
            "vehicle": pa.array(rows["vehicle"], pa.string()), "t": pa.array(rows["t"], pa.float64()),
            "score": pa.array(np.round(score, 5), pa.float64()), "pct": pa.array(np.round(pct, 3), pa.float64()),
            "top_feature": pa.array(top.tolist(), pa.string())}
    for k in FEATURES:
        cols[k] = pa.array(np.round(np.array(rows[k], dtype=np.float64), 4), pa.float64())
    return pa.table(cols)


def run(silver: Path, gold: Path, catalog: Path, bronze: Path, force: bool = False) -> RankSummary:
    from .catalog import connect, ensure_tables, refresh_views

    t0 = time.perf_counter()
    s = RankSummary()
    con = connect(catalog)
    ensure_tables(con)
    try:
        vehicles = dict(con.execute("SELECT route_id, vehicle FROM routes").fetchall())
    except Exception:
        vehicles = {}
    files = sorted((Path(silver) / SILVER_TABLE).glob("*.parquet"))
    fp = _fingerprint(files, vehicles)
    dest = Path(gold) / "surprise" / "surprise.parquet"
    stored = None
    if dest.exists():
        md = pq.read_schema(dest).metadata or {}
        stored = json.loads(md[b"drivelog"]).get("fingerprint") if b"drivelog" in md else None
    if force or stored != fp:
        tbl = build(silver, vehicles)
        tbl = tbl.replace_schema_metadata({"drivelog": json.dumps({"fingerprint": fp, "version": RANK_VERSION})})
        write_parquet_atomic(tbl, dest)
    else:
        s.skipped = True
        tbl = pq.read_table(dest)
    s.seconds = tbl.num_rows
    for v in tbl.column("vehicle").to_pylist():
        s.by_vehicle[v] = s.by_vehicle.get(v, 0) + 1
    refresh_views(con, bronze)
    con.close()
    s.elapsed = time.perf_counter() - t0
    return s


# ---------- comparing with the rules ----------

OVERLAP_SQL = f"""
    SELECT s.route_id, s.segment_num, s.t, s.score, s.pct, s.vehicle,
           (SELECT string_agg(DISTINCT e.event_type, ',') FROM events e
             WHERE e.route_id = s.route_id AND e.segment_num = s.segment_num
               AND s.t < e.t_end + {EVENT_PAD_S} AND s.t + 1 > e.t_start - {EVENT_PAD_S}) AS rule_types
    FROM surprise s
"""


def compare(con, ks=(20, 50, 100), top_frac: float = 0.01) -> dict:
    rows = con.execute(OVERLAP_SQL + " ORDER BY s.pct DESC, s.score DESC, s.route_id, s.segment_num, s.t").fetchall()
    flagged = [r[6] is not None for r in rows]
    res = {"seconds": len(rows), "base_rate": sum(flagged) / len(rows) if rows else float("nan"), "precision_at": {}}
    for k in ks:
        k2 = min(k, len(rows))
        res["precision_at"][k] = (sum(flagged[:k2]) / k2) if k2 else float("nan")
    n_top = max(1, int(round(top_frac * len(rows))))
    cutoff = rows[n_top - 1][4] if rows else 100.0
    ev = con.execute(f"""
        SELECT e.event_type, e.event_id,
               max(s.pct) AS best_pct
        FROM events e JOIN surprise s
          ON s.route_id = e.route_id AND s.segment_num = e.segment_num
         AND s.t < e.t_end + {EVENT_PAD_S} AND s.t + 1 > e.t_start - {EVENT_PAD_S}
        GROUP BY 1, 2""").fetchall()
    by: dict[str, list] = {}
    for t, _, best in ev:
        by.setdefault(t, []).append(best >= cutoff)
    res["top_frac"], res["top_n"], res["cutoff_pct"] = top_frac, n_top, cutoff
    res["recall_top"] = {t: (sum(v), len(v)) for t, v in sorted(by.items())}
    allv = [x for v in by.values() for x in v]
    res["recall_top_all"] = (sum(allv), len(allv))
    return res


def top_unflagged(con, n: int = 10, gap_s: float = 10.0) -> list[dict]:
    """Most surprising seconds with no rule event within 1 s; at most one per gap_s of a segment."""
    rows = con.execute(f"""
        WITH o AS ({OVERLAP_SQL})
        SELECT o.route_id, o.segment_num, o.vehicle, o.t, o.score, o.pct, s.top_feature,
               s.speed_mean, s.accel_min, s.accel_max, s.jerk_max, s.steer_rate_max, s.yaw_max, s.lat_accel_max,
               s.headway_min, s.closing_max, s.has_lead
        FROM o JOIN surprise s USING (route_id, segment_num, t)
        WHERE o.rule_types IS NULL
        ORDER BY o.pct DESC, o.score DESC, o.route_id, o.segment_num, o.t""").fetchall()
    names = ["route_id", "segment_num", "vehicle", "t", "score", "pct", "top_feature", "speed_mean", "accel_min",
             "accel_max", "jerk_max", "steer_rate_max", "yaw_max", "lat_accel_max", "headway_min", "closing_max", "has_lead"]
    out, taken = [], {}
    for r in rows:
        d = dict(zip(names, r))
        key = (d["route_id"], d["segment_num"])
        if any(abs(d["t"] - t) < gap_s for t in taken.get(key, [])):
            continue
        taken.setdefault(key, []).append(d["t"])
        out.append(d)
        if len(out) == n:
            break
    return out


def to_candidates(found: list[dict], pad_s: float = 2.0) -> list[dict]:
    out = []
    for d in found:
        a = round(d["t"] - pad_s, 1)
        cid = "srp_" + hashlib.sha1(f"{d['route_id']}/{d['segment_num']}/{d['t']:.1f}".encode()).hexdigest()[:12]
        out.append(dict(candidate_id=cid, source="surprise", event_type="", route_id=d["route_id"],
                        segment_num=int(d["segment_num"]), vehicle=d["vehicle"], t_start=a, t_end=round(d["t"] + 1 + pad_s, 1)))
    return out


def report(res: dict, found: list[dict], summary: RankSummary) -> str:
    from .quality import _md_table

    pct = lambda x: "-" if x != x else f"{x:.0%}"
    pk = [(f"top {k}", pct(v)) for k, v in res["precision_at"].items()]
    rec = [(t, f"{h} of {n}", pct(h / n if n else float("nan"))) for t, (h, n) in res["recall_top"].items()]
    h, n = res["recall_top_all"]
    rec.append(("all", f"{h} of {n}", pct(h / n if n else float("nan"))))
    top = [(f"{d['route_id'].split('|')[-1]}/{d['segment_num']}", d["vehicle"], f"{d['t']:.1f}", f"{d['pct']:.2f}",
            d["top_feature"], f"{d['speed_mean'] * MPS_TO_MPH:.0f}", f"{d['accel_min']:.2f}", f"{d['jerk_max']:.1f}",
            f"{d['steer_rate_max']:.0f}", f"{d['yaw_max']:.1f}", f"{d['lat_accel_max']:.2f}", f"{d['headway_min']:.2f}")
           for d in found]
    return "\n".join([
        "# Surprise ranking (isolation forest) vs the rules\n",
        f"{res['seconds']:,} one-second windows scored (moving > {MIN_MPH:.0f} mph), one model per vehicle: "
        + ", ".join(f"{v} {c:,}" for v, c in sorted(summary.by_vehicle.items())) + ". "
        f"{pct(res['base_rate'])} of all seconds are within {EVENT_PAD_S:.0f} s of a rule event.\n",
        "## Do the most surprising seconds overlap rule events?\n",
        "Precision@k here means: of the k most surprising seconds, the share within 1 s of any rule event. "
        "It is agreement with the rules, not correctness: neither side has been checked by a human yet.\n",
        _md_table(pk, ["seconds", "overlap a rule event"]),
        f"\n## How many rule events reach the top {res['top_frac']:.0%} ({res['top_n']} seconds, percentile ≥ {res['cutoff_pct']:.2f})?\n",
        _md_table(rec, ["rule", "events in top 1%", "share"]),
        "\n## Most surprising seconds that no rule flagged\n",
        "One per 10 s of a segment. top_feature is the feature furthest from that car's median, in IQRs: "
        "a hint at why the model found it unusual, not a cause.\n",
        _md_table(top, ["segment", "car", "t", "pct", "top feature", "mph", "min accel", "max jerk", "steer rate",
                        "yaw", "lat accel", "min headway"]),
    ])
