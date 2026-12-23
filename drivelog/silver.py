"""Bronze -> Silver: one aligned 10 Hz vehicle-state table per segment.

Bronze keeps every sensor at its own rate and clock. Silver puts the signals the
event detectors need on one 10 Hz grid per segment, so a detector is plain SQL
over rows instead of a multi-sensor join.

Grid: every 0.1 s over the span where both CAN speed and CAN steering exist.

How each column is attached (and what was checked on real comma2k19 data, 20
segments of chunk 1, one vehicle, probably the RAV4 given its radar addresses):

  speed_mps          CAN/speed v0, linear interpolation. m/s (max 35.4 = 79 mph).
  accel_mps2         derivative of CAN speed: speed is smoothed with a centred
                     0.3 s moving average at its native ~90 Hz, then a centred
                     difference over +-0.2 s, then interpolated. Everything is
                     centred, so it adds no lag (it does blunt sub-0.5 s spikes).
  imu_ax, imu_ay     IMU/accelerometer v0, v1, centred 0.1 s average, interpolated.
                     Device frame on real data: x forward, y right, z down (z reads
                     -9.8 at rest). Checked: CAN-derived accel correlates 0.68 with
                     x, 0.03 with y, -0.07 with z. x carries a ~ -0.8 m/s^2 offset
                     (mount pitch / bias), so compare shapes, not absolute values.
  steering_deg       CAN/steering_angle v0, interpolated. Degrees, left positive.
  steering_rate_dps  centred difference over +-0.1 s of steering smoothed over 0.2 s.
  yaw_rate_dps       -IMU/gyro v2 in deg/s, so left is positive like steering.
                     Checked: steering*speed correlates -0.96 with gyro z (z down).
  lead_dist_m,       CAN/radar. Real column layout: [dRel m, yRel m, vRel m/s, aRel,
  lead_rel_speed     yvRel, track address, new_track]; aRel and yvRel are always
                     NaN, addresses 528-543 (16 tracks). For each scan (tracks of
                     one scan are spread over ~10 ms, see ingest.message_times) the
                     lead is the nearest track with |yRel| < LANE_HALF_WIDTH_M.
                     The Honda radar (addresses 1072-1093) reports empty track slots
                     as dRel 258.64 m, yRel 0, vRel 0; those are ignored.
                     Attached as-of (no interpolation: the lead can switch between
                     scans) and blanked when the scan is older than 0.25 s or no
                     track is in lane. vRel < 0 means closing in. lead_track is
                     the lead's radar track address, so a change marks a new lead.
  *_age_ms           grid time minus the newest sample at or before it, per
                     source. Tells a detector how fresh each value is.

Idempotent like ingest: each output records a fingerprint of its Bronze inputs and
SILVER_VERSION in the Parquet metadata, and is skipped while that is unchanged.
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

from .ingest import SCAN_TOL_S, write_parquet_atomic

SILVER_VERSION = "4"
HZ = 10
LANE_HALF_WIDTH_M = 1.5
LEAD_MAX_AGE_S = 0.25
# The Honda radar fills unused track slots with dRel = 258.64 m, yRel = 0, vRel = 0.
# Those placeholders sit dead centre "in lane", so anything this far is not a target.
RADAR_EMPTY_SLOT_M = 250.0
TABLE = "vehicle_state_10hz"

INPUTS = {
    "speed": "CAN.speed",
    "steer": "CAN.steering_angle",
    "accel": "IMU.accelerometer",
    "gyro": "IMU.gyro",
    "radar": "CAN.radar",
}
FIELDS = [
    ("route_id", pa.string()), ("segment_num", pa.int16()), ("t", pa.float64()),
    ("speed_mps", pa.float64()), ("accel_mps2", pa.float64()),
    ("imu_ax", pa.float64()), ("imu_ay", pa.float64()),
    ("steering_deg", pa.float64()), ("steering_rate_dps", pa.float64()),
    ("yaw_rate_dps", pa.float64()),
    ("lead_dist_m", pa.float64()), ("lead_rel_speed", pa.float64()), ("lead_track", pa.float64()),
    ("speed_age_ms", pa.float64()), ("steer_age_ms", pa.float64()),
    ("imu_age_ms", pa.float64()), ("gyro_age_ms", pa.float64()), ("lead_age_ms", pa.float64()),
]
SCHEMA = pa.schema(FIELDS)


@dataclass
class SilverSummary:
    seen: int = 0
    built: int = 0
    skipped: int = 0
    empty: int = 0
    rows: int = 0
    seconds: float = 0.0


# ---------- small numeric helpers ----------

def smooth(t: np.ndarray, x: np.ndarray, window_s: float) -> np.ndarray:
    """Centred moving average over roughly window_s seconds (no phase lag)."""
    if t.size < 3:
        return x
    dt = float(np.median(np.diff(t))) or 0.01
    n = max(1, int(round(window_s / dt)))
    if n <= 1:
        return x
    k = np.ones(n) / n
    pad = n // 2
    xp = np.pad(x, (pad, n - 1 - pad), mode="edge")
    return np.convolve(xp, k, mode="valid")


def deriv(t: np.ndarray, x: np.ndarray, h: float) -> np.ndarray:
    """Centred difference (x(t+h) - x(t-h)) / 2h. A wider baseline than adjacent
    samples keeps sample-level noise of a ~90 Hz signal from swamping the slope."""
    return (np.interp(t + h, t, x) - np.interp(t - h, t, x)) / (2 * h)


def asof_index(src_t: np.ndarray, grid: np.ndarray) -> np.ndarray:
    """Index of the newest src sample at or before each grid time (-1 if none)."""
    return np.searchsorted(src_t, grid, side="right") - 1


def age_ms(src_t: np.ndarray, grid: np.ndarray) -> np.ndarray:
    i = asof_index(src_t, grid)
    out = np.full(grid.size, np.nan)
    ok = i >= 0
    out[ok] = (grid[ok] - src_t[i[ok]]) * 1000.0
    return out


def interp(src_t: np.ndarray, x: np.ndarray, grid: np.ndarray) -> np.ndarray:
    out = np.interp(grid, src_t, x)
    out[(grid < src_t[0]) | (grid > src_t[-1])] = np.nan
    return out


def lead_per_scan(t: np.ndarray, v: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Per radar scan: (scan time, lead distance, lead relative speed, lead track address);
    NaN when no track is in lane (address NaN too when the radar has no address column)."""
    starts = np.concatenate([[True], np.diff(t) > SCAN_TOL_S])
    scan_id = np.cumsum(starts) - 1
    n = int(scan_id[-1]) + 1
    scan_t = t[starts]
    dist = np.full(n, np.nan)
    rel = np.full(n, np.nan)
    track = np.full(n, np.nan)
    in_lane = ((np.abs(v[:, 1]) < LANE_HALF_WIDTH_M) & (v[:, 0] > 0) & np.isfinite(v[:, 0])
               & (v[:, 0] < RADAR_EMPTY_SLOT_M))
    idx = np.flatnonzero(in_lane)
    if idx.size:
        # nearest in-lane track per scan: sort by (scan, distance), keep first per scan
        order = idx[np.lexsort((v[idx, 0], scan_id[idx]))]
        first = np.concatenate([[True], np.diff(scan_id[order]) > 0])
        keep = order[first]
        dist[scan_id[keep]] = v[keep, 0]
        rel[scan_id[keep]] = v[keep, 2]
        if v.shape[1] > 5:
            track[scan_id[keep]] = v[keep, 5]
    return scan_t, dist, rel, track


# ---------- per segment ----------

def _read(path: Path) -> tuple[np.ndarray, np.ndarray] | None:
    if not path.exists():
        return None
    tbl = pq.read_table(path)
    t = tbl.column("t").to_numpy()
    vcols = sorted((c for c in tbl.column_names if c.startswith("v") and c[1:].isdigit()), key=lambda c: int(c[1:]))
    v = np.column_stack([tbl.column(c).to_numpy(zero_copy_only=False).astype(np.float64) for c in vcols])
    return t, v


def build_segment(inputs: dict[str, Path], route_id: str, segment_num: int) -> pa.Table | None:
    sp, st = _read(inputs["speed"]), _read(inputs["steer"])
    if sp is None or st is None:
        return None
    (ts, vs), (tst, vst) = sp, st
    lo = np.ceil(max(ts[0], tst[0]) * HZ) / HZ
    hi = np.floor(min(ts[-1], tst[-1]) * HZ) / HZ
    if hi <= lo:
        return None
    grid = np.round(np.arange(lo, hi + 1e-9, 1.0 / HZ), 6)
    n = grid.size
    nan = np.full(n, np.nan)

    speed = vs[:, 0]
    acc_native = deriv(ts, smooth(ts, speed, 0.3), 0.2)
    steer = vst[:, 0]
    steer_rate_native = deriv(tst, smooth(tst, steer, 0.2), 0.1)
    cols = {
        "route_id": [route_id] * n,
        "segment_num": np.full(n, segment_num, dtype=np.int16),
        "t": grid,
        "speed_mps": interp(ts, speed, grid),
        "accel_mps2": interp(ts, acc_native, grid),
        "steering_deg": interp(tst, steer, grid),
        "steering_rate_dps": interp(tst, steer_rate_native, grid),
        "speed_age_ms": age_ms(ts, grid),
        "steer_age_ms": age_ms(tst, grid),
    }

    a = _read(inputs["accel"])
    if a is not None and a[1].shape[1] >= 2:
        ta, va = a
        cols["imu_ax"] = interp(ta, smooth(ta, va[:, 0], 0.1), grid)
        cols["imu_ay"] = interp(ta, smooth(ta, va[:, 1], 0.1), grid)
        cols["imu_age_ms"] = age_ms(ta, grid)
    g = _read(inputs["gyro"])
    if g is not None and g[1].shape[1] >= 3:
        tg, vg = g
        tg, keep = np.unique(tg, return_index=True)  # real gyro repeats some timestamps
        cols["yaw_rate_dps"] = -np.rad2deg(interp(tg, vg[keep, 2], grid))
        cols["gyro_age_ms"] = age_ms(tg, grid)
    r = _read(inputs["radar"])
    if r is not None and r[1].shape[1] >= 3:
        scan_t, dist, rel, track = lead_per_scan(*r)
        i = asof_index(scan_t, grid)
        ok = i >= 0
        lead_age = np.full(n, np.nan)
        lead_age[ok] = (grid[ok] - scan_t[i[ok]]) * 1000.0
        fresh = ok & (lead_age <= LEAD_MAX_AGE_S * 1000.0)
        ld, lr, lt = nan.copy(), nan.copy(), nan.copy()
        ld[fresh], lr[fresh], lt[fresh] = dist[i[fresh]], rel[i[fresh]], track[i[fresh]]
        cols.update(lead_dist_m=ld, lead_rel_speed=lr, lead_track=lt, lead_age_ms=lead_age)

    # from_pandas=True writes NaN as SQL NULL, so `lead_dist_m IS NULL` means "no lead"
    arrays = [pa.array(cols.get(name, nan), type=typ, from_pandas=True) for name, typ in FIELDS]
    return pa.Table.from_arrays(arrays, schema=SCHEMA)


def fingerprint(inputs: dict[str, Path]) -> str:
    h = hashlib.sha256(SILVER_VERSION.encode())
    for k in sorted(inputs):
        p = inputs[k]
        h.update(k.encode())
        if p.exists():
            st = p.stat()
            h.update(f"{st.st_size}:{st.st_mtime_ns}".encode())
    return h.hexdigest()


def _stored_fingerprint(path: Path) -> str | None:
    try:
        md = pq.read_schema(path).metadata or {}
    except Exception:
        return None
    return (md.get(b"drivelog") and json.loads(md[b"drivelog"]).get("fingerprint")) or None


def _work(job: tuple) -> tuple:
    """Worker side: build one segment's Silver file (or skip it). Never touches DuckDB."""
    inputs, route_id, num, dest, force = job
    fp = fingerprint(inputs)
    if not force and dest.exists() and _stored_fingerprint(dest) == fp:
        return route_id, num, "skipped", 0
    tbl = build_segment(inputs, route_id, num)
    if tbl is None:
        dest.unlink(missing_ok=True)
        return route_id, num, "empty", 0
    tbl = tbl.replace_schema_metadata({"drivelog": json.dumps({"fingerprint": fp, "version": SILVER_VERSION})})
    write_parquet_atomic(tbl, dest)
    return route_id, num, "built", tbl.num_rows


def run(bronze: Path, silver: Path, catalog: Path, force: bool = False, log=print, workers: int = 1) -> SilverSummary:
    from .catalog import connect, ensure_tables, refresh_views
    from .parallel import Progress, pmap

    started = time.perf_counter()
    s = SilverSummary()
    sig = Path(bronze) / "signals"
    out_dir = Path(silver) / TABLE
    con = connect(catalog)
    ensure_tables(con)
    seg_index = {
        r[0]: (r[1], r[2])
        for r in con.execute("SELECT segment_id, route_id, segment_num FROM ingest_ledger").fetchall()
    }
    # Bronze file key -> (route_id, segment_num), via the same naming ingest uses
    from .layout import Segment
    by_key = {}
    for seg_id, (route_id, num) in seg_index.items():
        dongle, start = route_id.split("|", 1) if "|" in route_id else (route_id, "")
        by_key[Segment(Path("."), dongle, start, num).file_key] = (route_id, num)

    jobs = []
    for speed_file in sorted((sig / f"signal={INPUTS['speed']}").glob("*.parquet")):
        key = speed_file.stem
        if key not in by_key:
            continue
        route_id, num = by_key[key]
        inputs = {name: sig / f"signal={k}" / f"{key}.parquet" for name, k in INPUTS.items()}
        jobs.append((inputs, route_id, num, out_dir / f"{key}.parquet", force))
    prog = Progress("silver", len(jobs)) if len(jobs) > 50 else None
    for route_id, num, outcome, rows in pmap(_work, jobs, workers=workers):
        s.seen += 1
        if prog:
            prog.step()
        if outcome == "skipped":
            s.skipped += 1
        elif outcome == "empty":
            s.empty += 1
            log(f"  empty   {route_id}/{num}  (no overlap of speed and steering)")
        else:
            s.built += 1
            s.rows += rows
            log(f"  built   {route_id}/{num}  rows={rows}")
    refresh_views(con, bronze)
    con.close()
    s.seconds = time.perf_counter() - started
    return s


# ---------- alignment check: CAN speed vs IMU on the hardest brakes ----------

def alignment_check(bronze: Path, top: int = 10, window_s: float = 3.0, max_lag_s: float = 0.5) -> list[dict]:
    """For each segment's hardest braking moment, the lag between the CAN-speed
    deceleration and the IMU longitudinal deceleration, at 100 Hz.

    Two estimates: peak-to-peak (time of min IMU ax minus time of min CAN accel) and
    cross-correlation over +-window_s around the event (positive lag = IMU later).
    """
    sig = Path(bronze) / "signals"
    out = []
    for speed_file in sorted((sig / f"signal={INPUTS['speed']}").glob("*.parquet")):
        key = speed_file.stem
        sp = _read(speed_file)
        a = _read(sig / f"signal={INPUTS['accel']}" / f"{key}.parquet")
        if sp is None or a is None:
            continue
        (ts, vs), (ta, va) = sp, a
        lo, hi = max(ts[0], ta[0]) + window_s, min(ts[-1], ta[-1]) - window_s
        if hi <= lo:
            continue
        grid = np.arange(lo - window_s, hi + window_s, 0.01)
        can = interp(ts, deriv(ts, smooth(ts, vs[:, 0], 0.3), 0.2), grid)
        imu = interp(ta, smooth(ta, va[:, 0], 0.3), grid)
        inner = (grid >= lo) & (grid <= hi)
        i0 = np.flatnonzero(inner)[np.nanargmin(can[inner])]
        w = (grid >= grid[i0] - window_s) & (grid <= grid[i0] + window_s)
        c = can[w] - np.nanmean(can[w])
        m = imu[w] - np.nanmean(imu[w])
        lags = np.arange(-int(max_lag_s * 100), int(max_lag_s * 100) + 1)
        xc = [np.nansum(c[max(0, -k): len(c) - max(0, k)] * m[max(0, k): len(m) - max(0, -k)]) for k in lags]
        j_imu = np.flatnonzero(w)[np.nanargmin(imu[w])]
        out.append({
            "segment": key, "t": round(float(grid[i0]), 2),
            "can_min_accel": round(float(can[i0]), 2), "imu_min_ax": round(float(imu[j_imu]), 2),
            "peak_lag_ms": round((grid[j_imu] - grid[i0]) * 1000.0),
            "xcorr_lag_ms": int(lags[int(np.argmax(xc))] * 10),
            "corr": round(float(np.corrcoef(c, m)[0, 1]), 2) if np.std(c) > 0 and np.std(m) > 0 else None,
        })
    out.sort(key=lambda r: r["can_min_accel"])
    return out[:top]
