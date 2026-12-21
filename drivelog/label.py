"""Hand labels: ground truth for the rule-based detectors (milestone 4).

Three commands:

  drivelog candidates --n 100 --seed 0
      Writes labels/candidates.csv (and a plot per candidate in labels/plots/):
        event      every detected event
        near_miss  moments just under a rule's threshold (brakes between -2.0 and
                   -2.5 m/s^2, swerves at 18-25 deg/s, headway 0.8-1.0 s, cut-ins with a
                   6-10 m drop, weaker lane changes), found by re-running the detectors
                   with relaxed thresholds and dropping anything a real rule caught
        random     calm 6 s windows away from any event or near miss, to see what the
                   rules miss entirely
      Deterministic for a given seed and Gold/Silver state.

  drivelog label [--no-open] [--redo ID]
      Walks through unlabelled candidates: prints a summary, opens the plot, asks
      real event? / true type / severity 1-3 / note, and appends to labels/labels.csv.
      Quitting and re-running resumes; the latest row per candidate wins.

  drivelog evaluate
      Writes reports/rule_eval.md: precision per rule with Wilson 95% intervals,
      recall estimated from near-miss and random candidates labelled as real, a
      confusion table, and the sensor-glitch list. Works on partial labels.

labels/labels.csv is committed: hand labels are the one artefact here that cannot be
rebuilt from the raw data. labels/plots/ is regenerated and git-ignored.
"""

from __future__ import annotations

import contextlib
import copy
import csv
import hashlib
import math
import random
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import numpy as np
import pyarrow.parquet as pq

from . import detect
from .silver import TABLE as SILVER_TABLE

EVENT_TYPES = ["hard_brake", "moderate_brake", "lane_change", "swerve", "cut_in", "tailgating"]
TRUE_TYPES = EVENT_TYPES + ["other", "sensor_glitch", "none"]
CANDIDATE_FIELDS = ["candidate_id", "source", "event_type", "route_id", "segment_num", "vehicle", "t_start", "t_end"]
LABEL_FIELDS = ["candidate_id", "is_event", "true_type", "severity", "note", "labeled_at"]
RANDOM_WINDOW_S = 6.0
PLOT_PAD_S = 8.0
MPH = detect.MPS_TO_MPH

# Relaxed thresholds for near misses: what each rule would catch if it were looser.
NEAR_MISS_CONFIG = {
    "hard_brake": {"accel": -2.0},
    "moderate_brake": {"accel": -1e9},          # off: the relaxed hard_brake covers it
    "swerve": {"rate_dps": 18.0},
    "tailgating": {"headway_s": 1.0},
    "cut_in": {"drop_m": 6.0},
    "lane_change": {"yaw_dps": 0.5, "lateral_m": (1.0, 8.0)},
}
# relaxed detector type -> the rule it nearly triggered
NEAR_MISS_AS = {"hard_brake": "moderate_brake"}


def _cid(prefix: str, *parts) -> str:
    return prefix + hashlib.sha1("/".join(str(p) for p in parts).encode()).hexdigest()[:12]


@contextlib.contextmanager
def relaxed_rules(overrides: dict):
    saved = copy.deepcopy(detect.CONFIG)
    try:
        for kind, vals in overrides.items():
            detect.CONFIG[kind].update(vals)
        yield
    finally:
        detect.CONFIG.clear()
        detect.CONFIG.update(saved)


# ---------- candidates ----------

def _segments(silver: Path) -> list[Path]:
    return sorted((Path(silver) / SILVER_TABLE).glob("*.parquet"))


def build_candidates(con, silver: Path, n: int = 100, seed: int = 0, near_frac: float = 0.2) -> list[dict]:
    vehicles = dict(con.execute("SELECT route_id, vehicle FROM routes").fetchall())
    events = con.execute("""
        SELECT event_id, event_type, route_id, segment_num, vehicle, t_start, t_end
        FROM events ORDER BY route_id, segment_num, t_start, event_type""").fetchall()
    out = [dict(candidate_id=e[0], source="event", event_type=e[1], route_id=e[2], segment_num=int(e[3]),
                vehicle=e[4], t_start=round(e[5], 2), t_end=round(e[6], 2)) for e in events]
    busy: dict[tuple, list[tuple[str, float, float]]] = {}
    for c in out:
        busy.setdefault((c["route_id"], c["segment_num"]), []).append((c["event_type"], c["t_start"], c["t_end"]))
    family = lambda t: "brake" if t in ("hard_brake", "moderate_brake") else t

    # near misses: relaxed detectors, minus anything a real rule of the same family caught
    pool = []
    with relaxed_rules(NEAR_MISS_CONFIG):
        for f in _segments(silver):
            tbl = pq.read_table(f)
            if tbl.num_rows == 0:
                continue
            rid = tbl.column("route_id")[0].as_py()
            ev = detect.detect_segment(tbl, vehicles.get(rid, "unknown")).to_pylist()
            for e in ev:
                kind = NEAR_MISS_AS.get(e["event_type"], e["event_type"])
                key = (e["route_id"], int(e["segment_num"]))
                if any(family(k) == family(kind) and e["t_start"] < b + 1 and a - 1 < e["t_end"] for k, a, b in busy.get(key, [])):
                    continue
                pool.append(dict(candidate_id=_cid("nm_", key[0], key[1], kind, f"{e['t_start']:.1f}"), source="near_miss",
                                 event_type=kind, route_id=key[0], segment_num=key[1], vehicle=e["vehicle"],
                                 t_start=round(e["t_start"], 2), t_end=round(e["t_end"], 2)))
    rng = random.Random(seed)
    n_near = max(0, round(n * near_frac))
    by_type: dict[str, list[dict]] = {}
    for c in sorted(pool, key=lambda c: c["candidate_id"]):
        by_type.setdefault(c["event_type"], []).append(c)
    for v in by_type.values():
        rng.shuffle(v)
    near = []
    while len(near) < n_near and any(by_type.values()):  # round-robin over types
        for k in sorted(by_type):
            if by_type[k] and len(near) < n_near:
                near.append(by_type[k].pop())
    out += near
    for c in near:
        busy.setdefault((c["route_id"], c["segment_num"]), []).append((c["event_type"], c["t_start"], c["t_end"]))

    # random calm windows
    n_rand = max(0, n - len(out))
    segs = con.execute("SELECT route_id, segment_num, min(t), max(t) FROM vehicle_state_10hz GROUP BY 1, 2 ORDER BY 1, 2").fetchall()
    tries = 0
    while n_rand and segs and tries < n_rand * 100:
        tries += 1
        rid, sn, lo, hi = segs[rng.randrange(len(segs))]
        if hi - lo < RANDOM_WINDOW_S + 1:
            continue
        a = round(rng.uniform(lo, hi - RANDOM_WINDOW_S), 1)
        b = round(a + RANDOM_WINDOW_S, 1)
        if any(a < y + 2 and x - 2 < b for _, x, y in busy.get((rid, sn), [])):
            continue
        mph = con.execute("SELECT avg(speed_mps) FROM vehicle_state_10hz WHERE route_id = ? AND segment_num = ? AND t BETWEEN ? AND ?",
                          [rid, sn, a, b]).fetchone()[0]
        if mph is None or mph * MPH < 10:
            continue
        out.append(dict(candidate_id=_cid("rnd_", rid, sn, f"{a:.1f}"), source="random", event_type="", route_id=rid,
                        segment_num=int(sn), vehicle=vehicles.get(rid, "unknown"), t_start=a, t_end=b))
        busy.setdefault((rid, sn), []).append(("random", a, b))
        n_rand -= 1
    return out


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fields})
    tmp.replace(path)


def read_csv(path: Path) -> list[dict]:
    path = Path(path)
    if not path.exists():
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


# ---------- the data behind a candidate ----------

def window(con, c: dict, pad: float = PLOT_PAD_S) -> dict[str, np.ndarray]:
    t0, t1 = float(c["t_start"]), float(c["t_end"])
    rows = con.execute("""
        SELECT t, speed_mps, accel_mps2, imu_ax, steering_deg, steering_rate_dps, yaw_rate_dps, lead_dist_m
        FROM vehicle_state_10hz WHERE route_id = ? AND segment_num = ? AND t BETWEEN ? AND ? ORDER BY t
    """, [c["route_id"], int(c["segment_num"]), t0 - pad, t1 + pad]).fetchall()
    names = ["t", "speed", "accel", "imu_ax", "steer", "steer_rate", "yaw", "lead"]
    cols = list(zip(*rows)) if rows else [()] * len(names)
    w = {k: np.array([np.nan if v is None else v for v in col], dtype=float) for k, col in zip(names, cols)}
    with np.errstate(divide="ignore", invalid="ignore"):
        w["mph"] = w["speed"] * MPH
        w["headway"] = np.where(w["speed"] > 1, w["lead"] / w["speed"], np.nan)
    return w


def _f(x, nd=1):
    return "-" if x is None or not np.isfinite(x) else f"{x:.{nd}f}"


def key_numbers(w: dict, t0: float, t1: float) -> dict:
    m = (w["t"] >= t0) & (w["t"] <= t1) if w["t"].size else np.array([], bool)
    pick = lambda k, fn: float(fn(w[k][m])) if m.any() and np.isfinite(w[k][m]).any() else float("nan")
    return {"max_mph": pick("mph", np.nanmax), "min_accel": pick("accel", np.nanmin),
            "max_steer_rate": pick("steer_rate", lambda x: np.nanmax(np.abs(x))),
            "min_lead": pick("lead", np.nanmin), "min_headway": pick("headway", np.nanmin)}


def summary(c: dict, k: dict) -> str:
    guess = c["event_type"] or ("(none: random window)" if c["source"] == "random" else "(no rule fired)")
    return (f"{c['source']:9s} {guess:15s} {c['vehicle']:11s} {c['route_id']}/{c['segment_num']}  "
            f"t={float(c['t_start']):.1f}..{float(c['t_end']):.1f}\n"
            f"  max {_f(k['max_mph'])} mph | min accel {_f(k['min_accel'], 2)} m/s2 | max steer rate {_f(k['max_steer_rate'])} deg/s | "
            f"min lead {_f(k['min_lead'])} m | min headway {_f(k['min_headway'], 2)} s")


# ---------- plots ----------

def plot_candidate(con, c: dict, out: Path) -> Path:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    w = window(con, c)
    t0, t1 = float(c["t_start"]), float(c["t_end"])
    k = key_numbers(w, t0, t1)
    x = w["t"] - t0
    fig, axes = plt.subplots(5, 1, figsize=(9, 9), sharex=True, constrained_layout=True)
    panels = [
        ([("mph", "speed (mph)", "C0")], None),
        ([("accel", "CAN accel", "C0"), ("imu_ax", "IMU x", "C1")], None),
        ([("steer", "steering (deg)", "C0")], ("steer_rate", "steering rate (deg/s)", "C3")),
        ([("yaw", "yaw rate (deg/s, left +)", "C0")], None),
        ([("lead", "lead distance (m)", "C0")], ("headway", "time headway (s)", "C2")),
    ]
    for ax, (left, right) in zip(axes, panels):
        for key, lab, col in left:
            ax.plot(x, w[key], color=col, lw=1.4, label=lab)
        ax.axvspan(0, t1 - t0, color="0.85", zorder=0)
        ax.set_ylabel(left[0][1] if len(left) == 1 else "m/s²", fontsize=8)
        ax.grid(alpha=0.3)
        if len(left) > 1:
            ax.legend(fontsize=7, loc="upper right")
        if right:
            ax2 = ax.twinx()
            ax2.plot(x, w[right[0]], color=right[2], lw=1.0, ls="--")
            ax2.set_ylabel(right[1], fontsize=8, color=right[2])
    axes[2].axhline(0, color="0.5", lw=0.6)
    axes[3].axhline(0, color="0.5", lw=0.6)
    axes[-1].set_xlabel("seconds from candidate start (shaded = candidate span)")
    guess = c["event_type"] or ("random window" if c["source"] == "random" else f"{c['source']} (no rule fired)")
    fig.suptitle(f"{c['candidate_id']}  {c['source']}: {guess}  ({c['vehicle']})\n"
                 f"{c['route_id']}/{c['segment_num']}  t={t0:.1f}  |  max {_f(k['max_mph'])} mph, min accel {_f(k['min_accel'], 2)}, "
                 f"steer rate {_f(k['max_steer_rate'])}, lead {_f(k['min_lead'])} m, headway {_f(k['min_headway'], 2)} s",
                 fontsize=9)
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=90)
    plt.close(fig)
    return out


def plot_all(con, candidates: list[dict], plots_dir: Path, force: bool = False) -> int:
    made = 0
    for c in candidates:
        p = Path(plots_dir) / f"{c['candidate_id']}.png"
        if force or not p.exists():
            plot_candidate(con, c, p)
            made += 1
    return made


# ---------- labelling ----------

def latest_labels(labels: list[dict]) -> dict[str, dict]:
    return {r["candidate_id"]: r for r in labels}


def append_label(path: Path, row: dict) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=LABEL_FIELDS)
        if new:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in LABEL_FIELDS})


def _open_file(path: Path, opener: str | None) -> None:
    if not opener:
        return
    try:
        subprocess.Popen([opener, str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except OSError:
        pass


def run_labelling(con, candidates_path: Path, labels_path: Path, plots_dir: Path, opener: str | None = "open",
                  redo: str | None = None, ask: Callable[[str], str] = input, show: Callable[[str], None] = print) -> dict:
    cands = read_csv(candidates_path)
    done = latest_labels(read_csv(labels_path))
    if redo:
        queue = [c for c in cands if c["candidate_id"] == redo]
        if not queue:
            show(f"no candidate {redo} in {candidates_path}")
            return {"labelled": 0, "remaining": 0}
    else:
        queue = [c for c in cands if c["candidate_id"] not in done]
    show(f"{len(done)} of {len(cands)} labelled; {len(queue)} to go. Enter keeps the [default]; q quits (progress is saved).")
    stats = {"labelled": 0, "skipped": 0}
    for i, c in enumerate(queue, 1):
        w = window(con, c, pad=0.0)
        show(f"\n[{i}/{len(queue)}] {c['candidate_id']}\n  " + summary(c, key_numbers(w, float(c["t_start"]), float(c["t_end"]))))
        png = Path(plots_dir) / f"{c['candidate_id']}.png"
        try:
            if not png.exists():
                plot_candidate(con, c, png)
            show(f"  plot: {png}")
            _open_file(png, opener)
        except ImportError:
            show("  (matplotlib not installed: pip install -e '.[label]' for plots)")
        ans = ""
        while ans not in ("y", "n", "s", "q"):
            ans = (ask("  Real event? [y/n/s=skip/q=quit] ") or "").strip().lower()[:1]
        if ans == "q":
            break
        if ans == "s":
            stats["skipped"] += 1
            continue
        default = (c["event_type"] or "other") if ans == "y" else "none"
        ttype = None
        while ttype not in TRUE_TYPES:
            raw = (ask(f"  True type [{default}] ({', '.join(TRUE_TYPES)}): ") or "").strip().lower()
            ttype = raw or default
        sev = ""
        if ans == "y" and ttype not in ("none", "sensor_glitch"):
            while sev not in ("1", "2", "3"):
                sev = (ask("  Severity 1=mild 2=clear 3=dangerous [2]: ") or "").strip() or "2"
        note = (ask("  Note (optional): ") or "").strip()
        append_label(labels_path, {"candidate_id": c["candidate_id"], "is_event": int(ans == "y"), "true_type": ttype,
                                   "severity": sev, "note": note,
                                   "labeled_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        stats["labelled"] += 1
    stats["remaining"] = len([c for c in cands if c["candidate_id"] not in latest_labels(read_csv(labels_path))])
    return stats


# ---------- evaluation ----------

def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """Wilson score 95% interval for k successes out of n."""
    if n == 0:
        return (float("nan"), float("nan"))
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (max(0.0, (c - h) / d), min(1.0, (c + h) / d))


def evaluate(candidates: list[dict], labels: list[dict], current_ids: set | None = None) -> dict:
    lab = latest_labels(labels)
    rows = [(c, lab[c["candidate_id"]]) for c in candidates if c["candidate_id"] in lab]
    real = lambda l: l["is_event"] in ("1", 1, True)
    res = {"n_candidates": len(candidates), "n_labelled": len(rows), "by_source": {}, "rules": {}, "confusion": {},
           "glitches": [], "random": {}}
    for c in candidates:
        s = res["by_source"].setdefault(c["source"], [0, 0])
        s[0] += 1
        s[1] += c["candidate_id"] in lab
    for t in EVENT_TYPES:
        det = [(c, l) for c, l in rows if c["source"] == "event" and c["event_type"] == t]
        tp = sum(1 for c, l in det if real(l) and l["true_type"] == t)
        # misses: real events of type t that the rule did not flag as t
        fn = sum(1 for c, l in rows if real(l) and l["true_type"] == t and not (c["source"] == "event" and c["event_type"] == t))
        res["rules"][t] = {"labelled": len(det), "tp": tp, "precision": tp / len(det) if det else float("nan"),
                           "precision_ci": wilson(tp, len(det)), "missed": fn,
                           "recall": tp / (tp + fn) if tp + fn else float("nan"), "recall_ci": wilson(tp, tp + fn)}
    for c, l in rows:
        detected = c["event_type"] if c["source"] == "event" else f"({c['source']})"
        key = (detected, l["true_type"] if real(l) or l["true_type"] == "sensor_glitch" else "none")
        res["confusion"][key] = res["confusion"].get(key, 0) + 1
        if l["true_type"] == "sensor_glitch":
            res["glitches"].append((c["candidate_id"], f"{c['route_id']}/{c['segment_num']}", c["t_start"], c["event_type"], l["note"]))
    # the candidate pool is frozen at the detector version that built it; when the rules have
    # changed since, show how precision moves for the events the current rules still flag
    res["current"] = {}
    if current_ids is not None:
        for t in EVENT_TYPES:
            det = [(c, l) for c, l in rows if c["source"] == "event" and c["event_type"] == t]
            keep = [(c, l) for c, l in det if c["candidate_id"] in current_ids]
            if len(keep) == len(det):
                continue
            tp = sum(1 for c, l in keep if real(l) and l["true_type"] == t)
            dropped_real = sum(1 for c, l in det if c["candidate_id"] not in current_ids and real(l) and l["true_type"] == t)
            res["current"][t] = {"kept": len(keep), "dropped": len(det) - len(keep), "tp": tp,
                                 "precision": tp / len(keep) if keep else float("nan"),
                                 "precision_ci": wilson(tp, len(keep)), "dropped_real": dropped_real}
    rnd = [(c, l) for c, l in rows if c["source"] == "random"]
    hits = sum(1 for c, l in rnd if real(l))
    res["random"] = {"labelled": len(rnd), "with_event": hits, "ci": wilson(hits, len(rnd))}
    return res


def evaluation_report(res: dict) -> str:
    from .quality import _md_table

    pct = lambda x: "-" if x != x else f"{x:.0%}"
    ci = lambda a: "-" if a[0] != a[0] else f"{a[0]:.0%}–{a[1]:.0%}"
    src = [(s, n, k) for s, (n, k) in sorted(res["by_source"].items())]
    rules = [(t, r["labelled"], r["tp"], pct(r["precision"]), ci(r["precision_ci"]), r["missed"], pct(r["recall"]), ci(r["recall_ci"]))
             for t, r in res["rules"].items()]
    detected = sorted({d for d, _ in res["confusion"]})
    truths = sorted({t for _, t in res["confusion"]})
    conf = [(d, *[res["confusion"].get((d, t), 0) for t in truths]) for d in detected]
    r = res["random"]
    lines = [
        "# Rule evaluation against hand labels\n",
        f"**{res['n_labelled']} of {res['n_candidates']} candidates labelled.** Numbers are provisional until all are.\n",
        _md_table(src, ["source", "candidates", "labelled"]),
        "## Precision and recall per rule\n",
        "Precision: of the events a rule flagged and a human labelled, the share that are real events of that type. "
        "Recall is estimated from the candidate pool only: misses are near-miss, random or other-rule candidates "
        "labelled as this type, so it is an upper bound on true recall. Intervals are Wilson 95%.\n",
        _md_table(rules, ["rule", "labelled", "true positives", "precision", "95% CI", "missed", "recall", "95% CI"]),
        *([] if not res.get("current") else [
            "## Rules changed since the candidates were drawn\n",
            "Labelled events the current rules no longer flag are 'dropped'. A good change drops false alarms "
            "(dropped real = 0) and raises precision on what is kept.\n",
            _md_table([(t, r["kept"], r["dropped"], r["dropped_real"], pct(r["precision"]), ci(r["precision_ci"]))
                       for t, r in res["current"].items()],
                      ["rule", "kept", "dropped", "dropped but real", "precision (kept)", "95% CI"])]),
        "## Confusion: what the rule said vs what the labeller saw\n",
        _md_table(conf, ["detected \\ true"] + truths) if conf else "_no labels yet_\n",
        "## Random windows\n",
        f"{r['with_event']} of {r['labelled']} random calm {RANDOM_WINDOW_S:.0f} s windows held a real event no rule caught"
        + (f" (95% CI {ci(r['ci'])})." if r["labelled"] else "."),
        "\n## Sensor glitches\n",
        _md_table(res["glitches"], ["candidate", "segment", "t_start", "rule", "note"]),
    ]
    return "\n".join(lines)
