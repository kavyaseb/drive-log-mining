"""Streaming replay: a simulated fleet of real drives through Redpanda -> Flink -> ClickHouse.

The cars are simulated. The rows are real: every message is a real 10 Hz row from Silver
`vehicle_state_10hz`. A "car" is a replay of the real drives in order, starting at its own place
in the drive list, on a shared fleet clock that runs `speedup` times faster than real time.

    drivelog stream-run --cars 200 --speedup 10 --minutes 10     # 20k msg/s for 10 minutes

One run: reset topics, tables and the Flink job; replay; wait for everything to drain; then check
the streamed events against batch `drivelog detect` and measure throughput, latency and lag.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
STREAM_DIR = ROOT / "streaming"
BOOTSTRAP = os.environ.get("DRIVELOG_KAFKA", "127.0.0.1:19092")
CLICKHOUSE = os.environ.get("DRIVELOG_CLICKHOUSE", "http://127.0.0.1:8123")
FLINK = os.environ.get("DRIVELOG_FLINK", "http://127.0.0.1:8081")
TOPIC, EVENTS_TOPIC, LATE_TOPIC = "vehicle_state", "events", "late_dead_letter"
PARTITIONS = 12
STREAM_TYPES = ("hard_brake", "moderate_brake", "tailgating")  # ported to Flink so far
TICK_MS = 100

# Silver column -> message key. The four the detectors use keep full precision, so the stream sees
# exactly the numbers batch saw; the rest are rounded to keep messages small.
FULL = {"speed_mps": "v", "accel_mps2": "a", "steering_rate_dps": "str", "lead_dist_m": "ld"}
ROUNDED = {"imu_ax": ("ax", 3), "imu_ay": ("ay", 3), "steering_deg": ("st", 2), "yaw_rate_dps": ("yaw", 3),
           "lead_rel_speed": ("lv", 2), "lead_track": ("lt", 0)}


# ---------- small clients ----------

def ch(sql: str, fmt: str | None = "JSONEachRow", timeout: float = 120) -> list[dict] | str:
    """Run one ClickHouse statement over HTTP."""
    q = sql if not fmt else f"{sql} FORMAT {fmt}"
    req = urllib.request.Request(CLICKHOUSE + "/?" + urllib.parse.urlencode({"database": "drivelog"}),
                                 data=q.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read().decode()
    if fmt == "JSONEachRow":
        return [json.loads(line) for line in body.splitlines() if line.strip()]
    return body


def flink(path: str, method: str = "GET") -> dict:
    req = urllib.request.Request(FLINK + path, method=method)
    with urllib.request.urlopen(req, timeout=30) as r:
        body = r.read().decode()
    return json.loads(body) if body.strip() else {}


def docker() -> str:
    exe = shutil.which("docker") or str(Path.home() / ".docker/bin/docker")
    if not Path(exe).exists():
        raise SystemExit("docker not found: install and open Docker Desktop first")
    return exe


def compose(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run([docker(), "compose", "-f", str(STREAM_DIR / "docker-compose.yml"), *args],
                          check=check, capture_output=True, text=True)


def export_config(path: Path = STREAM_DIR / "config.json") -> Path:
    """Write detect.py's thresholds for the Flink job, so batch and stream share one set of rules."""
    from .detect import CONFIG, DETECTOR_VERSION
    text = json.dumps({"version": DETECTOR_VERSION, "config": CONFIG}, indent=1) + "\n"
    if not path.exists() or path.read_text() != text:  # rewrite only on change: the Flink container reads it
        path.write_text(text)
    return path


# ---------- the replay data ----------

@dataclass
class Fleet:
    """Silver rows in (route, segment, t) order, pre-serialised, plus segment boundaries."""
    frags: list            # bytes per row: the real-data part of the JSON message
    seg_start: np.ndarray  # first row of each segment
    seg_end: np.ndarray    # one past its last row
    seg_key: list          # (route_id, segment_num) per segment

    @property
    def rows(self) -> int:
        return len(self.frags)

    def start_row(self, car: int, cars: int) -> int:
        """Each car starts at its own segment, spread evenly over the drive list."""
        return int(self.seg_start[car * len(self.seg_start) // cars])


def _fmt(x: float, digits: int | None) -> str:
    if x != x:  # NaN
        return "null"
    if digits is None:
        return repr(float(x))
    if digits == 0:
        return str(int(round(x)))
    return f"{x:.{digits}f}"


def load_fleet(catalog: Path, log=print) -> Fleet:
    from .catalog import connect
    t0 = time.perf_counter()
    con = connect(catalog, read_only=True)
    cols = ["route_id", "segment_num", "t", *FULL, *ROUNDED]
    tbl = con.execute(f"SELECT {', '.join(cols)} FROM vehicle_state_10hz ORDER BY route_id, segment_num, t").fetch_arrow_table()
    con.close()
    route = tbl.column("route_id").to_pylist()
    seg = tbl.column("segment_num").to_numpy()
    arr = {c: tbl.column(c).to_numpy(zero_copy_only=False).astype(np.float64) for c in cols[2:]}
    n = len(route)
    change = np.ones(n, bool)
    change[1:] = (seg[1:] != seg[:-1]) | (np.array(route[1:], dtype=object) != np.array(route[:-1], dtype=object))
    starts = np.flatnonzero(change)
    ends = np.append(starts[1:], n)
    keys = [(route[i], int(seg[i])) for i in starts]
    full = [(k, arr[c]) for c, k in FULL.items()]
    rnd = [(k, d, arr[c]) for c, (k, d) in ROUNDED.items()]
    t = arr["t"]
    frags = []
    for i in range(n):
        parts = [f'"src":"{route[i]}","seg":{int(seg[i])},"t":{t[i]:.1f}']
        parts += [f'"{k}":{_fmt(a[i], None)}' for k, a in full]
        parts += [f'"{k}":{_fmt(a[i], d)}' for k, d, a in rnd]
        frags.append((",".join(parts) + "}").encode())
    log(f"  loaded {n:,} real rows in {len(starts):,} segments ({time.perf_counter() - t0:.1f} s)")
    return Fleet(frags, starts, ends, keys)


# ---------- reset and Flink job ----------

def _statements(sql: str) -> list[str]:
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def reset(run_id: str, late_ms: int, log=print) -> None:
    """Fresh topics, empty tables, new consumer groups, and a freshly submitted Flink job."""
    from confluent_kafka.admin import AdminClient, NewTopic

    for job in flink("/jobs").get("jobs", []):
        if job["status"] in ("RUNNING", "RESTARTING", "CREATED", "INITIALIZING"):
            flink(f"/jobs/{job['id']}?mode=cancel", "PATCH")
    # Drop the Kafka readers first so their consumers leave before the topics go.
    for name in ("mv_vehicle_state", "mv_events", "kafka_vehicle_state", "kafka_events"):
        ch(f"DROP TABLE IF EXISTS drivelog.{name} SYNC", fmt=None)
    for name in ("vehicle_state", "events", "state_1m"):
        ch(f"TRUNCATE TABLE drivelog.{name}", fmt=None)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = (TOPIC, EVENTS_TOPIC, LATE_TOPIC)
    existing = set(admin.list_topics(timeout=10).topics)
    gone = [t for t in topics if t in existing]
    for f in (admin.delete_topics(gone).values() if gone else []):
        f.result()
    for _ in range(50):
        if not set(admin.list_topics(timeout=10).topics) & set(topics):
            break
        time.sleep(0.2)
    new = [NewTopic(TOPIC, PARTITIONS, 1), NewTopic(EVENTS_TOPIC, 4, 1), NewTopic(LATE_TOPIC, 4, 1)]
    for f in admin.create_topics(new).values():
        f.result()

    # Recreate the Kafka readers from init.sql with consumer groups unique to this run.
    for stmt in _statements((STREAM_DIR / "clickhouse/init.sql").read_text()):
        if re.search(r"(kafka_vehicle_state|kafka_events|mv_vehicle_state|mv_events)\b", stmt.split("(")[0].split(" AS")[0]):
            stmt = re.sub(r"kafka_group_name = '([^']+)'", rf"kafka_group_name = '\1-{run_id}'", stmt)
            ch(stmt, fmt=None)

    r = compose("exec", "-T", "jobmanager", "flink", "run", "-d", "/jobs/stream/flink-job/target/drivelog-stream.jar",
                "--config", "/jobs/stream/config.json", "--bootstrap", "redpanda:9092",
                "--group", f"flink-detector-{run_id}", "--late-ms", str(late_ms), check=False)
    if r.returncode != 0:
        raise SystemExit("flink run failed:\n" + r.stdout[-2000:] + r.stderr[-2000:])
    for _ in range(60):
        jobs = [j for j in flink("/jobs/overview").get("jobs", []) if j["state"] == "RUNNING"]
        if jobs and all(v["status"] == "RUNNING" for v in flink(f"/jobs/{jobs[0]['jid']}")["vertices"]):
            log(f"  flink job {jobs[0]['jid'][:8]} running")
            return
        time.sleep(1)
    raise SystemExit("flink job did not reach RUNNING")


# ---------- lag sampling ----------

class LagSampler(threading.Thread):
    """Consumer lag (messages behind the topic end) for each group, every `every` seconds."""

    def __init__(self, groups: dict, every: float = 2.0):
        super().__init__(daemon=True)
        from confluent_kafka import Consumer
        from confluent_kafka.admin import AdminClient
        self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        self.cons = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "drivelog-lag-probe", "enable.auto.commit": False})
        self.groups, self.every = groups, every
        self.samples: list[dict] = []
        self.stop = threading.Event()

    def lag(self, group: str, topic: str) -> int | None:
        from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
        md = self.cons.list_topics(topic, timeout=5).topics[topic]
        tps = [TopicPartition(topic, p) for p in md.partitions]
        try:
            res = self.admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, tps)])
            committed = {tp.partition: tp.offset for tp in res[group].result(timeout=5).topic_partitions}
        except Exception:
            return None
        total = 0
        for tp in tps:
            hi = self.cons.get_watermark_offsets(tp, timeout=5)[1]
            c = committed.get(tp.partition, -1)
            total += hi - (c if c >= 0 else 0)
        return total

    def flink_pending(self) -> int | None:
        """Flink's own lag: records its Kafka source readers have not read yet (pendingRecords)."""
        try:
            if not getattr(self, "_src", None):
                jid = next(j["jid"] for j in flink("/jobs/overview")["jobs"] if j["state"] == "RUNNING")
                vid = next(v["id"] for v in flink(f"/jobs/{jid}")["vertices"] if v["name"].startswith("Source"))
                self._src = f"/jobs/{jid}/vertices/{vid}/subtasks/metrics?get=Source__vehicle_state.pendingRecords&agg=sum"
            m = flink(self._src)
            return int(m[0]["sum"]) if m else None
        except Exception:
            return None

    def run(self):
        while not self.stop.is_set():
            s = {"t": time.time()}
            for name, (group, topic) in self.groups.items():
                s[name] = self.lag(group, topic)
            s["flink_pending"] = self.flink_pending()
            self.samples.append(s)
            self.stop.wait(self.every)


# ---------- replay ----------

@dataclass
class ReplayResult:
    cars: int
    speedup: float
    minutes: float
    ticks: int
    produced: int
    start_rows: list
    base_et: int
    wall_s: float
    target_rate: float
    achieved_rate: float
    behind_max_ms: float
    delivery_errors: int


def replay(fleet: Fleet, cars: int, speedup: float, minutes: float, log=print) -> ReplayResult:
    from confluent_kafka import Producer
    errors = [0]

    def on_delivery(err, msg):
        if err is not None:
            errors[0] += 1

    p = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 10, "batch.size": 1_000_000,
                  "compression.type": "zstd", "enable.idempotence": True, "acks": "all",
                  "queue.buffering.max.messages": 2_000_000, "queue.buffering.max.kbytes": 2_000_000})
    tick_wall = TICK_MS / 1000.0 / speedup
    ticks = int(round(minutes * 60 / tick_wall))
    names = [f"sim-{c:04d}" for c in range(cars)]
    keys = [n.encode() for n in names]
    starts = [fleet.start_row(c, cars) for c in range(cars)]
    R, frags = fleet.rows, fleet.frags
    base_et = (int(time.time() * 1000) // 1000) * 1000
    behind = 0.0
    t0 = time.perf_counter()
    next_report = t0 + 30
    for k in range(ticks):
        due = t0 + k * tick_wall
        now = time.perf_counter()
        if now < due:
            time.sleep(due - now)
        else:
            behind = max(behind, now - due)
        et = base_et + k * TICK_MS
        pt = int(time.time() * 1000)
        for c in range(cars):
            msg = b'{"car":"%s","seq":%d,"et":%d,"pt":%d,' % (keys[c], k, et, pt) + frags[(starts[c] + k) % R]
            while True:
                try:
                    p.produce(TOPIC, msg, keys[c], on_delivery=on_delivery)
                    break
                except BufferError:
                    p.poll(0.01)
        p.poll(0)
        if time.perf_counter() >= next_report:
            el = time.perf_counter() - t0
            log(f"  {el:5.0f} s  {(k + 1) * cars:>11,} sent  {(k + 1) * cars / el:>8,.0f} msg/s")
            next_report += 30
    # End-of-replay marker per car: closes open events and moves the watermark past the last row.
    end_et = base_et + ticks * TICK_MS + 10_000
    for c in range(cars):
        p.produce(TOPIC, b'{"car":"%s","seq":%d,"et":%d,"pt":%d,"end":true}' % (keys[c], ticks, end_et, int(time.time() * 1000)),
                  keys[c], on_delivery=on_delivery)
    wall = time.perf_counter() - t0
    p.flush(60)
    produced = ticks * cars
    return ReplayResult(cars, speedup, minutes, ticks, produced, starts, base_et, round(wall, 2),
                        cars * 10 * speedup, round(produced / wall, 1), round(behind * 1000, 1), errors[0])


def wait_drained(expected_rows: int, log=print, quiet_s: float = 20, timeout_s: float = 600) -> dict:
    """Wait until ClickHouse has every row (or stops growing) and the event count stops changing."""
    t0 = time.time()
    last, last_change = (-1, -1), time.time()
    while time.time() - t0 < timeout_s:
        rows = int(ch("SELECT count() AS n FROM vehicle_state")[0]["n"])
        evs = int(ch("SELECT count() AS n FROM events")[0]["n"])
        if (rows, evs) != last:
            last, last_change = (rows, evs), time.time()
        if rows >= expected_rows and time.time() - last_change > quiet_s:
            break
        if time.time() - last_change > 60:
            log(f"  nothing new for 60 s: {rows:,} of {expected_rows:,} rows")
            break
        time.sleep(2)
    return {"rows": last[0], "events": last[1], "drain_s": round(time.time() - t0, 1)}


# ---------- correctness and metrics ----------

def check(fleet: Fleet, rr: ReplayResult, catalog: Path, tol_s: float = 0.5) -> dict:
    """Streamed events vs batch `drivelog detect` on exactly the segments each car replayed."""
    from .catalog import connect
    con = connect(catalog, read_only=True)
    batch = con.execute(f"""SELECT route_id, segment_num, event_type, t_start, severity FROM events
                            WHERE event_type IN {STREAM_TYPES}""").fetchall()
    con.close()
    by_seg: dict = {}
    for src, seg, typ, ts, sev in batch:
        by_seg.setdefault((src, int(seg)), []).append((typ, float(ts), float(sev)))

    # Segments each car replayed in full. The last, cut-off segment of each car is left out on both sides.
    full_segs: dict = {}
    seg_index = {k: i for i, k in enumerate(fleet.seg_key)}
    nseg = len(fleet.seg_key)
    for c, s in enumerate(rr.start_rows):
        i = int(np.searchsorted(fleet.seg_start, s))
        covered, row = [], s
        while row + (fleet.seg_end[i % nseg] - fleet.seg_start[i % nseg]) <= s + rr.ticks:
            covered.append(fleet.seg_key[i % nseg])
            row += fleet.seg_end[i % nseg] - fleet.seg_start[i % nseg]
            i += 1
        full_segs[f"sim-{c:04d}"] = set(covered)

    expected: dict = {}
    for car, segs in full_segs.items():
        for key in segs:
            for typ, ts, sev in by_seg.get(key, []):
                expected.setdefault((car, typ, key[0], key[1]), []).append((ts, sev))
    got_rows = ch("SELECT car, event_type, src, seg, t_start, severity FROM events FINAL")
    got: dict = {}
    edge = 0
    for g in got_rows:
        if (g["src"], int(g["seg"])) not in full_segs.get(g["car"], ()):
            edge += 1
            continue
        got.setdefault((g["car"], g["event_type"], g["src"], int(g["seg"])), []).append((float(g["t_start"]), float(g["severity"])))

    per = {t: {"expected": 0, "streamed": 0, "matched": 0, "missing": 0, "extra": 0} for t in STREAM_TYPES}
    sev_diff, examples = 0.0, {"missing": [], "extra": []}
    for key in set(expected) | set(got):
        typ = key[1]
        exp, gl = sorted(expected.get(key, [])), sorted(got.get(key, []))
        per[typ]["expected"] += len(exp)
        per[typ]["streamed"] += len(gl)
        used = [False] * len(gl)
        for ts, sev in exp:
            j = next((j for j, (gt, _) in enumerate(gl) if not used[j] and abs(gt - ts) <= tol_s), None)
            if j is None:
                per[typ]["missing"] += 1
                if len(examples["missing"]) < 5:
                    examples["missing"].append([*key, ts])
            else:
                used[j] = True
                per[typ]["matched"] += 1
                sev_diff = max(sev_diff, abs(gl[j][1] - sev))
        for j, u in enumerate(used):
            if not u:
                per[typ]["extra"] += 1
                if len(examples["extra"]) < 5:
                    examples["extra"].append([*key, gl[j][0]])
    tot = {k: sum(v[k] for v in per.values()) for k in ("expected", "streamed", "matched", "missing", "extra")}
    tot["match_rate"] = round(tot["matched"] / tot["expected"], 4) if tot["expected"] else None
    return {"by_type": per, "total": tot, "edge_events_left_out": edge, "max_severity_diff": round(sev_diff, 6),
            "examples": examples, "segments_compared": sum(len(s) for s in full_segs.values())}


def rows_report(rr: ReplayResult) -> dict:
    r = ch("""SELECT count() AS raw, uniqExact(car, seq) AS uniq, uniqExact(car) AS cars FROM vehicle_state""")[0]
    f = ch("SELECT count() AS n FROM vehicle_state FINAL")[0]
    gaps = ch("""SELECT sum(mx + 1 - n) AS missing FROM
                 (SELECT car, max(seq) AS mx, uniqExact(seq) AS n FROM vehicle_state GROUP BY car)""")[0]
    raw, uniq = int(r["raw"]), int(r["uniq"])
    return {"produced": rr.produced, "clickhouse_raw": raw, "clickhouse_final": int(f["n"]), "unique": uniq,
            "lost": rr.produced - uniq, "duplicates_in_raw": raw - uniq, "seq_gaps": int(gaps["missing"] or 0),
            "cars": int(r["cars"])}


def metrics(rr: ReplayResult, lag: list, warmup_s: float = 30) -> dict:
    lat = ch(f"""SELECT quantiles(0.5, 0.9, 0.99, 0.999)(toUnixTimestamp64Milli(ingest) - toUnixTimestamp64Milli(pt)) AS q,
                        max(toUnixTimestamp64Milli(ingest) - toUnixTimestamp64Milli(pt)) AS mx
                 FROM vehicle_state WHERE pt >= (SELECT min(pt) FROM vehicle_state) + INTERVAL {int(warmup_s)} SECOND""")[0]
    ev = ch("""SELECT quantiles(0.5, 0.99)(toUnixTimestamp64Milli(ingest) - toUnixTimestamp64Milli(close_pt)) AS q,
                      quantiles(0.5, 0.99)(toUnixTimestamp64Milli(emit) - toUnixTimestamp64Milli(close_pt)) AS qf,
                      count() AS n FROM events""")[0]
    per_s = ch("""SELECT toStartOfSecond(ingest) AS s, count() AS n FROM vehicle_state GROUP BY s ORDER BY s""")
    counts = sorted(int(x["n"]) for x in per_s)
    span = ch("""SELECT (toUnixTimestamp64Milli(max(ingest)) - toUnixTimestamp64Milli(min(ingest))) / 1000 AS s,
                        count() AS n FROM vehicle_state""")[0]
    lag_peaks = {}
    for name in ("clickhouse", "flink", "flink_pending"):
        vals = [s[name] for s in lag if s.get(name) is not None]
        lag_peaks[name] = {"max": max(vals) if vals else None,
                           "p50": int(np.percentile(vals, 50)) if vals else None}
    return {
        "producer_msg_s": rr.achieved_rate,
        "clickhouse_insert_msg_s": round(int(span["n"]) / float(span["s"]), 1) if float(span["s"]) else None,
        "clickhouse_insert_per_second_p10_p50": [counts[len(counts) // 10], counts[len(counts) // 2]] if counts else None,
        "state_latency_ms": dict(zip(["p50", "p90", "p99", "p999"], [round(x) for x in lat["q"]]), max=int(lat["mx"])),
        "event_latency_ms": {"to_clickhouse_p50": round(ev["q"][0]), "to_clickhouse_p99": round(ev["q"][1]),
                             "flink_emit_p50": round(ev["qf"][0]), "flink_emit_p99": round(ev["qf"][1]), "events": int(ev["n"])},
        "lag_messages": lag_peaks,
    }


def flink_counters(retries: int = 3) -> dict:
    """Sum the DetectFn counters across subtasks (the REST API can take a moment to list new metrics)."""
    for _ in range(retries):
        out = _flink_counters()
        if "late_messages" in out:
            return out
        time.sleep(3)
    return out


def _flink_counters() -> dict:
    jobs = [j for j in flink("/jobs/overview").get("jobs", []) if j["state"] == "RUNNING"]
    if not jobs:
        return {}
    jid = jobs[0]["jid"]
    out = {}
    for v in flink(f"/jobs/{jid}")["vertices"]:
        if "detect" not in v["name"]:
            continue
        names = [m["id"] for m in flink(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics")]
        want = [n for n in names if n.endswith(("duplicates_dropped", "late_messages", "ticks_processed"))]
        if want:
            for m in flink(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?get={','.join(want)}&agg=sum"):
                out[m["id"].split(".")[-1]] = int(m["sum"])
    ck = flink(f"/jobs/{jid}/checkpoints")
    out["checkpoints_completed"] = ck.get("counts", {}).get("completed")
    return out


@dataclass
class RunReport:
    run_id: str
    started: str
    replay: dict
    drain: dict
    rows: dict
    correctness: dict
    metrics: dict
    flink: dict
    lag_samples: list = field(default_factory=list)


def run(catalog: Path, cars: int, speedup: float, minutes: float, late_ms: int = 2000,
        out_dir: Path = ROOT / "reports/stream", log=print) -> RunReport:
    run_id = time.strftime("%Y%m%d-%H%M%S")
    started = time.strftime("%Y-%m-%d %H:%M:%S")
    export_config()
    log(f"== run {run_id}: {cars} simulated cars x 10 Hz x {speedup:g}x = {cars * 10 * speedup:,.0f} msg/s for {minutes:g} min")
    fleet = load_fleet(catalog, log)
    reset(run_id, late_ms, log)
    sampler = LagSampler({"clickhouse": (f"clickhouse-vehicle-state-{run_id}", TOPIC),
                          "flink": (f"flink-detector-{run_id}", TOPIC)})
    sampler.start()
    rr = replay(fleet, cars, speedup, minutes, log)
    log(f"  replay done: {rr.produced:,} messages in {rr.wall_s} s = {rr.achieved_rate:,.0f} msg/s "
        f"(target {rr.target_rate:,.0f}); max behind schedule {rr.behind_max_ms} ms")
    drain = wait_drained(rr.produced, log)
    time.sleep(12)  # one more checkpoint, so Flink's committed offsets (lag) catch up
    sampler.stop.set()
    sampler.join(10)
    rows = rows_report(rr)
    corr = check(fleet, rr, catalog)
    met = metrics(rr, sampler.samples)
    fc = flink_counters()
    rep = RunReport(run_id, started, asdict(rr) | {"start_rows": None}, drain, rows, corr, met, fc,
                    [{k: (round(v - sampler.samples[0]["t"], 1) if k == "t" else v) for k, v in s.items()} for s in sampler.samples])
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"run-{run_id}.json").write_text(json.dumps(asdict(rep), indent=1, default=str))
    (out_dir / f"run-{run_id}.md").write_text(report_md(rep))
    log(report_md(rep))
    return rep


def report_md(r: RunReport) -> str:
    rp, rows, c, m = r.replay, r.rows, r.correctness, r.metrics
    lines = [
        f"# Streaming run {r.run_id}",
        "",
        f"Simulated fleet: {rp['cars']} cars replaying real comma2k19 drives at {rp['speedup']:g}x, "
        f"{rp['minutes']:g} min, target {rp['target_rate']:,.0f} msg/s. Started {r.started}.",
        "",
        "| metric | value |", "|---|---|",
        f"| messages produced | {rows['produced']:,} |",
        f"| producer rate | {m['producer_msg_s']:,.0f} msg/s |",
        f"| ClickHouse insert rate | {m['clickhouse_insert_msg_s']:,.0f} msg/s |",
        f"| rows in ClickHouse (unique / raw) | {rows['unique']:,} / {rows['clickhouse_raw']:,} |",
        f"| lost / duplicated / seq gaps | {rows['lost']:,} / {rows['duplicates_in_raw']:,} / {rows['seq_gaps']:,} |",
        f"| state latency p50 / p99 / max (produce → ClickHouse) | {m['state_latency_ms']['p50']} / {m['state_latency_ms']['p99']} / {m['state_latency_ms']['max']} ms |",
        f"| event latency p50 / p99 (closing message → ClickHouse) | {m['event_latency_ms']['to_clickhouse_p50']} / {m['event_latency_ms']['to_clickhouse_p99']} ms |",
        f"| peak lag, ClickHouse consumer / Flink source (unread records) | {m['lag_messages']['clickhouse']['max']} / {m['lag_messages']['flink_pending']['max']} messages |",
        f"| events vs batch: matched / expected | {c['total']['matched']:,} / {c['total']['expected']:,} ({(c['total']['match_rate'] or 0) * 100:.2f}%) |",
        f"| missing / extra | {c['total']['missing']} / {c['total']['extra']} |",
        f"| max severity difference on matched events | {c['max_severity_diff']} |",
        f"| Flink: late / duplicates dropped / checkpoints | {r.flink.get('late_messages')} / {r.flink.get('duplicates_dropped')} / {r.flink.get('checkpoints_completed')} |",
        "",
        "| event type | expected (batch) | streamed | matched | missing | extra |", "|---|---|---|---|---|---|",
    ]
    for t, v in c["by_type"].items():
        lines.append(f"| {t} | {v['expected']} | {v['streamed']} | {v['matched']} | {v['missing']} | {v['extra']} |")
    lines += ["", f"Lag is sampled every 2 s. Flink's is its source readers' own count of unread records; the offsets Flink "
              f"commits only move at each checkpoint (every 10 s), so they'd overstate it. Events in each car's last, cut-off segment are left out on both sides "
              f"({c['edge_events_left_out']} streamed events).", ""]
    return "\n".join(lines)
