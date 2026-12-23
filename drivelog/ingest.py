"""Raw comma2k19 segments -> Bronze Parquet, idempotently.

Properties this module guarantees (and tests check):
  * Re-running on the same input changes nothing (content-hash ledger).
  * A crash mid-run is safe: files are written atomically, and a segment only
    enters the ledger after all its signals are written, so a rerun redoes it.
  * A bad signal is quarantined with a reason code; the rest of the segment
    still loads. Nothing is silently dropped.
"""

from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import __version__
from .catalog import connect, ensure_tables, refresh_views
from .layout import Segment, SignalFiles, discover_segments, iter_signals, PROCESSED


@dataclass
class SignalResult:
    signal: str
    rows: int = 0
    width: int = 0
    reason: str | None = None  # quarantine reason code
    detail: str = ""
    stats: dict = field(default_factory=dict)


@dataclass
class IngestSummary:
    seen: int = 0
    ingested: int = 0
    skipped: int = 0
    quarantined_signals: int = 0
    rows: int = 0
    seconds: float = 0.0


def content_hash(segment: Segment) -> str:
    h = hashlib.sha256()
    proc = segment.path / PROCESSED
    for f in sorted(p for p in proc.rglob("*") if p.is_file()):
        h.update(f.relative_to(proc).as_posix().encode())
        h.update(b"\0")
        with open(f, "rb") as fh:
            for block in iter(lambda: fh.read(1 << 20), b""):
                h.update(block)
    return h.hexdigest()


def load_signal(sig: SignalFiles) -> tuple[np.ndarray, np.ndarray]:
    t = np.load(sig.t, allow_pickle=False)
    v = np.load(sig.value, allow_pickle=False)
    t = np.asarray(t, dtype=np.float64).reshape(-1)
    v = np.asarray(v)
    if v.ndim == 1:
        v = v[:, None]
    elif v.ndim > 2:
        v = v.reshape(v.shape[0], -1)
    return t, v


def validate(t: np.ndarray, v: np.ndarray) -> tuple[str | None, str]:
    if t.size == 0:
        return "EMPTY", "no samples"
    if v.shape[0] != t.size:
        return "LENGTH_MISMATCH", f"t has {t.size} samples, value has {v.shape[0]}"
    if not np.all(np.isfinite(t)):
        return "BAD_TIMESTAMP", "non-finite timestamps"
    back = int(np.sum(np.diff(t) < 0))
    if back:
        return "NON_MONOTONIC_TIME", f"{back} backward time steps"
    return None, ""


# Rows closer together than this belong to the same message burst ("scan").
SCAN_TOL_S = 0.015
# A signal is multi-row when this share of rows repeat the previous timestamp.
MULTI_ROW_FRAC = 0.10


def message_times(t: np.ndarray) -> np.ndarray:
    """One timestamp per message, for rate and gap statistics.

    Some signals carry several rows per message: CAN/radar has one row per track,
    raw GNSS one row per satellite. Radar is worse than plain duplicates: the
    tracks of one scan arrive spread over ~10 ms, so rounding or np.unique still
    counts each scan several times (an apparent ~800 Hz, and false "gaps" of one
    scan period). For multi-row signals, consecutive rows less than SCAN_TOL_S
    apart are merged into one scan, keyed by its first row. Single-row signals are
    left alone, since a 100 Hz signal's own period is below the tolerance.
    """
    if t.size < 2:
        return t
    d = np.diff(t)
    if (d == 0).mean() < MULTI_ROW_FRAC:
        return np.unique(t)
    starts = np.concatenate([[True], d > SCAN_TOL_S])
    return t[starts]


def signal_stats(t: np.ndarray, v: np.ndarray) -> dict:
    dt = np.diff(message_times(t))
    vf = v.astype(np.float64, copy=False) if np.issubdtype(v.dtype, np.number) else None
    return {
        "t_start": float(t[0]),
        "t_end": float(t[-1]),
        "rate_hz": float(1.0 / np.median(dt)) if dt.size and np.median(dt) > 0 else None,
        "max_gap_s": float(dt.max()) if dt.size else 0.0,
        "nan_frac": float(np.isnan(vf).mean()) if vf is not None else None,
    }


def write_parquet_atomic(table: pa.Table, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + f".tmp{os.getpid()}")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, dest)


def to_table(segment: Segment, t: np.ndarray, v: np.ndarray) -> pa.Table:
    n = t.size
    cols = {
        "route_id": pa.array([segment.route_id] * n, pa.string()).dictionary_encode(),
        "segment_num": pa.array(np.full(n, segment.segment_num, dtype=np.int16)),
        "t": pa.array(t),
    }
    for i in range(v.shape[1]):
        col = v[:, i]
        if np.issubdtype(col.dtype, np.floating):
            col = col.astype(np.float64)
        cols[f"v{i}"] = pa.array(col)
    return pa.table(cols)


def ingest_segment(segment: Segment, bronze: Path) -> list[SignalResult]:
    results = []
    for sig in iter_signals(segment):
        res = SignalResult(sig.name)
        try:
            t, v = load_signal(sig)
        except Exception as e:  # corrupt / truncated file
            res.reason, res.detail = "LOAD_ERROR", f"{type(e).__name__}: {e}"[:500]
            (bronze / "signals" / f"signal={sig.key}" / f"{segment.file_key}.parquet").unlink(missing_ok=True)
            results.append(res)
            continue
        res.reason, res.detail = validate(t, v)
        dest = bronze / "signals" / f"signal={sig.key}" / f"{segment.file_key}.parquet"
        if res.reason is None:
            write_parquet_atomic(to_table(segment, t, v), dest)
            res.rows, res.width, res.stats = t.size, v.shape[1], signal_stats(t, v)
        else:
            dest.unlink(missing_ok=True)  # don't leave a stale good copy behind a now-bad signal
        results.append(res)
    return results


def _work(job: tuple) -> tuple:
    """Worker side of ingest: hash the segment and, if it changed, write its Bronze files.

    Runs in a worker process. It touches only this segment's own Parquet files and
    returns what the parent needs for the ledger; it never opens the catalog.
    """
    seg, bronze, prev, force = job
    digest = content_hash(seg)
    if prev == digest and not force:
        return seg, digest, None
    return seg, digest, ingest_segment(seg, bronze)


BATCH = 100  # segments per catalog transaction


def _flush(con, pending: list[tuple], summary: IngestSummary, log) -> None:
    if not pending:
        return
    ledger, quar, stats, ids = [], [], [], []
    for seg, digest, results in pending:
        bad = [r for r in results if r.reason]
        good = [r for r in results if not r.reason]
        status = "ok" if not bad else ("partial" if good else "failed")
        ids.append(seg.segment_id)
        ledger.append((seg.segment_id, seg.route_id, seg.segment_num, seg.chunk, digest, status,
                       len(good), sum(r.rows for r in good), __version__))
        quar += [(seg.segment_id, r.signal, r.reason, r.detail) for r in bad]
        stats += [(seg.segment_id, seg.route_id, seg.segment_num, r.signal, r.rows, r.width, r.stats["t_start"],
                   r.stats["t_end"], r.stats["rate_hz"], r.stats["max_gap_s"], r.stats["nan_frac"]) for r in good]
        summary.ingested += 1
        summary.quarantined_signals += len(bad)
        summary.rows += sum(r.rows for r in good)
        log(f"  {status:7s} {seg.segment_id}  signals={len(good)} quarantined={len(bad)}")

    def arrow(rows, names, types):
        return pa.table({n: pa.array([r[i] for r in rows], t) for i, (n, t) in enumerate(zip(names, types))})

    s, i, f = pa.string(), pa.int64(), pa.float64()
    con.register("_ids", arrow([(x,) for x in ids], ["segment_id"], [s]))
    con.register("_ledger", arrow(ledger, ["segment_id", "route_id", "segment_num", "chunk", "content_hash", "status",
                                           "n_signals", "n_rows", "code_version"], [s, s, i, s, s, s, i, i, s]))
    con.register("_quar", arrow(quar, ["segment_id", "signal", "reason", "detail"], [s, s, s, s]))
    con.register("_stats", arrow(stats, ["segment_id", "route_id", "segment_num", "signal", "n_rows", "width", "t_start",
                                         "t_end", "rate_hz", "max_gap_s", "nan_frac"], [s, s, i, s, i, i, f, f, f, f, f]))
    con.execute("BEGIN")
    for table in ("quarantine", "signal_stats", "ingest_ledger"):
        con.execute(f"DELETE FROM {table} WHERE segment_id IN (SELECT segment_id FROM _ids)")
    con.execute("INSERT INTO quarantine SELECT segment_id, signal, reason, detail, now() FROM _quar")
    con.execute("INSERT INTO signal_stats SELECT * FROM _stats")
    con.execute("INSERT INTO ingest_ledger SELECT *, now() FROM _ledger")
    con.execute("COMMIT")
    for name in ("_ids", "_ledger", "_quar", "_stats"):
        con.unregister(name)
    pending.clear()


def run(raw: Path, bronze: Path, catalog: Path, force: bool = False, log=print, workers: int = 1,
        progress: bool = True) -> IngestSummary:
    from .parallel import Progress, pmap

    started = time.perf_counter()
    summary = IngestSummary()
    con = connect(catalog)
    ensure_tables(con)
    known = dict(con.execute("SELECT segment_id, content_hash FROM ingest_ledger").fetchall())
    segments = discover_segments(raw)
    prog = Progress("ingest", len(segments)) if progress and len(segments) > 50 else None
    jobs = [(seg, bronze, known.get(seg.segment_id), force) for seg in segments]
    # Only this (parent) process writes to DuckDB. Writes are batched: one transaction
    # per BATCH segments, with all their ledger, quarantine and stats rows inserted
    # together from Arrow tables. A crash loses at most the open batch, and a rerun
    # redoes exactly those segments (their Parquet files are rewritten identically).
    pending: list[tuple] = []
    for seg, digest, results in pmap(_work, jobs, workers=workers):
        summary.seen += 1
        if prog:
            prog.step()
        if results is None:
            summary.skipped += 1
            continue
        pending.append((seg, digest, results))
        if len(pending) >= BATCH:
            _flush(con, pending, summary, log)
    _flush(con, pending, summary, log)
    refresh_views(con, bronze)
    con.close()
    summary.seconds = time.perf_counter() - started
    return summary
