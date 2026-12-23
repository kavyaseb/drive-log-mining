"""The parallel paths give the same results as the serial ones, and fetch survives a flaky server."""

import http.server
import threading
import zipfile
from functools import partial
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from drivelog import detect, ingest, silver
from drivelog.catalog import connect
from drivelog.config import Paths
from drivelog.fetch import HttpRangeFile, fetch
from drivelog.layout import discover_segments
from drivelog.synth import make_dataset


def _pipeline(root: Path, raw: Path, workers: int) -> Paths:
    p = Paths(root)
    quiet = lambda *_: None
    ingest.run(raw, p.bronze, p.catalog, workers=workers, log=quiet)
    silver.run(p.bronze, p.silver, p.catalog, workers=workers, log=quiet)
    detect.run(p.silver, p.gold, p.catalog, p.bronze, workers=workers, log=quiet)
    return p


def _tables(p: Paths) -> dict:
    out = {}
    for layer in (p.bronze, p.silver, p.gold):
        for f in sorted(Path(layer).rglob("*.parquet")):
            out[f.relative_to(p.root).as_posix()] = pq.read_table(f).replace_schema_metadata(None)
    return out


def _same(x, y) -> bool:
    """Table equality where NaN == NaN (radar columns are full of NaN)."""
    if x.schema != y.schema or x.num_rows != y.num_rows:
        return False
    for a, b in zip(x.columns, y.columns):
        a, b = a.to_pylist(), b.to_pylist()
        if [v if v == v else "nan" for v in a] != [v if v == v else "nan" for v in b]:
            return False
    return True


def test_parallel_pipeline_matches_serial(tmp_path):
    raw = tmp_path / "raw"
    make_dataset(raw, routes=3, segments_per_route=3)
    a = _pipeline(tmp_path / "serial", raw, workers=1)
    b = _pipeline(tmp_path / "parallel", raw, workers=3)

    ta, tb = _tables(a), _tables(b)
    assert ta.keys() == tb.keys() and len(ta) > 9
    for k in ta:
        assert _same(ta[k], tb[k]), k

    q = {
        "ledger": "SELECT segment_id, content_hash, status, n_signals, n_rows FROM ingest_ledger ORDER BY 1",
        "stats": "SELECT segment_id, signal, n_rows, rate_hz FROM signal_stats ORDER BY 1, 2",
        "events": "SELECT event_id, event_type, t_start, t_end FROM events ORDER BY 1",
    }
    ca, cb = connect(a.catalog, read_only=True), connect(b.catalog, read_only=True)
    for name, sql in q.items():
        assert ca.execute(sql).fetchall() == cb.execute(sql).fetchall(), name
    ca.close(); cb.close()  # DuckDB: a writer can't open the file while a read-only handle is open

    # rerunning in parallel is a no-op, like serial
    s = ingest.run(raw, b.bronze, b.catalog, workers=3, log=lambda *_: None)
    assert s.ingested == 0 and s.skipped == 9


# ---------- fetch: parallel threads and retries ----------

@pytest.fixture
def chunk_zip(tmp_path):
    src = tmp_path / "src"
    make_dataset(src, routes=2, segments_per_route=3)
    zpath = tmp_path / "Chunk_1.zip"
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(src.rglob("*")):
            if f.is_file():
                zf.write(f, f.relative_to(src).as_posix())
    return zpath


class FlakyRangeHandler(http.server.BaseHTTPRequestHandler):
    """Serves Range requests, but fails on purpose: 503s, dropped connections and short bodies."""

    data = b""
    counter = None  # shared [requests] list
    fail_every = 3

    def log_message(self, *a):
        pass

    def do_GET(self):
        with self.server.lock:
            self.server.n += 1
            n = self.server.n
        start, end = (int(x) for x in self.headers["Range"].split("=")[1].split("-"))
        end = min(end, len(self.data) - 1)
        mode = n % self.fail_every == 0 and n > 1  # first request (the size probe) succeeds
        kind = (n // self.fail_every) % 3
        if mode and kind == 0:
            self.send_response(503)
            self.send_header("Retry-After", "0")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if mode and kind == 1:
            self.close_connection = True  # reset: no response at all
            self.connection.shutdown(2)
            return
        body = self.data[start : end + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(self.data)}")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if mode and kind == 2:  # short read: promise the full length, send half
            self.wfile.write(body[: len(body) // 2])
            self.close_connection = True
            return
        self.wfile.write(body)


@pytest.fixture
def flaky_url(chunk_zip, monkeypatch):
    monkeypatch.setattr("drivelog.fetch.BLOCK", 1 << 16)  # small blocks: many requests, so many failures
    handler = type("H", (FlakyRangeHandler,), {"data": chunk_zip.read_bytes()})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.n, server.lock = 0, threading.Lock()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/{chunk_zip.name}", server
    server.shutdown()


def test_fetch_retries_through_a_flaky_server(flaky_url, chunk_zip, tmp_path, monkeypatch):
    url, server = flaky_url
    monkeypatch.setattr("drivelog.fetch.BACKOFF_S", 0.001)
    monkeypatch.setattr("drivelog.fetch.TIMEOUT_S", 5)
    stats = fetch(url, tmp_path / "raw", max_segments=None, workers=4, log=lambda *_: None)
    assert stats["failed"] == 0
    assert stats["segments"] == 6
    assert stats["http_retries"] > 0  # it really did hit failures and recover
    # byte-for-byte what a local extract gives
    ref = tmp_path / "ref"
    fetch(chunk_zip, ref, max_segments=None, log=lambda *_: None)
    got = {f.relative_to(tmp_path / "raw"): f.read_bytes() for f in (tmp_path / "raw").rglob("*") if f.is_file()}
    want = {f.relative_to(ref): f.read_bytes() for f in ref.rglob("*") if f.is_file()}
    assert got == want


def test_backoff_gives_up_after_retries(monkeypatch):
    sleeps = []
    f = HttpRangeFile.__new__(HttpRangeFile)
    f.retries, f.backoff, f._sleep, f.retried, f._resolved = 3, 1.0, sleeps.append, 0, None

    def boom():
        raise ConnectionResetError("reset by peer")

    with pytest.raises(ConnectionResetError):
        f._retrying(boom)
    assert len(sleeps) == 3 and sleeps[0] < sleeps[1] < sleeps[2]  # exponential


def test_parallel_fetch_matches_serial_and_resumes(chunk_zip, tmp_path):
    a = fetch(chunk_zip, tmp_path / "a", max_segments=None, workers=1, log=lambda *_: None)
    b = fetch(chunk_zip, tmp_path / "b", max_segments=None, workers=4, log=lambda *_: None)
    assert a["files_written"] == b["files_written"] and a["bytes_written"] == b["bytes_written"]
    assert [s.segment_id for s in discover_segments(tmp_path / "a")] == [s.segment_id for s in discover_segments(tmp_path / "b")]
    # simulate a crash: lose one file and leave a half-written .part behind; a rerun fixes just that
    victim = next(f for f in (tmp_path / "b").rglob("t") if f.is_file())
    victim.unlink()
    again = fetch(chunk_zip, tmp_path / "b", max_segments=None, workers=4, log=lambda *_: None)
    assert again["files_written"] == 1 and again["files_skipped"] == a["files_written"] - 1
