import http.server
import threading
import zipfile
from functools import partial

import pytest

from drivelog.fetch import fetch
from drivelog.layout import discover_segments


@pytest.fixture
def chunk_zip(tmp_path):
    from drivelog.synth import make_dataset
    src = tmp_path / "src"
    make_dataset(src, routes=2, segments_per_route=3)
    zpath = tmp_path / "Chunk_1.zip"
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_STORED) as zf:
        for p in sorted(src.rglob("*")):
            if p.is_file():
                zf.write(p, p.relative_to(src).as_posix())
    return zpath


def test_fetch_from_local_zip_skips_video_and_limits_segments(chunk_zip, tmp_path):
    dest = tmp_path / "raw"
    stats = fetch(chunk_zip, dest, max_segments=2, log=lambda *_: None)
    assert stats["segments"] == 2
    assert not list(dest.rglob("video.hevc"))
    assert len(discover_segments(dest)) == 2
    again = fetch(chunk_zip, dest, max_segments=2, log=lambda *_: None)
    assert again["files_written"] == 0 and again["files_skipped"] == stats["files_written"]


class RangeHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        path = self.translate_path(self.path)
        data = open(path, "rb").read()
        rng = self.headers.get("Range")
        if not rng:
            self.send_response(200); self.send_header("Content-Length", str(len(data))); self.end_headers()
            self.wfile.write(data); return
        start, end = rng.split("=")[1].split("-")
        start, end = int(start), min(int(end), len(data) - 1)
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.send_header("Content-Length", str(end - start + 1))
        self.end_headers()
        self.wfile.write(data[start : end + 1])


def test_fetch_over_http_range_reads_only_what_it_needs(chunk_zip, tmp_path):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), partial(RangeHandler, directory=str(chunk_zip.parent)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/{chunk_zip.name}"
        stats = fetch(url, tmp_path / "raw", max_segments=1, log=lambda *_: None)
    finally:
        server.shutdown()
    assert stats["segments"] == 1
    assert stats["bytes_downloaded"] < stats["archive_size"]
    assert len(discover_segments(tmp_path / "raw")) == 1


def test_per_route_spreads_segments_over_routes(chunk_zip, tmp_path):
    dest = tmp_path / "raw"
    # 2 routes x 3 segments in the zip; per_route=2, max 3 -> segment 0 of both routes, then one segment 1
    stats = fetch(chunk_zip, dest, max_segments=3, per_route=2, log=lambda *_: None)
    assert stats["segments"] == 3
    segs = discover_segments(dest)
    assert len({s.route_id for s in segs}) == 2
    assert sorted(s.segment_num for s in segs) == [0, 0, 1]
