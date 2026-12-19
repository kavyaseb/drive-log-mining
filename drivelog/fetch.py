"""Pull only the telemetry out of a comma2k19 chunk zip, without downloading it.

A chunk is ~10 GB, and almost all of that is video.hevc. A zip keeps its table of
contents at the end, so with HTTP Range requests we can read that index, then
fetch just the processed_log/ members (a few MB per segment). The same code works
on a zip you already downloaded: pass a local path instead of a URL.
"""

from __future__ import annotations

import io
import os
import urllib.error
import urllib.request
import zipfile
from collections import OrderedDict
from pathlib import Path, PurePosixPath

from .layout import PROCESSED

BLOCK = 1 << 20  # 1 MiB reads; small members share blocks
USER_AGENT = "drivelog-fetch/0.1"


class HttpRangeFile(io.RawIOBase):
    """Seekable read-only file over HTTP Range requests, with a small block cache."""

    def __init__(self, url: str, cache_blocks: int = 64):
        self._url = url
        self._resolved = None
        self.size = self._probe_size()
        self._pos = 0
        self._cache: OrderedDict[int, bytes] = OrderedDict()
        self._cache_blocks = cache_blocks
        self.requests = 0
        self.bytes_fetched = 0

    def _request(self, headers: dict) -> urllib.request.Request:
        return urllib.request.Request(self._resolved or self._url, headers={"User-Agent": USER_AGENT, **headers})

    def _probe_size(self) -> int:
        with urllib.request.urlopen(self._request({"Range": "bytes=0-0"})) as r:
            self._resolved = r.geturl()  # follow the redirect to the CDN once
            cr = r.headers.get("Content-Range")
            if r.status != 206 or not cr:
                raise OSError("server does not support Range requests; download the zip and pass its path instead")
            return int(cr.rsplit("/", 1)[1])

    def _block(self, idx: int) -> bytes:
        if idx in self._cache:
            self._cache.move_to_end(idx)
            return self._cache[idx]
        start = idx * BLOCK
        end = min(start + BLOCK, self.size) - 1
        for attempt in range(2):
            try:
                with urllib.request.urlopen(self._request({"Range": f"bytes={start}-{end}"})) as r:
                    data = r.read()
                break
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 0:  # signed CDN URL expired: re-resolve
                    self._resolved = None
                    self._probe_size()
                    continue
                raise
        self.requests += 1
        self.bytes_fetched += len(data)
        self._cache[idx] = data
        if len(self._cache) > self._cache_blocks:
            self._cache.popitem(last=False)
        return data

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = 0) -> int:
        base = {0: 0, 1: self._pos, 2: self.size}[whence]
        self._pos = max(0, base + offset)
        return self._pos

    def readinto(self, b) -> int:
        n = min(len(b), self.size - self._pos)
        if n <= 0:
            return 0
        out = memoryview(b)
        done = 0
        while done < n:
            idx, off = divmod(self._pos + done, BLOCK)
            chunk = self._block(idx)[off : off + n - done]
            out[done : done + len(chunk)] = chunk
            done += len(chunk)
        self._pos += n
        return n


def open_source(source: str | os.PathLike):
    s = str(source)
    if s.startswith(("http://", "https://")):
        return HttpRangeFile(s)
    return open(s, "rb")


def segment_prefix(member: str, include: tuple[str, ...]) -> str | None:
    """'Chunk_1/route/3/processed_log/CAN/speed/t' -> 'Chunk_1/route/3/'"""
    parts = PurePosixPath(member).parts
    for i, p in enumerate(parts):
        if p in include:
            return "/".join(parts[:i]) + "/"
    return None


def route_of(prefix: str) -> str:
    """'Chunk_1/dongle|start/3/' -> 'Chunk_1/dongle|start'"""
    return prefix.rstrip("/").rsplit("/", 1)[0]


def plan(zf: zipfile.ZipFile, max_segments: int | None, include: tuple[str, ...],
         per_route: int | None = None) -> "OrderedDict[str, list[zipfile.ZipInfo]]":
    """Group telemetry members by segment and pick which segments to fetch.

    Without per_route: the first max_segments segments in zip order (which tends to
    mean one or two routes). With per_route=K: at most K segments from each route,
    lowest segment numbers first, taking routes round-robin across the chunk so
    max_segments is spread over as many routes as possible.
    """
    by_segment: OrderedDict[str, list[zipfile.ZipInfo]] = OrderedDict()
    for info in zf.infolist():
        if info.is_dir():
            continue
        prefix = segment_prefix(info.filename, include)
        if prefix is None:
            continue
        by_segment.setdefault(prefix, []).append(info)
    if per_route is None:
        keep = list(by_segment)[: max_segments] if max_segments is not None else list(by_segment)
    else:
        routes: OrderedDict[str, list[str]] = OrderedDict()
        for prefix in by_segment:
            routes.setdefault(route_of(prefix), []).append(prefix)
        num = lambda p: int(p.rstrip("/").rsplit("/", 1)[1]) if p.rstrip("/").rsplit("/", 1)[1].isdigit() else 0
        queues = [sorted(v, key=num)[:per_route] for v in routes.values()]
        keep = []
        for i in range(per_route):  # round-robin: segment i of every route, then i+1, ...
            for q in queues:
                if i < len(q):
                    keep.append(q[i])
        if max_segments is not None:
            keep = keep[:max_segments]
    return OrderedDict((p, by_segment[p]) for p in keep)


def safe_target(dest: Path, name: str) -> Path:
    target = (dest / name).resolve()
    if not str(target).startswith(str(dest.resolve()) + os.sep):
        raise ValueError(f"refusing to extract outside {dest}: {name}")
    return target


def fetch(source, dest: Path, max_segments: int | None = 5, include_global_pos: bool = False,
          per_route: int | None = None, log=print) -> dict:
    include = (PROCESSED, "global_pos") if include_global_pos else (PROCESSED,)
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    stats = {"segments": 0, "files_written": 0, "files_skipped": 0, "bytes_written": 0}
    with open_source(source) as fh, zipfile.ZipFile(fh) as zf:
        segments = plan(zf, max_segments, include, per_route=per_route)
        for prefix, members in segments.items():
            for info in members:
                target = safe_target(dest, info.filename)
                if target.exists() and target.stat().st_size == info.file_size:
                    stats["files_skipped"] += 1  # already have it: rerun is cheap
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                tmp = target.with_name(target.name + ".part")
                with zf.open(info) as src, open(tmp, "wb") as out:
                    while block := src.read(BLOCK):
                        out.write(block)
                os.replace(tmp, target)
                stats["files_written"] += 1
                stats["bytes_written"] += info.file_size
            stats["segments"] += 1
            log(f"  fetched {prefix}")
        if isinstance(fh, HttpRangeFile):
            stats["http_requests"] = fh.requests
            stats["bytes_downloaded"] = fh.bytes_fetched
            stats["archive_size"] = fh.size
    return stats
