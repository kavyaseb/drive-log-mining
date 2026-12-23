"""Pull only the telemetry out of a comma2k19 chunk zip, without downloading it.

A chunk is ~10 GB, and almost all of that is video.hevc. A zip keeps its table of
contents at the end, so with HTTP Range requests we can read that index, then
fetch just the processed_log/ members (a few MB per segment). The same code works
on a zip you already downloaded: pass a local path instead of a URL.
"""

from __future__ import annotations

import http.client
import io
import os
import random
import socket
import threading
import time
import urllib.error
import urllib.request
import zipfile
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path, PurePosixPath

from .layout import PROCESSED

BLOCK = 1 << 20  # 1 MiB reads; small members share blocks
USER_AGENT = "drivelog-fetch/0.2"
TIMEOUT_S = 60
RETRIES = 6          # per HTTP request, with exponential backoff
BACKOFF_S = 1.0      # 1, 2, 4, 8, 16, 32 s (+ jitter)
# Errors worth retrying: the network blipped, the server is busy, or a read came back short.
TRANSIENT = (urllib.error.URLError, ConnectionError, socket.timeout, TimeoutError,
             http.client.IncompleteRead, http.client.RemoteDisconnected, OSError)
RETRY_STATUS = {408, 425, 429, 500, 502, 503, 504}


class ShortRead(OSError):
    """The server sent fewer bytes than the Range asked for."""


class HttpRangeFile(io.RawIOBase):
    """Seekable read-only file over HTTP Range requests, with a small block cache."""

    def __init__(self, url: str, cache_blocks: int = 64, resolved: str | None = None, size: int | None = None,
                 retries: int = RETRIES, backoff: float = BACKOFF_S, sleep=time.sleep):
        self._url = url
        self._resolved = resolved
        self.retries, self.backoff, self._sleep = retries, backoff, sleep
        self.retried = 0  # how many requests had to be retried
        self.size = size if size is not None else self._retrying(self._probe_size)
        self._pos = 0
        self._cache: OrderedDict[int, bytes] = OrderedDict()
        self._cache_blocks = cache_blocks
        self.requests = 0
        self.bytes_fetched = 0

    def _request(self, headers: dict) -> urllib.request.Request:
        return urllib.request.Request(self._resolved or self._url, headers={"User-Agent": USER_AGENT, **headers})

    def _retrying(self, op):
        """Run op(), retrying transient failures with exponential backoff and jitter."""
        for attempt in range(self.retries + 1):
            try:
                return op()
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 0 and self._resolved:  # signed CDN URL expired: re-resolve
                    self._resolved = None
                    self._probe_size()
                    continue
                if e.code not in RETRY_STATUS or attempt == self.retries:
                    raise
                wait = float(e.headers.get("Retry-After") or 0) if e.headers else 0.0
            except TRANSIENT:
                if attempt == self.retries:
                    raise
                wait = 0.0
            self.retried += 1
            self._sleep(max(wait, self.backoff * (2 ** attempt) * (0.75 + 0.5 * random.random())))
        raise AssertionError("unreachable")

    def _probe_size(self) -> int:
        with urllib.request.urlopen(self._request({"Range": "bytes=0-0"}), timeout=TIMEOUT_S) as r:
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

        def get():
            with urllib.request.urlopen(self._request({"Range": f"bytes={start}-{end}"}), timeout=TIMEOUT_S) as r:
                body = r.read()
                if r.status == 200 and len(body) == self.size:  # server ignored Range: slice it
                    body = body[start:end + 1]
            if len(body) != end - start + 1:
                raise ShortRead(f"asked for {end - start + 1} bytes at {start}, got {len(body)}")
            return body

        data = self._retrying(get)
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


def _write_members(zf: zipfile.ZipFile, members: list[zipfile.ZipInfo], dest: Path) -> tuple[int, int, int]:
    """Extract one segment's members. Returns (files_written, files_skipped, bytes_written).

    A file whose size already matches is skipped, so an interrupted run resumes where
    it stopped. Each file goes to a .part name first and is renamed when complete,
    and zipfile checks every member's CRC as it reads, so a corrupt download raises
    instead of leaving a bad file behind.
    """
    written = skipped = nbytes = 0
    for info in members:
        target = safe_target(dest, info.filename)
        if target.exists() and target.stat().st_size == info.file_size:
            skipped += 1
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + f".part{threading.get_ident()}")
        try:
            with zf.open(info) as src, open(tmp, "wb") as out:
                while block := src.read(BLOCK):
                    out.write(block)
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)
        written += 1
        nbytes += info.file_size
    return written, skipped, nbytes


def fetch(source, dest: Path, max_segments: int | None = 5, include_global_pos: bool = False,
          per_route: int | None = None, log=print, workers: int = 1, progress=None) -> dict:
    """Fetch the telemetry of the chosen segments.

    workers > 1 fetches segments in parallel threads. HTTP range reads are latency
    bound (one round trip per 1 MiB block), so threads overlap the waiting. Each
    thread has its own HttpRangeFile and ZipFile: neither is safe to share, since
    both keep a file position. A segment that still fails after the retries is
    reported in stats["failed"] and the rest carry on; running again picks it up.
    """
    include = (PROCESSED, "global_pos") if include_global_pos else (PROCESSED,)
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    stats = {"segments": 0, "files_written": 0, "files_skipped": 0, "bytes_written": 0, "failed": 0}
    is_url = str(source).startswith(("http://", "https://"))
    with open_source(source) as fh, zipfile.ZipFile(fh) as zf:
        segments = plan(zf, max_segments, include, per_route=per_route)
        if progress is not None:
            progress.total += len(segments)
        handles: list = []
        local = threading.local()
        lock = threading.Lock()

        def worker_zip() -> zipfile.ZipFile:
            if workers <= 1:
                return zf
            if not hasattr(local, "zf"):
                if is_url:
                    f = HttpRangeFile(str(source), resolved=fh._resolved, size=fh.size)
                else:
                    f = open(source, "rb")
                local.zf = zipfile.ZipFile(f)
                with lock:
                    handles.append((f, local.zf))
            return local.zf

        def one(prefix, members):
            before = _downloaded(worker_zip())
            w, sk, nb = _write_members(worker_zip(), members, dest)
            return prefix, w, sk, nb, _downloaded(worker_zip()) - before

        def done(prefix, w, sk, nb, dl):
            stats["segments"] += 1
            stats["files_written"] += w
            stats["files_skipped"] += sk
            stats["bytes_written"] += nb
            if progress is not None:
                progress.step(nbytes=dl)
            else:
                log(f"  fetched {prefix}")

        def failed(prefix, e):
            stats["failed"] += 1
            stats.setdefault("errors", []).append(f"{prefix}: {type(e).__name__}: {e}"[:300])
            log(f"  FAILED  {prefix}  {type(e).__name__}: {e}")
            if progress is not None:
                progress.step()

        try:
            if workers <= 1:
                for prefix, members in segments.items():
                    try:
                        done(*one(prefix, members))
                    except (zipfile.BadZipFile, *TRANSIENT) as e:
                        failed(prefix, e)
            else:
                with ThreadPoolExecutor(max_workers=workers) as ex:
                    futs = {ex.submit(one, p, m): p for p, m in segments.items()}
                    for fut in as_completed(futs):
                        try:
                            done(*fut.result())
                        except (zipfile.BadZipFile, *TRANSIENT) as e:
                            failed(futs[fut], e)
        finally:
            for f, z in handles:
                z.close()
                f.close()
        files = [fh] + [f for f, _ in handles]
        if is_url:
            stats["http_requests"] = sum(f.requests for f in files)
            stats["http_retries"] = sum(f.retried for f in files)
            stats["bytes_downloaded"] = sum(f.bytes_fetched for f in files)
            stats["archive_size"] = fh.size
    return stats


def _downloaded(zf: zipfile.ZipFile) -> int:
    return getattr(zf.fp, "bytes_fetched", 0) if zf.fp is not None else 0
