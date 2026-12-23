"""Small helpers for running a stage over many segments: a worker pool and a progress line.

Every stage (ingest, silver, detect) follows the same split: workers do the heavy,
independent per-segment work (read files, compute, write that segment's own Parquet
file) and hand back a small result. Only the parent process talks to DuckDB, because
a DuckDB database file allows one writer at a time.
"""

from __future__ import annotations

import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Callable, Iterable, Iterator, TypeVar

T = TypeVar("T")
R = TypeVar("R")


def default_workers() -> int:
    return max(1, min(8, (os.cpu_count() or 2) - 1))


def pmap(fn: Callable[[T], R], items: Iterable[T], workers: int = 1, chunksize: int = 4) -> Iterator[R]:
    """map(fn, items), in order. workers <= 1 runs in this process (same code path)."""
    items = list(items)
    if workers <= 1 or len(items) <= 1:
        for it in items:
            yield fn(it)
        return
    with ProcessPoolExecutor(max_workers=workers) as ex:
        yield from ex.map(fn, items, chunksize=chunksize)


def fmt_secs(s: float) -> str:
    s = int(round(s))
    return f"{s // 3600}h{s % 3600 // 60:02d}m" if s >= 3600 else f"{s // 60}m{s % 60:02d}s"


class Progress:
    """'stage  120/2019 segments  4.1/s  12.3 MB/s  ETA 7m42s', printed at most every `every` seconds."""

    def __init__(self, stage: str, total: int, every: float = 5.0, out=None):
        self.stage, self.total, self.every = stage, total, every
        self.out = out if out is not None else sys.stderr
        self.done = 0
        self.bytes = 0
        self.t0 = time.perf_counter()
        self._last = 0.0

    def step(self, n: int = 1, nbytes: int = 0, force: bool = False) -> None:
        self.done += n
        self.bytes += nbytes
        now = time.perf_counter()
        if force or now - self._last >= self.every or self.done >= self.total:
            self._last = now
            print(self.line(), file=self.out, flush=True)

    def line(self) -> str:
        el = max(time.perf_counter() - self.t0, 1e-9)
        rate = self.done / el
        eta = (self.total - self.done) / rate if rate > 0 else 0.0
        mb = f"  {self.bytes / el / 1e6:.1f} MB/s" if self.bytes else ""
        return (f"{self.stage}  {self.done}/{self.total} segments  {rate:.1f}/s{mb}  "
                f"elapsed {fmt_secs(el)}  ETA {fmt_secs(eta)}")
