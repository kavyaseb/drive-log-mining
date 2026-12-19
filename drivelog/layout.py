"""Understands the comma2k19 folder layout.

    Chunk_1/
      b0c9d2329ad1606b|2018-07-27--06-03-57/      <- route: dongle_id|start_time
        3/                                        <- segment number (one minute)
          processed_log/CAN/speed/{t,value}       <- one signal = a t array + a value array
          processed_log/IMU/accelerometer/{t,value}
          global_pos/...
          video.hevc, raw_log.bz2                 <- not needed for telemetry work

Signals are discovered, not hard-coded: any folder under processed_log holding a
`t` and a `value` file is a signal. That way a new signal (or the second vehicle
type's different CAN set) shows up instead of being silently ignored.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

PROCESSED = "processed_log"


@dataclass(frozen=True)
class Segment:
    path: Path
    dongle_id: str
    route_start: str
    segment_num: int
    chunk: str | None = None

    @property
    def route_id(self) -> str:
        return f"{self.dongle_id}|{self.route_start}"

    @property
    def segment_id(self) -> str:
        return f"{self.route_id}/{self.segment_num}"

    @property
    def file_key(self) -> str:
        """Filesystem-safe key (no '|', no '/') used for Parquet file names."""
        return re.sub(r"[^A-Za-z0-9_.-]", "_", f"{self.dongle_id}__{self.route_start}__{self.segment_num:04d}")


@dataclass(frozen=True)
class SignalFiles:
    name: str  # e.g. "CAN/speed"
    t: Path
    value: Path

    @property
    def key(self) -> str:
        """Table/partition-safe name, e.g. CAN.speed"""
        return self.name.replace("/", ".")


def parse_route_dir(name: str) -> tuple[str, str]:
    if "|" in name:
        dongle, start = name.split("|", 1)
        return dongle, start
    return name, ""


def discover_segments(root: Path) -> list[Segment]:
    root = Path(root)
    segments = []
    for proc in sorted(root.rglob(PROCESSED)):
        if not proc.is_dir():
            continue
        seg_dir = proc.parent
        try:
            num = int(seg_dir.name)
        except ValueError:
            continue
        dongle, start = parse_route_dir(seg_dir.parent.name)
        chunk_dir = seg_dir.parent.parent
        chunk = chunk_dir.name if chunk_dir != root.parent and chunk_dir.name.lower().startswith("chunk") else None
        segments.append(Segment(seg_dir, dongle, start, num, chunk))
    return segments


def iter_signals(segment: Segment) -> Iterator[SignalFiles]:
    proc = segment.path / PROCESSED
    for t_file in sorted(proc.rglob("t")):
        value = t_file.with_name("value")
        if t_file.is_file() and value.is_file():
            name = t_file.parent.relative_to(proc).as_posix()
            yield SignalFiles(name, t_file, value)
