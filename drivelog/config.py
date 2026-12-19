"""Default locations. Everything lives under ./data so it stays out of git."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

# Hugging Face hosts comma2k19 as ~10 GB zip chunks. Override with --url if the name changes.
CHUNK_URL = "https://huggingface.co/datasets/commaai/comma2k19/resolve/main/raw_data/Chunk_{n}.zip"


@dataclass(frozen=True)
class Paths:
    root: Path = Path("data")

    @property
    def raw(self) -> Path:  # extracted comma2k19 folders, untouched
        return self.root / "raw"

    @property
    def bronze(self) -> Path:  # one Parquet file per (signal, segment)
        return self.root / "bronze"

    @property
    def silver(self) -> Path:  # aligned per-segment tables built from Bronze
        return self.root / "silver"

    @property
    def gold(self) -> Path:  # events and other analysis-ready tables
        return self.root / "gold"

    @property
    def catalog(self) -> Path:  # DuckDB file: ledger, quarantine, stats, views
        return self.root / "catalog.duckdb"
