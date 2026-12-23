"""The DuckDB side: bookkeeping tables and query views over Bronze Parquet.

DuckDB never copies the Parquet data; views read it in place, so the catalog
file stays tiny and can be rebuilt from Bronze at any time.
"""

from __future__ import annotations

import re
from pathlib import Path

import duckdb

MPS_TO_MPH = 2.236936

DDL = """
CREATE TABLE IF NOT EXISTS ingest_ledger (
    segment_id   VARCHAR PRIMARY KEY,
    route_id     VARCHAR,
    segment_num  INTEGER,
    chunk        VARCHAR,
    content_hash VARCHAR,
    status       VARCHAR,      -- ok | partial | failed
    n_signals    INTEGER,
    n_rows       BIGINT,
    code_version VARCHAR,
    ingested_at  TIMESTAMP
);
CREATE TABLE IF NOT EXISTS quarantine (
    segment_id VARCHAR,
    signal     VARCHAR,
    reason     VARCHAR,        -- LOAD_ERROR | LENGTH_MISMATCH | NON_MONOTONIC_TIME | BAD_TIMESTAMP | EMPTY
    detail     VARCHAR,
    noted_at   TIMESTAMP
);
CREATE TABLE IF NOT EXISTS signal_stats (
    segment_id  VARCHAR,
    route_id    VARCHAR,
    segment_num INTEGER,
    signal      VARCHAR,
    n_rows      BIGINT,
    width       INTEGER,
    t_start     DOUBLE,
    t_end       DOUBLE,
    rate_hz     DOUBLE,
    max_gap_s   DOUBLE,
    nan_frac    DOUBLE
);
"""


def connect(path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        return duckdb.connect(str(path), read_only=read_only)
    except duckdb.IOException as e:
        # DuckDB allows one process to hold the file for writing, and a writer can't
        # open it while another process has it open at all. Say which process, plainly.
        if "lock" in str(e).lower():
            pid = re.search(r"PID (\d+)", str(e))
            raise SystemExit(
                f"{path} is locked by another process{' (PID ' + pid.group(1) + ')' if pid else ''}, "
                "e.g. an open `drivelog label` or `drivelog query` session. Close it and run this again; "
                "nothing was changed.") from e
        raise


def ensure_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(DDL)


def view_name(signal_key: str) -> str:
    """CAN.speed -> sig_can_speed"""
    return "sig_" + re.sub(r"[^a-z0-9]+", "_", signal_key.lower()).strip("_")


def refresh_views(con: duckdb.DuckDBPyConnection, bronze: Path) -> list[str]:
    """One view per signal, plus the aligned vehicle_state view when its inputs exist."""
    signals_dir = Path(bronze) / "signals"
    created = []
    for d in sorted(signals_dir.glob("signal=*")) if signals_dir.exists() else []:
        if not any(d.glob("*.parquet")):
            continue
        key = d.name.split("=", 1)[1]
        name = view_name(key)
        glob = (d / "*.parquet").resolve().as_posix()
        # union_by_name: tolerate a signal whose width differs between vehicles
        con.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{glob}', union_by_name=true)")
        created.append(name)
    if {"sig_can_speed", "sig_can_steering_angle"} <= set(created):
        # Speed is the clock. Steering is attached with an as-of join: the latest
        # steering sample at or before each speed sample, within the same segment.
        # steer_age_s exposes how stale that sample is, so alignment can be checked.
        con.execute(f"""
            CREATE OR REPLACE VIEW vehicle_state AS
            SELECT s.route_id, s.segment_num, s.t,
                   s.v0                AS speed_mps,
                   s.v0 * {MPS_TO_MPH} AS speed_mph,
                   a.v0                AS steering_deg,
                   s.t - a.t           AS steer_age_s
            FROM sig_can_speed s
            ASOF LEFT JOIN sig_can_steering_angle a
              ON s.route_id = a.route_id AND s.segment_num = a.segment_num AND s.t >= a.t
        """)
        created.append("vehicle_state")
    if "sig_can_radar" in created or con.execute("SELECT count(*) FROM ingest_ledger").fetchone()[0]:
        has_addr = "sig_can_radar" in created and "v5" in [
            d[0] for d in con.execute("SELECT * FROM sig_can_radar LIMIT 0").description]
        refresh_routes(con, has_addr)
        created.append("routes")
    # Gold events: <data>/gold/events/*.parquet
    gold = Path(bronze).parent / "gold" / "events"
    if gold.exists() and any(gold.glob("*.parquet")):
        glob = (gold / "*.parquet").resolve().as_posix()
        con.execute(f"CREATE OR REPLACE VIEW events AS SELECT * FROM read_parquet('{glob}')")
        created.append("events")
    surprise = Path(bronze).parent / "gold" / "surprise"
    if surprise.exists() and any(surprise.glob("*.parquet")):
        glob = (surprise / "*.parquet").resolve().as_posix()
        con.execute(f"CREATE OR REPLACE VIEW surprise AS SELECT * FROM read_parquet('{glob}')")
        created.append("surprise")
    # Silver lives next to Bronze: <data>/silver/vehicle_state_10hz/*.parquet
    silver = Path(bronze).parent / "silver" / "vehicle_state_10hz"
    if silver.exists() and any(silver.glob("*.parquet")):
        glob = (silver / "*.parquet").resolve().as_posix()
        con.execute(f"CREATE OR REPLACE VIEW vehicle_state_10hz AS SELECT * FROM read_parquet('{glob}')")
        created.append("vehicle_state_10hz")
    return created


# Radar track addresses identify the car. openpilot's Toyota radar sends tracks on
# 0x210-0x21F (528-543); comma2k19's Honda Civic sends them on 0x430-0x445
# (1072-1093, seen on dongle 99c94dc769b5d96e). The rule is applied per dongle
# over all its segments, because some segments have no radar file at all.
VEHICLE_BY_RADAR = [
    (0x210, 0x21F, "toyota_rav4"),
    (0x400, 0x45F, "honda_civic"),
]


def vehicle_case(lo: str, hi: str) -> str:
    whens = " ".join(f"WHEN {lo} >= {a} AND {hi} <= {b} THEN '{name}'" for a, b, name in VEHICLE_BY_RADAR)
    return f"CASE {whens} ELSE 'unknown' END"


def refresh_routes(con: duckdb.DuckDBPyConnection, have_radar: bool = True) -> None:
    """routes: one row per route with its dongle, vehicle and the evidence used."""
    radar = (
        "SELECT split_part(route_id, '|', 1) AS dongle_id, min(v5)::INTEGER AS lo, max(v5)::INTEGER AS hi "
        "FROM sig_can_radar GROUP BY 1"
        if have_radar else
        "SELECT NULL::VARCHAR AS dongle_id, NULL::INTEGER AS lo, NULL::INTEGER AS hi WHERE false"
    )
    con.execute(f"""
        CREATE OR REPLACE TABLE routes AS
        WITH r AS ({radar})
        SELECT l.route_id, split_part(l.route_id, '|', 1) AS dongle_id,
               {vehicle_case('r.lo', 'r.hi')} AS vehicle,
               r.lo AS radar_addr_min, r.hi AS radar_addr_max,
               count(*) AS segments
        FROM ingest_ledger l LEFT JOIN r ON r.dongle_id = split_part(l.route_id, '|', 1)
        GROUP BY ALL
    """)
