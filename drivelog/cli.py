"""drivelog <command>

  synth   make fake comma2k19-format segments (no download needed)
  fetch   pull telemetry for N segments out of a chunk zip (URL or local path)
  ingest  raw folders -> Bronze Parquet + DuckDB catalog (idempotent)
  silver  Bronze -> aligned 10 Hz vehicle state per segment (idempotent)
  detect  Silver -> Gold events (hard brake, lane change, swerve, cut-in, tailgating)
  query   run SQL (or a .sql file) against the catalog
  report  write the data-quality report
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from .config import CHUNK_URL, Paths


def _paths(args) -> Paths:
    return Paths(Path(args.data))


def cmd_synth(args):
    from .synth import make_dataset
    made = make_dataset(_paths(args).raw, routes=args.routes, segments_per_route=args.segments)
    print(f"wrote {len(made)} synthetic segments under {_paths(args).raw}")


def cmd_fetch(args):
    from .fetch import fetch
    source = args.source or CHUNK_URL.format(n=args.chunk)
    print(f"source: {source}")
    stats = fetch(source, _paths(args).raw, max_segments=None if args.max_segments == 0 else args.max_segments,
                  include_global_pos=args.global_pos, per_route=args.per_route)
    for k, v in stats.items():
        print(f"  {k}: {v:,}" if isinstance(v, int) else f"  {k}: {v}")


def cmd_ingest(args):
    from .ingest import run
    p = _paths(args)
    s = run(Path(args.raw) if args.raw else p.raw, p.bronze, p.catalog, force=args.force)
    print(f"seen={s.seen} ingested={s.ingested} skipped={s.skipped} "
          f"quarantined_signals={s.quarantined_signals} rows={s.rows:,} in {s.seconds:.1f}s")


def cmd_silver(args):
    from .silver import alignment_check, run
    p = _paths(args)
    s = run(p.bronze, p.silver, p.catalog, force=args.force, log=print if args.verbose else (lambda *_: None))
    print(f"seen={s.seen} built={s.built} skipped={s.skipped} empty={s.empty} rows={s.rows:,} in {s.seconds:.1f}s")
    if args.check:
        rows = alignment_check(p.bronze, top=args.check)
        print("\nCAN-speed decel vs IMU longitudinal accel on the hardest brakes (positive lag = IMU later)")
        print("segment\tt\tcan_min_accel\timu_min_ax\tpeak_lag_ms\txcorr_lag_ms\tcorr")
        for r in rows:
            print("\t".join(str(r[k]) for k in ["segment", "t", "can_min_accel", "imu_min_ax", "peak_lag_ms", "xcorr_lag_ms", "corr"]))


def cmd_detect(args):
    from .catalog import connect
    from .detect import build_events_report, run
    p = _paths(args)
    s = run(p.silver, p.gold, p.catalog, p.bronze, force=args.force, log=print if args.verbose else (lambda *_: None))
    print(f"seen={s.seen} built={s.built} skipped={s.skipped} events={s.events:,} in {s.seconds:.1f}s")
    con = connect(p.catalog, read_only=True)
    try:
        md = build_events_report(con)
    except Exception as e:  # e.g. no events view yet
        print(f"-- no report: {e}", file=sys.stderr)
        return
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md)
    print(f"-- report written to {out}", file=sys.stderr)


def cmd_query(args):
    from .catalog import connect
    sql = Path(args.sql).read_text() if args.sql.endswith(".sql") else args.sql
    con = connect(_paths(args).catalog, read_only=True)
    t0 = time.perf_counter()
    cur = con.execute(sql)
    rows = cur.fetchall()
    ms = (time.perf_counter() - t0) * 1000
    cols = [d[0] for d in cur.description]
    print("\t".join(cols))
    for r in rows[: args.limit]:
        print("\t".join("" if c is None else str(c) for c in r))
    more = f" (showing {args.limit})" if len(rows) > args.limit else ""
    print(f"-- {len(rows):,} rows in {ms:.0f} ms{more}", file=sys.stderr)


def cmd_report(args):
    from .catalog import connect
    from .quality import build_report
    con = connect(_paths(args).catalog, read_only=True)
    md = build_report(con)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md)
    print(md)
    print(f"-- written to {out}", file=sys.stderr)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="drivelog", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default="data", help="data root (default ./data)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("synth"); s.set_defaults(fn=cmd_synth)
    s.add_argument("--routes", type=int, default=2)
    s.add_argument("--segments", type=int, default=3, help="segments per route")

    f = sub.add_parser("fetch"); f.set_defaults(fn=cmd_fetch)
    f.add_argument("--chunk", type=int, default=1, help="comma2k19 chunk number 1-10")
    f.add_argument("--source", help="URL or local path to a chunk zip (overrides --chunk)")
    f.add_argument("--max-segments", type=int, default=5, help="0 = every segment in the chunk")
    f.add_argument("--per-route", type=int, metavar="K", help="at most K segments per route, spread round-robin over routes")
    f.add_argument("--global-pos", action="store_true", help="also fetch global_pos/ (GNSS-fused poses)")

    i = sub.add_parser("ingest"); i.set_defaults(fn=cmd_ingest)
    i.add_argument("--raw", help="raw folder (default <data>/raw)")
    i.add_argument("--force", action="store_true", help="re-ingest even if unchanged")

    sv = sub.add_parser("silver"); sv.set_defaults(fn=cmd_silver)
    sv.add_argument("--force", action="store_true", help="rebuild even if inputs are unchanged")
    sv.add_argument("--check", type=int, default=0, metavar="N", help="also print the CAN/IMU alignment check for the N hardest brakes")
    sv.add_argument("-v", "--verbose", action="store_true")

    d = sub.add_parser("detect"); d.set_defaults(fn=cmd_detect)
    d.add_argument("--force", action="store_true", help="re-detect even if inputs and config are unchanged")
    d.add_argument("--out", default="reports/events.md")
    d.add_argument("-v", "--verbose", action="store_true")

    q = sub.add_parser("query"); q.set_defaults(fn=cmd_query)
    q.add_argument("sql", help="SQL text or path to a .sql file")
    q.add_argument("--limit", type=int, default=50)

    r = sub.add_parser("report"); r.set_defaults(fn=cmd_report)
    r.add_argument("--out", default="reports/quality.md")

    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
