"""drivelog <command>

  synth   make fake comma2k19-format segments (no download needed)
  fetch   pull telemetry out of chunk zips (URL or local path), in parallel, resumable
  ingest  raw folders -> Bronze Parquet + DuckDB catalog (idempotent)
  silver  Bronze -> aligned 10 Hz vehicle state per segment (idempotent)
  detect  Silver -> Gold events (hard brake, lane change, swerve, cut-in, tailgating)
  candidates  pick events, near misses and random windows to hand-label (+ plots)
  label   hand-label candidates (resumable)
  rank      isolation-forest surprise score per second, vs the rules -> reports/surprise.md
  export-explorer  write events.json + series.json for the event-explorer page
  export-labelling  candidates + charts as JSON for the labelling web page
  import-labels     answers from the labelling page -> labels/labels.csv
  evaluate  rule precision/recall from the labels -> reports/rule_eval.md
  ask       ask a question in plain English; Claude writes and runs guarded SQL
  eval-agent  score the SQL agent on evals/questions.yaml -> reports/agent_eval.md
  query   run SQL (or a .sql file) against the catalog
  report  write the data-quality report
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from .config import CHUNK_URL, Paths
from .parallel import default_workers


def _paths(args) -> Paths:
    return Paths(Path(args.data))


def cmd_synth(args):
    from .synth import make_dataset
    made = make_dataset(_paths(args).raw, routes=args.routes, segments_per_route=args.segments)
    print(f"wrote {len(made)} synthetic segments under {_paths(args).raw}")


def _chunk_list(spec: str) -> list[int]:
    """'1-10' -> [1..10], '1,3,5' -> [1,3,5], '2-4,7' -> [2,3,4,7]"""
    out = []
    for part in spec.split(","):
        a, _, b = part.strip().partition("-")
        out += list(range(int(a), int(b or a) + 1))
    return out


def cmd_fetch(args):
    from .fetch import fetch
    from .parallel import Progress, fmt_secs
    if args.source:
        sources = [(args.source, args.source)]
    else:
        sources = [(f"Chunk_{n}", CHUNK_URL.format(n=n)) for n in (_chunk_list(args.chunks) if args.chunks else [args.chunk])]
    total = {}
    t0 = time.perf_counter()
    for k, (name, source) in enumerate(sources, 1):
        print(f"source {k}/{len(sources)}: {source}", flush=True)
        prog = Progress(f"fetch {name}", 0, every=args.progress_every) if args.workers > 1 or len(sources) > 1 else None
        t1 = time.perf_counter()
        stats = fetch(source, _paths(args).raw, max_segments=None if args.max_segments == 0 else args.max_segments,
                      include_global_pos=args.global_pos, per_route=args.per_route, workers=args.workers, progress=prog)
        stats["seconds"] = round(time.perf_counter() - t1, 1)
        for key, v in stats.items():
            if key == "errors":
                for e in v:
                    print(f"  error: {e}")
            elif isinstance(v, (int, float)):
                total[key] = total.get(key, 0) + v
                print(f"  {key}: {v:,}")
    if len(sources) > 1:
        el = time.perf_counter() - t0
        print(f"all {len(sources)} sources in {fmt_secs(el)}: " + ", ".join(f"{k}={v:,}" for k, v in total.items() if k != "seconds"))
        if total.get("bytes_downloaded"):
            print(f"  average {total['bytes_downloaded'] / el / 1e6:.1f} MB/s downloaded")
    if total.get("failed"):
        print(f"{total['failed']} segments failed; run the same command again to retry just those", file=sys.stderr)
        sys.exit(1)


def cmd_ingest(args):
    from .ingest import run
    p = _paths(args)
    s = run(Path(args.raw) if args.raw else p.raw, p.bronze, p.catalog, force=args.force,
            workers=args.workers, log=print if args.verbose else (lambda *_: None))
    print(f"seen={s.seen} ingested={s.ingested} skipped={s.skipped} "
          f"quarantined_signals={s.quarantined_signals} rows={s.rows:,} in {s.seconds:.1f}s")


def cmd_silver(args):
    from .silver import alignment_check, run
    p = _paths(args)
    s = run(p.bronze, p.silver, p.catalog, force=args.force, log=print if args.verbose else (lambda *_: None),
            workers=args.workers)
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
    s = run(p.silver, p.gold, p.catalog, p.bronze, force=args.force, log=print if args.verbose else (lambda *_: None),
            workers=args.workers)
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


def cmd_candidates(args):
    from .catalog import connect
    from .label import CANDIDATE_FIELDS, build_candidates, plot_all, write_csv
    p = _paths(args)
    con = connect(p.catalog, read_only=True)
    cands = build_candidates(con, p.silver, n=args.n, seed=args.seed)
    write_csv(Path(args.labels) / "candidates.csv", cands, CANDIDATE_FIELDS)
    counts = {}
    for c in cands:
        counts[c["source"]] = counts.get(c["source"], 0) + 1
    print(f"{len(cands)} candidates -> {Path(args.labels) / 'candidates.csv'}  " + "  ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    if not args.no_plots:
        try:
            t0 = time.perf_counter()
            made = plot_all(con, cands, Path(args.labels) / "plots", force=args.force_plots)
            print(f"{made} plots written to {Path(args.labels) / 'plots'} in {time.perf_counter() - t0:.1f}s")
        except ImportError:
            print("matplotlib not installed; skip plots or pip install -e '.[label]'", file=sys.stderr)


def cmd_label(args):
    from .catalog import connect
    from .label import run_labelling
    p = _paths(args)
    con = connect(p.catalog, read_only=True)
    lab = Path(args.labels)
    name = "candidates.csv" if args.batch in (None, "", "m4") else f"candidates_{args.batch}.csv"
    if not (lab / name).exists():
        sys.exit(f"no {lab / name}; run `drivelog candidates` or `drivelog rank --candidates` first")
    s = run_labelling(con, lab / name, lab / "labels.csv", lab / "plots",
                      opener=None if args.no_open else args.opener, redo=args.redo)
    print(f"\nlabelled {s['labelled']} this session; {s['remaining']} candidates still unlabelled")


def cmd_rank(args):
    from .catalog import connect
    from .label import plot_all, write_csv, read_csv, latest_labels, CANDIDATE_FIELDS
    from .rank import run, compare, top_unflagged, to_candidates, report
    p = _paths(args)
    s = run(p.silver, p.gold, p.catalog, p.bronze, force=args.force)
    print(f"{'reused' if s.skipped else 'scored'} {s.seconds:,} seconds "
          f"({', '.join(f'{v} {c:,}' for v, c in sorted(s.by_vehicle.items()))}) in {s.elapsed:.1f}s")
    con = connect(p.catalog, read_only=True)
    res = compare(con)
    found = top_unflagged(con, n=args.top)
    md = report(res, found, s)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md)
    print(md)
    print(f"-- written to {out}", file=sys.stderr)
    if args.candidates:
        lab = Path(args.labels)
        path = lab / "candidates_m5.csv"
        labelled = set(latest_labels(read_csv(lab / "labels.csv")))
        old = read_csv(path)
        if any(c["candidate_id"] in labelled for c in old):
            print(f"{path} already has labels; left unchanged", file=sys.stderr)
        else:
            cands = to_candidates(found)
            write_csv(path, cands, CANDIDATE_FIELDS)
            print(f"{len(cands)} candidates written to {path}; label them with `drivelog label --batch m5`")
            try:
                plot_all(con, cands, lab / "plots")
            except ImportError:
                pass


def cmd_evaluate(args):
    from .label import evaluate, evaluation_report, read_csv
    lab = Path(args.labels)
    current = None
    try:
        from .catalog import connect
        with connect(_paths(args).catalog, read_only=True) as con:
            current = {r[0] for r in con.execute("select event_id from events").fetchall()}
    except Exception:
        pass
    md = evaluation_report(evaluate(read_csv(lab / "candidates.csv"), read_csv(lab / "labels.csv"), current))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md)
    print(md)
    print(f"-- written to {out}", file=sys.stderr)


def cmd_export_labelling(args):
    from .catalog import connect
    from .labelweb import export
    con = connect(_paths(args).catalog, read_only=True)
    n = export(con, Path(args.labels), Path(args.out))
    print(f"{n} candidates -> {args.out}")


def cmd_stream_config(args):
    from .stream import export_config
    print(f"thresholds -> {export_config()}")


def cmd_stream_run(args):
    from .stream import run
    run(_paths(args).catalog, args.cars, args.speedup, args.minutes, late_ms=args.late_ms)


def cmd_export_explorer(args):
    from .catalog import connect
    from .explorer import export
    con = connect(_paths(args).catalog, read_only=True)
    s = export(con, Path(args.out), Path(args.agent_eval) if args.agent_eval else None)
    print(f"{s['events']} events -> {args.out} (events.json {s['events_bytes'] / 1e6:.2f} MB, "
          f"series.json {s['series_bytes'] / 1e6:.2f} MB)")


def cmd_import_labels(args):
    from .label import read_csv
    from .labelweb import import_answers
    lab = Path(args.labels)
    known = {c["candidate_id"] for name in ("candidates.csv", "candidates_m5.csv") for c in read_csv(lab / name)}
    s = import_answers(Path(args.src).read_text(), lab / "labels.csv", known)
    print(f"added {s['added']} labels to {lab / 'labels.csv'}; {s['already']} already there, "
          f"{s['unsure']} 'not sure' left out, {s['unknown']} for unknown candidates")


AUTH_HELP = ("No Claude API credentials found. Sign in once with `ant auth login` "
             "(or set ANTHROPIC_API_KEY), then run this again. "
             "ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart")


def _client():
    try:
        import anthropic
    except ImportError:
        sys.exit("the agent needs the anthropic package: pip install -e '.[agent]'")
    try:
        return anthropic.Anthropic()
    except Exception as e:  # no credentials at all
        sys.exit(f"{AUTH_HELP}\n({type(e).__name__}: {e})")


def _auth_failed(res) -> bool:
    return res.status == "error" and any(k in res.error for k in ("AuthenticationError", "api_key", "auth_token", "credentials"))


def cmd_ask(args):
    from .agent import ask
    from .sqlguard import Sandbox
    p = _paths(args)
    sandbox = Sandbox.from_catalog(p.catalog)
    res = ask(args.question, sandbox, client=_client(), model=args.model, effort=args.effort,
              log_path=p.root / "agent_log.jsonl")
    if _auth_failed(res):
        sys.exit(f"{AUTH_HELP}\n({res.error})")
    if args.json:
        print(json.dumps(res.to_json(), indent=1, default=str))
        return
    print(res.answer or f"(no answer: {res.status} {res.error})")
    if res.sql:
        print("\nSQL:\n  " + "\n  ".join(res.sql.strip().splitlines()))
        print("\n" + "\t".join(res.columns))
        for row in res.rows[: args.limit]:
            print("\t".join("" if v is None else str(v) for v in row))
        if len(res.rows) > args.limit:
            print(f"... {len(res.rows)} rows")
    print(f"\n-- {res.model} effort={res.effort} | {res.latency_s:.1f} s | {res.model_calls} model calls | "
          f"{res.input_tokens:,} in + {res.cache_read_tokens:,} cached / {res.output_tokens:,} out tokens | "
          f"${res.cost_usd:.4f}", file=sys.stderr)


def cmd_eval_agent(args):
    from .agent_eval import GoldReplayClient, load_questions, report_md, run_eval, save_runs
    from .sqlguard import Sandbox
    p = _paths(args)
    qs = load_questions(Path(args.questions))
    if args.ids:
        keep = set(args.ids.split(","))
        qs = [q for q in qs if q["id"] in keep]
    sandbox = Sandbox.from_catalog(p.catalog)
    if args.rescore:  # offline: grade saved runs again with the current scorer, no model calls
        from .agent_eval import rescore
        saved = json.loads(Path(args.rescore).read_text())
        runs = rescore(saved, qs, sandbox)
        for old, new in zip(rescore(saved, qs, sandbox, strict=True), runs):
            print(f"{new['model']:20s} strict v1 {old['correct']}/{old['n']}  ->  scorer v2 {new['correct']}/{new['n']}")
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(report_md(runs, stub=False))
        save_runs(runs, out.with_suffix(".json"))
        print(f"-- report written to {out}", file=sys.stderr)
        return
    client = GoldReplayClient(qs) if args.stub else _client()
    runs = []
    for model in args.models.split(","):
        for effort in args.efforts.split(","):
            print(f"== {model} effort={effort} ({len(qs)} questions)", flush=True)
            if not args.stub:  # fail fast on missing credentials, before 40 questions of errors
                from .agent import ask
                probe = ask(qs[0]["question"], sandbox, client=client, model=model, effort=effort)
                if _auth_failed(probe):
                    sys.exit(f"{AUTH_HELP}\n({probe.error})")
            run = run_eval(qs, sandbox, client, model if not args.stub else f"stub (gold replay)", effort,
                           log_path=None if args.stub else p.root / "agent_log.jsonl")
            print(f"   accuracy {run['accuracy']:.0%} ({run['correct']}/{run['n']}), mean latency "
                  f"{run['latency_mean_s']} s, cost ${run['cost_usd']:.3f}", flush=True)
            runs.append(run)
            if args.stub:
                break
        if args.stub:
            break
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report_md(runs, stub=args.stub))
    save_runs(runs, out.with_suffix(".json"))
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
    f.add_argument("--chunks", help="several chunks, e.g. 1-10 or 1,3,5 (overrides --chunk)")
    f.add_argument("--workers", type=int, default=8, help="parallel download threads (1 = serial)")
    f.add_argument("--progress-every", type=float, default=10.0, metavar="S", help="seconds between progress lines")
    f.add_argument("--source", help="URL or local path to a chunk zip (overrides --chunk)")
    f.add_argument("--max-segments", type=int, default=5, help="0 = every segment in the chunk")
    f.add_argument("--per-route", type=int, metavar="K", help="at most K segments per route, spread round-robin over routes")
    f.add_argument("--global-pos", action="store_true", help="also fetch global_pos/ (GNSS-fused poses)")

    i = sub.add_parser("ingest"); i.set_defaults(fn=cmd_ingest)
    i.add_argument("--raw", help="raw folder (default <data>/raw)")
    i.add_argument("--force", action="store_true", help="re-ingest even if unchanged")
    i.add_argument("--workers", type=int, default=default_workers(), help="worker processes (1 = serial)")
    i.add_argument("-v", "--verbose", action="store_true", help="one line per segment")

    sv = sub.add_parser("silver"); sv.set_defaults(fn=cmd_silver)
    sv.add_argument("--force", action="store_true", help="rebuild even if inputs are unchanged")
    sv.add_argument("--check", type=int, default=0, metavar="N", help="also print the CAN/IMU alignment check for the N hardest brakes")
    sv.add_argument("-v", "--verbose", action="store_true")
    sv.add_argument("--workers", type=int, default=default_workers(), help="worker processes (1 = serial)")

    d = sub.add_parser("detect"); d.set_defaults(fn=cmd_detect)
    d.add_argument("--force", action="store_true", help="re-detect even if inputs and config are unchanged")
    d.add_argument("--out", default="reports/events.md")
    d.add_argument("-v", "--verbose", action="store_true")
    d.add_argument("--workers", type=int, default=default_workers(), help="worker processes (1 = serial)")

    c = sub.add_parser("candidates"); c.set_defaults(fn=cmd_candidates)
    c.add_argument("--n", type=int, default=100, help="total candidates (all events + ~20%% near misses + random windows)")
    c.add_argument("--seed", type=int, default=0)
    c.add_argument("--labels", default="labels", help="labels folder (default ./labels)")
    c.add_argument("--no-plots", action="store_true")
    c.add_argument("--force-plots", action="store_true", help="redraw plots that already exist")

    lb = sub.add_parser("label"); lb.set_defaults(fn=cmd_label)
    lb.add_argument("--labels", default="labels")
    lb.add_argument("--no-open", action="store_true", help="don't open each plot")
    lb.add_argument("--opener", default="open" if sys.platform == "darwin" else "xdg-open", help="command that opens a PNG")
    lb.add_argument("--redo", metavar="ID", help="relabel one candidate")
    lb.add_argument("--batch", default=None, help="which candidate file: m4 (default, candidates.csv) or m5 (candidates_m5.csv)")

    rk = sub.add_parser("rank"); rk.set_defaults(fn=cmd_rank)
    rk.add_argument("--force", action="store_true", help="refit even if Silver is unchanged")
    rk.add_argument("--top", type=int, default=10, help="how many unflagged surprising seconds to list")
    rk.add_argument("--candidates", action="store_true", help="write them to labels/candidates_m5.csv for labelling")
    rk.add_argument("--labels", default="labels")
    rk.add_argument("--out", default="reports/surprise.md")

    ev = sub.add_parser("evaluate"); ev.set_defaults(fn=cmd_evaluate)
    ev.add_argument("--labels", default="labels")
    ev.add_argument("--out", default="reports/rule_eval.md")

    ex = sub.add_parser("export-labelling"); ex.set_defaults(fn=cmd_export_labelling)
    ex.add_argument("--labels", default="labels")
    ex.add_argument("--out", default="labels/web/candidates.json")

    xp = sub.add_parser("export-explorer"); xp.set_defaults(fn=cmd_export_explorer)
    xp.add_argument("--out", default="explorer/data")
    xp.add_argument("--agent-eval", default="reports/agent_eval.json", help="recorded agent answers to show (skipped if missing)")

    sc = sub.add_parser("stream-config", help="export detect.py thresholds for the Flink job"); sc.set_defaults(fn=cmd_stream_config)
    sr = sub.add_parser("stream-run", help="replay a simulated fleet of real drives through Redpanda, Flink, ClickHouse")
    sr.set_defaults(fn=cmd_stream_run)
    sr.add_argument("--cars", type=int, default=200, help="simulated cars (each replays real drives)")
    sr.add_argument("--speedup", type=float, default=10, help="fleet clock runs this many times real time")
    sr.add_argument("--minutes", type=float, default=10, help="wall-clock minutes to replay")
    sr.add_argument("--late-ms", type=int, default=2000, help="watermark bound: how late a message may be")

    im = sub.add_parser("import-labels"); im.set_defaults(fn=cmd_import_labels)
    im.add_argument("--from", dest="src", required=True, help="answers saved by the labelling page (JSON)")
    im.add_argument("--labels", default="labels")

    ak = sub.add_parser("ask"); ak.set_defaults(fn=cmd_ask)
    ak.add_argument("question")
    ak.add_argument("--model", default="claude-opus-5-6", help="claude-opus-5-6 (default), claude-sonnet-5-6, claude-haiku-5-5")
    ak.add_argument("--effort", default="low", choices=["low", "medium", "high", "xhigh", "max"])
    ak.add_argument("--limit", type=int, default=20, help="rows to print")
    ak.add_argument("--json", action="store_true", help="print the full result as JSON")

    ea = sub.add_parser("eval-agent"); ea.set_defaults(fn=cmd_eval_agent)
    ea.add_argument("--models", default="claude-opus-5-6,claude-sonnet-5-6,claude-haiku-5-5")
    ea.add_argument("--efforts", default="low", help="comma-separated, e.g. low,medium")
    ea.add_argument("--questions", default="evals/questions.yaml")
    ea.add_argument("--ids", help="only these question ids, comma-separated")
    ea.add_argument("--stub", action="store_true", help="offline: replay the gold SQL instead of calling a model (tests the harness)")
    ea.add_argument("--rescore", metavar="RUNS_JSON", help="offline: grade saved runs (e.g. reports/agent_eval.json) with the current scorer")
    ea.add_argument("--out", default="reports/agent_eval.md")

    q = sub.add_parser("query"); q.set_defaults(fn=cmd_query)
    q.add_argument("sql", help="SQL text or path to a .sql file")
    q.add_argument("--limit", type=int, default=50)

    r = sub.add_parser("report"); r.set_defaults(fn=cmd_report)
    r.add_argument("--out", default="reports/quality.md")

    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
