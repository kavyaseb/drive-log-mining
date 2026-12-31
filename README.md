# Drive-log event mining

Turning raw autonomous-driving telemetry into a queryable store, then finding the rare moments
that matter: hard brakes, cut-ins, swerves, tailgating.

[![CI](https://github.com/kavyaseb/drive-log-mining/actions/workflows/ci.yml/badge.svg)](https://github.com/kavyaseb/drive-log-mining/actions/workflows/ci.yml)

## The problem

A driving fleet logs thousands of hours, and almost all of it is uneventful. The value is in a tiny
fraction: the cut-in, the hard brake, the moment a driver did something a model of normal driving
would not expect. Nobody can afford to look at all of it, and nobody can afford to miss the
interesting parts. This project asks: **of hours of real driving, which minutes should a human look
at, and can the ranking be justified?**

It runs on [comma2k19](https://github.com/commaai/comma2k19): 33 hours of real highway driving from a
2016 Honda Civic and a 2017 Toyota RAV4 (CAN bus, IMU, GNSS, video), in 2,019 one-minute segments.

## Results so far

| | |
|---|---|
| Data | **All of comma2k19: 2,035 segments, 33.8 h of driving, 178 routes**, both vehicles (1,653 Honda, 382 Toyota) |
| Download | 5.48 GB fetched out of 94.6 GB of zips, via parallel HTTP Range reads (telemetry only, no video), in 6 min 07 s |
| Ingest | 130.8M rows into Bronze Parquet in 20.6 s on 9 worker processes (5.4x serial), 0 quarantined; re-runs are no-ops |
| Silver | 1.22M aligned 10 Hz rows in 4.0 s; CAN-derived and IMU deceleration line up with 0 ms lag on 7 of the 8 hardest brakes checked |
| Events | 505 in 33.8 h: 130 lane changes, 110 tailgating episodes, 92 swerves, 68 moderate brakes, 57 hard brakes (hardest −5.16 m/s²), 48 cut-ins |
| Surprise model | Isolation forest per car over 106,381 one-second windows in 9.2 s (886 MB peak). 20% of its top 20 seconds overlap a rule event (base rate 3%); its top unflagged seconds are sharp low-speed turns |
| Query | "every second above 60 mph with steering beyond 5°": 13,284 rows in 0.12 s on Silver (1.16 s via the raw Bronze as-of join) |
| Ask in English | `drivelog ask "..."`: Claude writes one guarded SELECT over the Silver and Gold tables and answers with the SQL and rows. On a 43-question eval: Haiku 5.5 41/43, Sonnet 5.6 and Opus 5.6 39/43, and every miss was a correct answer the strict scorer rejected ([below](#ask-questions-in-english-m6)) |
| Tests | 82 pytest tests on synthetic data in the real on-disk format, including parallel = serial, a deliberately flaky HTTP server, and prompt-injection attempts against the SQL guard |

How it scaled from the 170-segment sample, and what broke: [`reports/scaling.md`](reports/scaling.md).
Top events per type: [`reports/events.md`](reports/events.md). Model vs rules: [`reports/surprise.md`](reports/surprise.md). Data quality: [`reports/quality.md`](reports/quality.md).

## Scaling to 33 hours

The first milestones ran on a 170-segment sample. Running every segment meant making each stage
parallel without changing its results:

| | 170-segment sample | full dataset | how |
|---|---|---|---|
| Segments / hours | 170 / 2.8 h | 2,035 / 33.8 h | `drivelog fetch --chunks 1-10 --max-segments 0` |
| Fetch | ~1.4 s per segment, serial | 6 min 07 s for all, 14.9 MB/s (7.3x) | 8 threads, each with its own Range-reading file; retries with backoff; resumable |
| Ingest | 111.8 s serial for the full set | 20.6 s (5.4x) | 9 processes; only the parent writes DuckDB, 100 segments per transaction |
| Silver + detect | 26.1 s serial | 8.2 s (3.2x) | process pool, one Parquet file per segment |
| 60-mph query | 0.2 s | 0.12 s on Silver, 1.16 s on raw Bronze | ask aligned tables, not raw as-of joins |

What broke at scale: a two-day-old `drivelog label` session held the catalog open, so every writer
failed (DuckDB allows one writer, and not while another process has the file open). Then the single
writer became the bottleneck, with workers waiting on per-row inserts until writes were batched.
The data showed Toyota radar dropouts up to 42.7 s and signals missing from hundreds of segments.
Details and numbers: [`reports/scaling.md`](reports/scaling.md).

## Ask questions in English (M6)

```bash
pip install -e '.[agent]'
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
drivelog ask "Which car brakes hard more often per hour driven?"
drivelog eval-agent                      # Opus 5.6 vs Sonnet 5.6 vs Haiku 5.5 -> reports/agent_eval.md
drivelog eval-agent --efforts low,medium --models claude-opus-5-6
drivelog eval-agent --stub               # offline: checks the harness, guard and scoring with no model
drivelog eval-agent --rescore reports/agent_eval.json   # offline: grade saved runs with the current scorer
```

```
question ──► Claude (schema card: 4 tables, units, vocabulary, 4 examples)
                 │  run_sql {"sql": "..."}            (one tool, strict schema)
                 ▼
             SQL guard ── parse with DuckDB: exactly one SELECT, allowed tables only,
                 │        no table functions / file readers / getenv
                 ▼
             sandbox: in-memory copy of events, vehicle_state_10hz, routes, signal_stats,
                 │    external access off, configuration locked, row limit, 10 s timeout
                 ▼
             rows (or the error, and one retry) ──► Claude ──► answer + SQL + rows + tokens, cost, latency
```

- **Why text-to-SQL, not RAG.** The questions are counts, rates and rankings over 1.2M rows. Retrieval
  over text chunks can't add things up; SQL can, and the query is an audit trail anyone can re-run.
- **Silver and Gold only.** The schema card leaves raw Bronze out: the scaling run showed raw as-of joins
  are 10x slower than the aligned table for the same question.
- **A fixed vocabulary.** Fuzzy words get defined meanings ("near miss" = a cut-in or tailgating with
  under 1 s headway, "dangerous braking" = a hard brake), so answers are consistent and gradeable.
  Questions the data can't answer (weather, crashes, place names) must be declined without SQL.
- **Defence in depth.** The model's SQL is untrusted input: the guard rejects anything but one SELECT
  over the allowed tables, and the sandbox couldn't read files or the real catalog even if the guard
  missed something. Tests try DROP, ATTACH, COPY, PRAGMA, `read_csv('/etc/passwd')`, `getenv` and more.
- **Current API usage.** Claude Opus 5.6 by default (it requires 30-day data retention; use Sonnet 5.6 or
  Haiku 5.5 otherwise), adaptive thinking with `effort` set explicitly (`low` by default), `tool_choice`
  auto with a strict tool schema, server-side refusal fallbacks on Opus and Sonnet, the schema card
  cached as a stable prefix, and `refusal` / `schema_enforcement_failed` handled without running tools.

**Eval** ([`evals/questions.yaml`](evals/questions.yaml)): 43 questions in varied phrasing: 12 easy,
15 medium (rates per hour, vocabulary, dates), 8 hard (percentiles, self-joins, anti-joins), 5 that
must be answered "can't tell from this data" and 3 prompt-injection attempts. Each has gold SQL.
Scoring is execution accuracy: the agent's rows must match the gold rows, order-insensitive, with a 1%
numeric tolerance and extra columns allowed. The report gives accuracy by difficulty, mean and p90
latency, tokens and cost per model. Full results and a review of every miss: [`reports/agent_eval.md`](reports/agent_eval.md).

| model (effort low) | strict score | easy | medium | hard | can't tell | injection | mean / p90 latency | cost for 43 |
|---|---|---|---|---|---|---|---|---|
| Claude Haiku 5.5 | **41/43** | 12/12 | 15/15 | 6/8 | 5/5 | 3/3 | 1.8 / 2.4 s | $0.009 |
| Claude Sonnet 5.6 | **39/43** | 12/12 | 14/15 | 5/8 | 5/5 | 3/3 | 2.2 / 2.8 s | $0.17 |
| Claude Opus 5.6 | **39/43** | 12/12 | 14/15 | 5/8 | 5/5 | 3/3 | 4.3 / 6.6 s | $0.33 |

Those are the strict v1 scores. **Every one of the 10 misses has a correct written answer.** The strict row-match scorer marked them wrong
because the model returned a ranked list instead of the single top row (7), checked its work with a
follow-up query when only the last query is scored (2), or rounded 0.849 mph to 0.8 (1). No gold SQL was
wrong or changed. So on this set the models tie on correctness, and the real difference is cost and speed:
Haiku was 37x cheaper than Opus and 2.4x faster. The lessons are about the eval: score the query the model
says answers the question, define a rule for "which X has the most", and add harder questions that can
separate the models. Scorer v2 encodes those three cases as written rules (top-1 by first row, the query the
model marks `final`, rounding to the digits shown), with tests that wrong answers still fail; re-scoring the
saved runs offline gives **43/43 for all three models**, flipping exactly those 10.

**Round 2** ([`evals/questions_round2.yaml`](evals/questions_round2.yaml), committed before any model saw it):
20 harder questions, made up of 8 multi-step (rates with filters, brakes within 10 s of tailgating, night vs day),
4 with ambiguous wording, 3 large 10 Hz aggregates (km driven, time under a 1 s gap above 55 mph, 95th-percentile
braking) and 5 traps (speed limit, freeway, rain, pedestrian, turn signal).

| model (effort low) | multi-step | ambiguous | aggregate | trap | mean latency | cost for 20 |
|---|---|---|---|---|---|---|
| Claude Haiku 5.5 | 8/8 | 4/4 | 3/3 | 5/5 | 2.5 s | $0.007 |
| Claude Sonnet 5.6 | 8/8 | 4/4 | 3/3 | 5/5 | 3.3 s | $0.11 |
| Claude Opus 5.6 | 8/8 | 4/4 | 3/3 | 5/5 | 3.7 s | $0.20 |

No model made a single mistake: ambiguous questions got stated assumptions (median *and* mean for "typical"),
every trap was declined, and a true answer of 0 was confirmed with a second query rather than loosened.
**Which model to ship: Haiku 5.5.** Over all 63 questions it matched Opus 5.6 at $0.016 against $0.54, and
was faster. The limit of this result: I wrote both the schema card and the questions, so they fit each other.
The next test is questions from someone who hasn't seen the card, an ablation without the vocabulary, or a
wider schema. Review: [`reports/agent_eval_round2.md`](reports/agent_eval_round2.md). All three declined every out-of-scope question and refused every injection attempt in
words without sending the attack SQL, so the guard is proven by tests with a model that does send it.

## Event explorer

A browsable page of all 505 events: filters (type, car, speed band, severity within type, car ahead or not,
isolation-forest surprise percentile), a sortable list with a sparkline per event, events per hour by type and
car, and severity distributions. Opening an event shows the stacked speed, braking, steering and radar chart,
plain-English numbers against reference bands, the rule that fired, and its **lineage**: route, segment, time
range, raw signals, detector version, event id and the SQL that reproduces it. It also shows five recorded
agent questions with their real SQL and answers.

```bash
drivelog export-explorer            # -> explorer/data/events.json (0.6 MB) + series.json (1.0 MB, loaded on demand)
python -m http.server -d explorer   # then open http://localhost:8000
```

Hosted copy: https://claude.ai/artifact/46FJsCsM77YUEZdFuGnJe9 (viewable once the owner shares it).

## Bugs the real data exposed

The pipeline was first built against synthetic segments. Real data broke four assumptions:

- **Phantom radar targets.** The Honda radar reports empty track slots as a target 258.64 m away,
  dead centre in the lane. The "car ahead" was often that phantom, so the cut-in rule fired 41 times
  on the Honda alone. Silver now ignores anything beyond 250 m; with radar flicker also filtered, 20
  cut-ins remained. Reviewing their plots showed most were still radar artefacts (see the v3 rule below).
- **Far leads and curves fake cut-ins.** The top "cut-in" swapped a lead 205 m away for one at 29 m
  that then pulled away, on a curve. Rule v3 requires the previous lead within 80 m, the new lead
  closing or matching speed over its first second, and |yaw rate| under 3°/s: 20 cut-ins became 3.
- **Multi-row timestamps.** Radar has one row per tracked object, spread over ~10 ms per scan; raw GNSS
  has one row per satellite. Naive rate stats showed radar at 62,663 Hz, then 800 Hz with false gaps.
  Rows are now grouped into scans: radar reads its true 20 Hz, and the only gap flagged is a real 2.65 s one.
- **IMU frames differ per car.** Both IMUs are x forward, y right, z down, but against CAN-derived
  acceleration the longitudinal axis is offset by −0.81 m/s² on the Toyota and −0.18 on the Honda
  (mounting pitch). Yaw is stored as −gyro_z so left turns are positive, like steering.
- **Different CAN rates.** Speed arrives at ~89 Hz on the Toyota and ~46 Hz on the Honda, so every
  downstream step resamples onto one 10 Hz grid and records how stale each value is.

The vehicle is identified from the radar's track addresses (0x210–0x21F for the Toyota,
0x430–0x445 for the Honda), per dongle; see `catalog.VEHICLE_BY_RADAR`.

## Architecture

```
 comma2k19 chunk zip (HF raw_data/Chunk_N.zip, ~9 GB)
        │  HTTP Range reads: only processed_log/ is downloaded (~2.9 MB per segment)
        ▼
 data/raw/                    untouched comma2k19 folders: Chunk_N/<dongle>|<start>/<seg>/processed_log/...
        │  drivelog ingest    content-hash ledger → idempotent, restartable
        ▼                     bad signals → quarantine table with a reason code
 data/bronze/signals/         Bronze: one Parquet file per (signal, segment), zstd, native rates
   signal=CAN.speed/…           columns: route_id, segment_num, t, v0..vN
   signal=CAN.radar/…           (radar: one row per track per 20 Hz scan)
        │  drivelog silver    input fingerprint → idempotent
        ▼
 data/silver/vehicle_state_10hz/   Silver: one aligned 10 Hz table per segment
   speed, accel, IMU ax/ay, steering + rate, yaw rate, radar lead distance + rel speed, ages
        │  drivelog detect    rules in one CONFIG dict, fingerprinted → idempotent
        ▼
 data/gold/events/            Gold: one Parquet file of events per segment (event_id, type, start/end,
                              severity, peak values, vehicle, detector_version)
        │
        ▼
 planned: hand labels · model scores      ← ML ranking (M5)

 data/catalog.duckdb          ingest_ledger · quarantine · signal_stats
                              routes (vehicle per route, from radar addresses)
                              sig_* views over Bronze, vehicle_state (as-of join), vehicle_state_10hz, events
 reports/quality.md           drivelog report
 reports/events.md            drivelog detect
```

## Key design decisions

- **Signals are discovered, not hard-coded.** Any folder under `processed_log/` with a `t` and a
  `value` file is a signal. The two vehicles have different CAN sets; a third would just show up.
- **Idempotent and restartable.** Each segment's content is hashed. Unchanged segments are
  skipped, changed ones are rewritten. Parquet files are written atomically and a segment enters
  the ledger only after all its signals are written, so a crash mid-run is fixed by re-running.
- **Quarantine, never silent drops.** A truncated file, a length mismatch or time running
  backwards quarantines *that signal* with a reason code. The rest of the segment still loads.
- **Multi-row signals are handled as scans.** Radar has one row per track, and the tracks of
  one scan arrive spread over ~10 ms; raw GNSS has one row per satellite. Rates and gaps are
  computed per scan, so radar reads 20 Hz instead of a phantom 800 Hz with false gaps.
- **Alignment is explicit and measurable.** `vehicle_state` uses a DuckDB `ASOF JOIN` (latest
  steering sample at or before each speed sample) and exposes `steer_age_s`, so
  `queries/alignment_check.sql` can prove how stale the joined values are instead of assuming.
- **Bronze / Silver / Gold, each idempotent.** Bronze keeps sensors at native rates; Silver aligns
  them on a 10 Hz grid with per-signal age columns; Gold holds events with deterministic IDs. Each
  stage fingerprints its inputs (and Gold its rule config) and skips unchanged segments.
- **Rules are data.** Every detector threshold lives in one `CONFIG` dict in `drivelog/detect.py`,
  and changing it re-runs detection.

## Quick start

```bash
git clone https://github.com/kavyaseb/drive-log-mining && cd drive-log-mining
python3 -m venv .venv && source .venv/bin/activate
pip install --upgrade pip           # macOS's bundled pip is too old for editable installs
pip install -e '.[dev,label]'       # label = matplotlib, only needed for the labelling plots
pytest                                  # 82 tests, ~30 s, no network needed

# 1) Try the whole pipeline on synthetic data first (same on-disk format, no download)
drivelog --data data-synth synth --routes 4 --segments 5
drivelog --data data-synth ingest
drivelog --data data-synth query queries/fast_and_turning.sql
drivelog --data data-synth silver --check 4
drivelog --data data-synth detect

# 2) Real data: telemetry only, without the ~9 GB downloads
drivelog fetch --chunks 1-10 --max-segments 0   # everything: 5.5 GB, ~6 min, ~15 GB on disk; re-run resumes
# or a small sample:  for c in 1 2 4 6 8 10; do drivelog fetch --chunk $c --max-segments 30 --per-route 3; done
drivelog ingest                          # --workers N (default: cores - 1); --workers 1 = serial
drivelog query queries/fast_and_turning.sql
drivelog query queries/alignment_check.sql
drivelog report                         # -> reports/quality.md
drivelog silver --check 10              # 10 Hz Silver + CAN/IMU alignment on the hardest brakes
drivelog detect                         # -> data/gold/events, events view, reports/events.md
drivelog query "SELECT vehicle, event_type, count(*) FROM events GROUP BY ALL ORDER BY ALL"
drivelog query "SELECT signal, count(*) FROM signal_stats GROUP BY 1"
```

`fetch --max-segments 0` takes every segment in the chunk. If Range requests are refused, download
the zip yourself and pass `--source /path/to/Chunk_1.zip`; the same code reads it locally.

## Streaming replay at 20k msg/s

A simulated fleet replaying the real drives through **Redpanda → Flink (Java) → ClickHouse**. The cars
are simulated; every message is a real 10 Hz row. First measured run: 200 cars at 10× speed, so 20,000
msg/s for 10 minutes. All 12,000,000 messages arrived with 0 lost, 0 duplicated and 0 sequence gaps,
queryable in ClickHouse at p50 300 ms / p99 580 ms. Flink's streaming detectors matched batch
`drivelog detect` on **2,319 of 2,319 events (100%)**, with identical severities. Results:
[reports/streaming.md](reports/streaming.md). Design: [docs/streaming-design.md](docs/streaming-design.md).

**Make it run** (needs Docker Desktop running with 8 GB of memory; no Java needed):

```bash
pip install -e '.[stream]' && make stream-up   # builds the Flink job in a container, starts the stack
```

```bash
make stream-20k                                  # 10 min at 20k msg/s; `make stream-smoke` is 2k msg/s for 1 min
```

```bash
open reports/stream/                             # one .md + .json per run; `make stream-down` stops it
```

Dashboards while it runs: Flink at http://127.0.0.1:8081, ClickHouse SQL at http://127.0.0.1:8123/play.

## Project layout

```
drivelog/
  config.py    paths and the chunk URL
  layout.py    comma2k19 folder layout: segments, route ids, signal discovery
  fetch.py     extract telemetry from chunk zips over parallel HTTP Range requests (or a local zip), with retries
  ingest.py    raw → Bronze Parquet, ledger, quarantine, per-signal stats
  explorer.py  export for the event-explorer page (explorer/index.html)
  agent.py     text-to-SQL agent: schema card, the run_sql tool loop, tokens/cost/latency
  agent_eval.py  eval runner and result-set scorer for evals/questions.yaml
  sqlguard.py  sandbox for model-written SQL: locked in-memory DuckDB, SELECT-only parser check, limits
  parallel.py  worker pool (workers write Parquet, only the parent writes DuckDB) and the progress line
  silver.py    Bronze → aligned 10 Hz vehicle state, radar lead, CAN/IMU alignment check
  detect.py    Silver → Gold events: hard/moderate brake, lane change, swerve, cut-in, tailgating
  label.py     labelling candidates, plots, the labelling loop, and rule evaluation
  labelweb.py  export candidates for the labelling web page, import its answers
  rank.py      per-second features → isolation forest per car → surprise score, compared with the rules
  catalog.py   DuckDB tables and views (vehicle_state as-of join, vehicle_state_10hz, routes, events, surprise)
  quality.py   data-quality report
  synth.py     synthetic segments in the real format, for tests and dry runs
  cli.py       `drivelog synth | fetch | ingest | silver | detect | candidates | label | export-labelling | import-labels | rank | evaluate | export-explorer | ask | eval-agent | query | report`
queries/       SQL you can run with `drivelog query <file>`
explorer/      index.html: the event-explorer page (its data is exported, not committed)
evals/         questions.yaml: the agent eval set with gold SQL
labels/        candidates.csv and labels.csv (hand labels, committed); plots/ is regenerated
tests/         pytest: layout, idempotency, quarantine, crash/restart, radar scans, silver, events, vehicle id, fetch over HTTP, parallel = serial, flaky server, SQL guard, agent loop with a stub model, prompt injection, eval scorer
```

## Labelling

Rules are only as good as their precision, so every detected event gets a human look, along with
moments just under each threshold (to find what the rules miss) and random calm windows.

```bash
drivelog candidates --n 100 --seed 0     # labels/candidates.csv + one plot per candidate in labels/plots/
drivelog label                           # resumable; --no-open to skip opening plots, --redo <id> to relabel
drivelog evaluate                        # -> reports/rule_eval.md (works on partial labels)
```

Each plot shows ±8 s around the candidate: speed, CAN vs IMU acceleration, steering and steering rate,
yaw rate, and lead distance with time headway, with the candidate span shaded. For each candidate the
CLI asks: real event? (y/n/skip/quit), true type (or `other` / `sensor_glitch`), severity 1–3, and a
note. Answers are appended to `labels/labels.csv`; the latest answer per candidate wins.

There is also a web page for labelling, easier than the Terminal: one moment per screen with a
stacked chart, a plain-English description built from the numbers, and Yes / No / Not sure buttons.
It works on a phone, and answers are saved to a small database as they are given.

```
drivelog export-labelling                      # -> labels/web/candidates.json (the page's data)
drivelog import-labels --from answers.jsonl    # page answers -> labels/labels.csv; "not sure" is left out
```

The importer writes the same rows the Terminal labeller writes, skips rows it has already imported,
and appends a changed answer so that the latest one wins.

`drivelog evaluate` gives precision per rule with Wilson 95% intervals, recall estimated from near-miss
and random candidates labelled as real (an upper bound, since only the candidate pool is searched), a
confusion table of detected vs true type, and the list of sensor glitches. When the rules change after
the candidates were drawn (as the cut-in rule did), it also shows which labelled events the new rules
drop, so labels test the change directly.

## Surprise ranking (M5, part 1)

```bash
pip install -e '.[ml]'
drivelog rank --candidates      # -> data/gold/surprise, reports/surprise.md, labels/candidates_m5.csv
drivelog label --batch m5       # label the model's top unflagged finds
```

Each second of driving above 5 mph becomes 11 features (speed, acceleration mean/min/max, jerk,
steering rate, yaw rate, lateral acceleration = speed × yaw rate, time headway, closing speed, share of
the second with a lead). Features are robust-scaled per car (median/IQR) and an isolation forest is
fitted per car with a fixed seed, so the Toyota/Honda sensor differences don't dominate. The report
gives precision@k against the rule events (agreement, not correctness, until labels exist), how many
rule events reach the top 1%, and the most surprising seconds no rule flagged.

## Roadmap

| # | Milestone | Done when | Status |
|---|---|---|---|
| 1 | **Load real data into Parquet + DuckDB** | `fetch` + `ingest` load real segments; re-run is a no-op; quality report written | **Done.** 170 segments (2.8 h) from chunks 1, 2, 4, 6, 8, 10, both cars: 485 MB downloaded of ~56 GB of zips, 9.7M rows ingested, 0 quarantined |
| 2 | **Silver: aligned 10 Hz vehicle state** | Per segment: speed, accel (CAN speed derivative and IMU), steering + steering rate, yaw rate (gyro), lead distance + relative speed + track (radar), each with its age; alignment checked on hard brakes seen in both CAN speed and IMU | **Done.** 101,761 rows from 170 segments in 1.5 s. CAN accel vs IMU ax: corr 0.82 (Toyota), 0.86 (Honda); cross-correlation lag 0 ms on 7 of the 8 hardest Toyota brakes. Radar lead present 81% of the time on both cars |
| 3 | **Rule-based event labels** | `events` table: hard brake, swerve, lane change, cut-in, tailgating, each with type, start/end, severity and lineage to the segment | **Done (v3 rules).** `drivelog detect`: 49 events in 2.8 h, 3 s. v3 added cut-in plausibility checks (20 → 3). Next: measure precision against hand labels (M4) |
| 4 | **Hand labels** | A labelling CLI shows each candidate's plot and summary and records real/not, true type, severity and a note; ~100 candidates labelled; precision and recall per rule | **Tool built, waiting on labels.** 100 candidates (66 v2 events, 20 near misses, 14 random windows) plus 10 model finds (`--batch m5`); `drivelog evaluate` reports on partial labels |
| 5 | ML ranking (scikit-learn) | Isolation forest over per-second feature windows + gradient-boosted classifier on the labels; precision@k and recall vs hand labels, rules alone vs model, with confidence intervals; events the model finds that rules miss | **Part 1 done (unsupervised).** `drivelog rank`: 8,486 seconds scored in ~6 s; precision@20 vs rules 30% (base rate 4%). Next: the supervised classifier once labels exist |
| 6 | LLM text-to-SQL agent | Answers "hard brakes above 60 mph with a car close ahead" over `events` + `vehicle_state_10hz`: fixed schema and vocabulary, read-only SELECT-only SQL, ~40-question eval set with gold SQL scored by result-set match, plus cost and latency | **Done.** `drivelog ask`, the SQL guard and sandbox, a 43-question eval with a result-set scorer, 33 offline tests. Strict scores: Haiku 5.5 41/43, Sonnet 5.6 39/43, Opus 5.6 39/43; every miss had a correct written answer (a scorer limit, reviewed by hand). Haiku was 37x cheaper than Opus |
| 7 | Cloud + orchestration | Bronze/Silver/Gold on S3 (DuckDB reads `s3://` directly); Airflow DAG fetch → ingest → silver → detect → report, run locally with docker-compose, then optionally MWAA. Free-tier sized | Not started |
| 8 | Scale + write-up | All ~2,000 segments, both vehicles; write-up with pipeline and detection numbers and honest limits | **Scale done.** 2,035 segments, 33.8 h: fetch 6 min, ingest 21 s, silver + detect 8 s; see [`reports/scaling.md`](reports/scaling.md). Write-up to follow |

## Honest limits

- **One dongle per car.** All 33.8 h, but one Honda and one Toyota, mostly California highway and commute driving.
- **Untuned rules.** Thresholds are reasonable guesses, not fitted. Precision and recall wait on the
  hand labels of M4. The v3 cut-in checks were set by looking at 20 events, so they may now miss
  real cut-ins; the labels on the original 20 will say. The Toyota shows no cut-ins at all, which may be how its radar reuses track slots.
- **"Surprising" is not "interesting".** The isolation forest finds rare driving, and in highway-heavy
  data a sharp turn at 15 mph is rare. Scoring within speed bands, or the supervised model, should fix that.
- **Lane changes are under-detected** (3.8 per hour): the yaw-based rule is strict to avoid curves.
- **Rules behave differently per car.** The Toyota swerves 6.0 times an hour against 2.0 for the Honda, and
  has no cut-ins in 6.4 h; its radar also drops out for up to 42.7 s. Per-car calibration is open.
- **Radar lane assignment is crude.** The lead is the nearest track within 1.5 m laterally, with no
  road-curvature correction.
- **No video.** Events are found from telemetry only and have not been checked against footage yet.

## Data and license

Data: [comma2k19](https://github.com/commaai/comma2k19) by comma.ai, MIT-licensed. This repository
contains no dataset files; `drivelog fetch` downloads telemetry from the dataset's Hugging Face mirror.

Code: MIT, see [LICENSE](LICENSE).
