# Scaling to the full dataset (33.8 hours)

The first milestones ran on a 170-segment sample (2.8 h). This run took the pipeline to every
segment in comma2k19: all 10 chunks, both cars, telemetry only (no video). Machine: a 10-core
laptop with 16 GB RAM, on a home connection. Raw log of the run: [`full_run.log`](full_run.log).

## Before and after

| | 170-segment sample | full dataset |
|---|---|---|
| Segments | 170 | **2,035** (178 routes, 10 chunks) |
| Driving | 2.8 h | **33.8 h** (Honda 27.5 h, Toyota 6.4 h) |
| Segments per car | 120 Honda, 50 Toyota | 1,653 Honda, 382 Toyota |
| Downloaded | 428 MB | **5.48 GB** of 94.6 GB of zips (5.8%) |
| Raw telemetry on disk | 1.3 GB | 14.8 GB |
| Bronze Parquet (zstd) | 144 MB | 1.7 GB, 130.8M rows |
| Silver (10 Hz) | 101,761 rows, 11 MB | 1.22M rows, 127 MB |
| Gold events | 49 | 505 |
| Catalog (DuckDB) | 2.3 MB | 3.3 MB (it only stores bookkeeping; views read Parquet in place) |
| Quarantined signals | 0 | 0 |
| "Above 60 mph, steering > 5°" query | 680 rows, ~0.2 s | 13,284 rows, 1.16 s on the Bronze as-of view; **0.12 s on Silver** |
| Isolation forest | 8,486 seconds, ~6 s | 106,381 seconds, 9.2 s, 886 MB peak memory |
| Tests | 38 | 43 |

## Serial vs parallel

Serial numbers are the code before this change (fetch) or the same code with `--workers 1`.
Parallel is 8 download threads and 9 worker processes.

| stage | serial | parallel | speed-up | throughput (parallel) |
|---|---|---|---|---|
| fetch (2,035 segments) | ~45 min (measured 1.44 s/segment, 2.0 MB/s on 20 segments) | **6 min 07 s** | 7.3x | 14.9 MB/s, 5.5 segments/s |
| ingest (130.8M rows) | 111.8 s (one transaction per segment) | 45.8 s, then **20.6 s** with batched writes | 5.4x | 6.4M rows/s |
| silver (1.22M rows) | 11.5 s | 4.0 s | 2.9x | 300k rows/s |
| detect (505 events) | 14.6 s | 4.2 s | 3.5x | 480 segments/s |
| ingest re-run, nothing changed | n/a | 9.4 s | | hashes 14.8 GB of raw files |

Parallel results are identical to serial: same ledger, same content hashes, same 28,070
signal-stats rows, same events. `tests/test_parallel.py` checks this on synthetic data.

## How it is parallel

- **Fetch: threads.** Range reads are latency-bound: each 1 MiB block is a round trip to the
  CDN. 8 threads overlap the waiting. Each thread has its own `HttpRangeFile` and `ZipFile`,
  because both keep a file position and can't be shared. Each thread re-reads the zip's
  table of contents once, which costs about 20 MB per chunk.
- **Ingest, silver, detect: processes.** The work is CPU-bound numpy and Parquet encoding, and
  Python threads would serialise on the GIL. Each worker handles whole segments and writes only
  that segment's own Parquet file, so workers never share a file.
- **DuckDB: one writer.** A DuckDB file can be open for writing by one process only. Workers
  never open the catalog. They return a small result (hash, row counts, quarantine reasons),
  and the parent process writes it to the ledger.

## Robustness

- **Retries:** exponential backoff with jitter (1, 2, 4 … 32 s) on 429/5xx, connection
  resets, timeouts and short reads. `Retry-After` is honoured, and an expired signed CDN URL
  is re-resolved. The test serves the zip from a local server that fails every third request
  with a 503, a dropped connection or a truncated body. The fetched files still match a local
  extract byte for byte.
- **Resume:** a file is written to `.part` and renamed when complete, and a file whose size
  matches is skipped. zipfile checks each member's CRC as it reads. A segment that fails after
  all retries is reported and the rest carry on. The command exits non-zero, and running it
  again fetches only what is missing. The real run needed no retries: 0 of 5,277 requests failed.
- **Batched commits:** ingest commits 100 segments per transaction. A crash loses at most
  that batch, and the re-run redoes exactly those segments. A test checks this.

## What broke at scale, and the fix

1. **A DuckDB lock held by a two-day-old process.** The full fetch finished, then ingest,
   silver and detect all failed instantly. A `drivelog label` terminal session left open since
   the labelling milestone still had the catalog open read-only, and a DuckDB writer can't open
   a file another process has open. The fix for the run: the old catalog file was moved aside
   (the open process keeps its inode) and the stages were re-run on a copy. The fix in code:
   `catalog.connect` now turns the lock error into a one-line message that names the PID and
   says nothing was changed. Lesson: single-writer storage needs short-lived connections and a
   clear error when the lock is taken.
2. **The single writer became the bottleneck.** With 9 workers, ingest only went 2.4x faster
   (111.8 s to 45.8 s). Workers were idle while the parent inserted about 14 stats rows per
   segment with `executemany`, around 22 ms per segment. Batching 100 segments per transaction
   and inserting from Arrow tables cut that to 20.6 s, 5.4x over serial. This is Amdahl's law:
   parallelising the workers just exposes the serial part.
3. **The Bronze as-of join got 6x slower.** The "above 60 mph and turning" query joins speed
   and steering from raw Bronze with an as-of join over 2,035 files per signal: 0.2 s became
   1.16 s. The same question on Silver, already aligned at 10 Hz, takes 0.12 s. Ad-hoc questions
   (and the coming text-to-SQL agent) should query Silver and Gold.
4. **Toyota radar dropouts up to 42.7 s.** 61 Toyota segments have a radar gap over 1 s. The
   longest, 42.7 s, was never seen in the sample. Silver blanks the lead when the newest scan is
   older than 0.25 s, so no rule fires across a gap. Checked: no cut-in starts within 3 s of a
   stale radar value (the worst lead age before a cut-in is 55 ms).
5. **Signals missing in some segments.** `GNSS/raw_gnss_qcom` is absent from 274 Honda
   segments, and `IMU/magnetometer` from 73 Toyota segments. Nothing broke, because signals are
   discovered from the folder layout instead of hard-coded, and Silver needs only five inputs.
   The quality report lists the gaps.
6. **A test that took 162 s.** The flaky-server test first used 4 KiB blocks, which meant
   thousands of fresh TCP connections. 64 KiB blocks still trigger many failures, and the test
   takes 14 s.

No corrupt files, no quarantined signals, no timeouts and no memory trouble. The largest step,
the isolation forest over 106k seconds, peaked at 886 MB.

## What the larger sample changed

| event type | sample: count (per hour) | full: count (per hour) |
|---|---|---|
| lane change | 11 (3.9) | 130 (3.8) |
| tailgating | 11 (3.9) | 110 (3.3) |
| swerve | 14 (5.0) | 92 (2.7) |
| moderate brake | 6 (2.1) | 68 (2.0) |
| hard brake | 4 (1.4) | 57 (1.7) |
| cut-in | 3 (1.1) | 48 (1.4) |
| all | 49 (17.3) | 505 (14.9) |

- Lane changes and brakes held steady per hour. Swerves halved: the sample over-weighted the
  Toyota, which swerves at 6.0 per hour against 2.0 for the Honda. That gap between cars is a
  rule-calibration question worth labelling for, rather than a driving fact.
- All 48 cut-ins are on the Honda, none on the Toyota, though the Toyota has 6.4 h of radar.
  With the dropouts above, the Toyota radar may simply hold a lead less often. Worth checking
  before trusting cut-in rates per car.
- The hardest brake in the full set is −5.16 m/s² (sample: −4.21).
- The isolation forest's top unflagged seconds are still sharp low-speed turns (steering rate
  over 100°/s below 20 mph): parking-lot and junction manoeuvres that no rule targets. In the top
  1% of surprise, 67% of hard brakes appear, but only 4% of lane changes and 3% of tailgating.
  The model sees abrupt motion, not slow, sustained risk.

## Labels are unaffected

The labelling page's 110 candidates (`labels/candidates.csv`, `labels/candidates_m5.csv`) were
left as they were. Re-exporting them after the full run gives the same 110 IDs and identical
content, because those segments' Bronze, Silver and Gold files were skipped as unchanged.
