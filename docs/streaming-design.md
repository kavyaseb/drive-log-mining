# Streaming design: replaying the fleet through Kafka → Flink → ClickHouse

Status: step 2 built and measured: the 20k msg/s run passed with 0 lost, 0 duplicated and 100% of events
matching batch. See [reports/streaming.md](../reports/streaming.md). Where the build differs from this design, it's noted inline
with **Built:**.

**Read this first: the fleet is simulated.** The data is the 33.8 hours of real comma2k19 driving
(two cars, 1,217,458 rows at 10 Hz). To make a fleet, a replay producer plays those real drives back
as N "cars" at once. Each car replays a real sequence of drives, with its own start offset and with
time compressed. Every value in every message was really recorded. Only the fleet size, the clock and
the car IDs are made up. Wherever the results are shown, they say so.

## 1. Architecture

```
 Silver parquet          replay producer            Redpanda              Flink                    ClickHouse            live app (later)
 vehicle_state_10hz ──►  Python, N sim cars  ──►  topic vehicle_state ──► keyed by car_id    ──►  state_10hz            ──► read-only HTTP
 (real 10 Hz rows)       clock offset +           12 partitions,          event-time +             (ReplacingMergeTree)      queries
                         speedup, seq per car     key = car_id            watermarks, detectors     events (Replacing…)
                                                                          checkpoints               MVs: per-minute rollups
```

| Stage | Choice | Why |
|---|---|---|
| Producer | Python, `confluent-kafka`, one process for now | The Silver data and the rules already live in Python. librdkafka batches and compresses in C, so Python isn't the bottleneck until about 100k+ msg/s per process (to be measured). |
| Broker | **Redpanda**, 1 node | It's the Kafka API, so clients and Flink's Kafka connector work unchanged. It's one C++ binary with no ZooKeeper or JVM, and it starts in seconds with a hard memory cap (`--memory`, `--smp`). Kafka + ZooKeeper (or KRaft) on a 16 GB laptop costs ~2 GB of JVM heap before a single message. Trade-off: one node can't show replication or broker fail-over, so the restart test shows durability on disk, not replica fail-over. |
| Processing | **Flink 1.20, Java DataStream API** (`KeyedProcessFunction`) | See section 2. |
| Store | **ClickHouse** | A columnar store built for high-rate inserts and fast aggregates over time series, with real-time materialized views and an HTTP interface for the app. |
| App | Small page over ClickHouse HTTP | Later. See section 8. |

**Built:** Flink doesn't write to ClickHouse directly. It writes events to the `events` topic, and ClickHouse
reads both topics with its Kafka table engine and materialized views into the ReplacingMergeTree tables.
That's a standard pattern and needs no custom sink. The raw 10 Hz state goes straight from the topic to
ClickHouse, so the store doesn't depend on the Flink job being up. Each real row is serialised once at
start-up; the producer then only prepends the car, sequence and clocks. The four values the detectors read
keep full precision, so the stream sees exactly the numbers batch saw.

Topic layout:
- `vehicle_state`: 12 partitions, key = `car_id`, so each car's messages stay in order within one partition.
- `events`: the detected events, which Flink also writes to ClickHouse.
- `late_dead_letter`: messages too late for the watermark (section 6). They're counted, not silently dropped.

## 2. PyFlink vs Flink SQL vs Java: Java DataStream

The detectors are not window aggregates. They're stateful sequence rules: a run of `accel < -3.0` held for
at least 0.5 s, runs closer than 1 s merged, an event closed only when the run ends, and a cut-in that needs
3 s of lead-track history plus 1 s of persistence after the switch.
- **Flink SQL** handles windows well, and `MATCH_RECOGNIZE` can express "held ≥ N rows". But merge gaps,
  peak columns, and the cut-in's look-back and look-ahead would become unreadable SQL that's hard to check
  against `detect.py`.
- **PyFlink** would let me reuse Python, but each record crosses from the JVM to a Python worker. That
  costs throughput, which is exactly what this phase measures. It also adds an install risk inside
  arm64 containers.
- **Java `KeyedProcessFunction`**: per-car `ValueState` holds the open run, the merge timer, the last
  sequence number, and a 3 s ring buffer for the cut-in. Event-time timers close runs. It's the
  most direct port of the rules, it runs at full JVM speed, and it's the API production Flink jobs use.
  The build runs inside a Maven container, so the laptop needs no Java install.

Port order:
1. `hard_brake`, `moderate_brake`, `tailgating`: threshold runs, an exact port.
2. `cut_in`.
3. `lane_change` and `swerve`, which need rolling-median baselines (20 s and 3 s windows of per-car state).

The thresholds come from one shared `CONFIG` exported from `detect.py` to JSON, so batch and stream can't
drift apart.

Rollups (events per minute per car, mean speed) are **ClickHouse materialized views**, not Flink jobs:
that's less Flink state, and they're exactly what the app queries.

## 3. Message schema: JSON, zstd-compressed batches

One message per car per 10 Hz tick, from a Silver row:

```json
{"car":"sim-0042","seq":183402,"et":1800000123400,"pt":1800000123412,
 "src":"<route_id>","seg":12,"t":41.3,
 "v":24.81,"a":-0.42,"ax":-0.40,"ay":0.11,"st":-2.1,"str":3.5,"yaw":0.4,
 "ld":31.2,"lv":-0.8,"lt":17}
```

- `et`: event time, the simulated clock in ms; `pt`: wall-clock produce time in ms (used for latency).
- `seq`: per-car sequence number, used for dedupe.
- `src`, `seg`, `t`: the real drive, segment and offset this row came from, so every streamed value traces
  back to Silver.

**JSON, not Avro**, for the first version:
- ClickHouse and Flink read it with no schema registry.
- You can read it straight off the topic while debugging.
- Producer batches are zstd-compressed, which removes most of JSON's size cost on the wire.

Estimate: ~260 bytes raw, ~50–70 bytes after zstd at batch level. That's ~1.3–1.8 MB/s of broker
traffic at 20k msg/s.

**Avro is planned as a measured experiment:** if CPU spent parsing JSON in Flink turns out to be the
bottleneck, I'll switch to Avro with Redpanda's built-in schema registry and publish the before/after.
Either way, the schema is versioned in the repo and the topic carries a `schema` header.

## 4. Throughput math and targets

`messages/s = cars × 10 Hz × speedup`

| cars | speedup | msg/s | simulated hours per wall minute |
|---|---|---|---|
| 200 | 10× | 20,000 | 33 |
| 500 | 10× | 50,000 | 83 |
| 1,000 | 10× | 100,000 | 167 |
| 100 | 100× | 100,000 | 167 |

The laptop is an Apple M4 with 10 cores (4 performance + 6 efficiency) and 16 GB RAM. Docker gets
8 GB and 6 CPUs, which leaves room for macOS. Targets:
1. **20k msg/s** sustained for 10 minutes with zero data loss. First milestone; expected to pass.
2. **Push until it breaks.** Raise the car count until consumer lag grows without bound or p99 latency
   passes 5 s. Find which stage saturates (producer CPU, broker, Flink, ClickHouse inserts), fix it, and
   measure again.
3. **100k msg/s is a stretch goal, not a promise.** At that rate, 6 CPUs shared by all four services is
   the likely ceiling. Reporting where it stops, and why, is the point.

The total replay isn't limited by the 1.2M rows: each car cycles through drives, so a 10-minute run at 20k
msg/s sends 12M messages, about 10× the dataset.

## 5. Correctness plan: batch is the ground truth

Each simulated car replays whole real drives. So for every drive a car replays, the expected events
are the batch `events` rows for that drive (the output of `drivelog detect`), shifted to the car's clock.
For each run:
- **Expected:** the batch events for the drives each car replayed, which the producer logs (`car`, `src`,
  time offset).
- **Got:** the ClickHouse `events` table (`FINAL`, deduped).
- Match by car, type, and start time within ±0.5 s. Report the match rate per type.
- Explain every mismatch. Two known differences, stated up front:
  - Batch detection runs per one-minute segment, but the stream is continuous, so an event that crosses a
    segment boundary can be one event in the stream and two (or a cut-off one) in batch.
  - Messages dropped as too late (section 6) are counted, so their effect can be shown.
- **Row counts:** `count()` of `state_10hz FINAL` must equal the number of messages produced, minus
  injected duplicates, plus zero.

## 6. Chaos plan

| Test | How | Expected | Measured by |
|---|---|---|---|
| Kill a Flink TaskManager mid-run | `docker kill tm-2` at minute 3 of a 10-minute 20k/s run | The job restarts from the last checkpoint (every 10 s) and replays from those Kafka offsets. Lag spikes and then drains. | Recovery time from kill to lag back at baseline. Row and event counts in ClickHouse must equal expected after dedupe. |
| Restart Redpanda | `docker restart redpanda` | The producer buffers and retries (idempotent producer, `acks=all`), and Flink reconnects. No gaps. | `seq` gaps per car = 0 and duplicate `seq` = 0 after `FINAL`. |
| 5% duplicates | The producer re-sends 5% of messages, same `seq` | Flink drops a `seq` ≤ the last seen for that car, and ReplacingMergeTree dedupes anything that slips through. | Duplicates that reach detectors = 0. Event count unchanged vs a clean run. |
| 2% late, up to 30 s | The producer holds 2% of messages back 1–30 s | With watermark bound B, messages later than B go to `late_dead_letter`. I'll run B = 2 s and B = 30 s and publish the trade-off: B = 30 s catches nearly all of them but adds ~30 s to event latency. | Late count, event match rate and p99 latency for each B. |
| Producer crash and resume | `kill -9` the producer; it restarts from a checkpoint file of per-car `seq` | It resumes at the next `seq` and overlaps a little, which dedupe removes. | `seq` gaps = 0. |

**Exactly-once, honestly:**
- Flink checkpoints give exactly-once *state* (Kafka offsets plus detector state).
- The ClickHouse sink isn't transactional, so after a restart some rows are written twice.
- Writes are therefore **idempotent**: `state_10hz` is keyed by `(car, seq)`, and `events` by a deterministic
  `event_id = hash(car, type, start et)`, both in ReplacingMergeTree.
- So the end-to-end result is effectively-once, and the chaos counts prove it.

## 7. Metrics to publish

- **Throughput:** sustained msg/s in and rows/s inserted.
- **End-to-end latency, p50 / p99:** ClickHouse insert time (`now64()` default column) minus `pt`, the
  wall-clock produce time. Not `et`, because the simulated clock is compressed.
- **Event latency:** the time from a hard brake's last message to its event row.
- **Consumer lag:** from Redpanda's admin API, sampled every second.
- **Recovery time** after each chaos test.
- **Before/after for every fix:** what saturated, what changed, and the new number.

Everything goes into `reports/streaming.md` with charts, plus the explainer page.

## 8. Live app (later)

A small page showing:
- a fleet list with each car's current speed and its last event;
- a per-car speed trace for the last 60 s;
- a live events feed.

It polls ClickHouse over HTTP every second.

Safety:
- ClickHouse is never exposed directly. A tiny proxy only allows named, parameterised queries.
- The proxy connects as a ClickHouse user with `readonly=1`, `max_execution_time=2`, `max_result_rows=10000`
  and a quota.
- The page labels the cars as simulated replays of real drives.

## 9. docker-compose plan, about 7 GB in all

| Service | Image (all multi-arch, run natively on arm64) | Memory limit | CPU |
|---|---|---|---|
| redpanda | `redpandadata/redpanda` with `--smp 2 --memory 1G --overprovisioned` | 1.5 GB | 2 |
| flink-jobmanager | `flink:1.20-java17` | 1 GB | 0.5 |
| flink-taskmanager ×2 (two, so one can be killed) | `flink:1.20-java17`, 2 slots each | 1.5 GB each | 1.5 each |
| clickhouse | `clickhouse/clickhouse-server` | 2 GB (`max_server_memory_usage` set below it) | 2 |
| producer | runs on the host from `.venv`, outside Docker | — | 1–3 processes |

- The Flink job jar is built in a `maven:3-eclipse-temurin-17` container, so the host needs no Java.
- RocksDB state backend, with checkpoints to a local volume every 10 s.
- One `make` target per scenario (`make stream-20k`, `make chaos-kill-tm`, …) so every number can be
  reproduced.
