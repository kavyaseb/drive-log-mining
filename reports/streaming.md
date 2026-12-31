# Streaming replay: measured results

**The fleet is simulated; the data is real.** Every message is a real 10 Hz row from the comma2k19 drives
(Silver `vehicle_state_10hz`). A "car" is a replay of those real drives in order, starting at its own place
in the drive list, on a fleet clock running 10× real time. Design: [docs/streaming-design.md](../docs/streaming-design.md).

Path: Python replay producer → Redpanda (12 partitions) → Flink (Java, per-car event-time ordering,
dedupe, hard/moderate brake and tailgating detectors) → `events` topic → ClickHouse (Kafka engine →
ReplacingMergeTree). The raw state goes from the topic straight to ClickHouse too.

Laptop: Apple M4, 16 GB. Docker has 8 GB; the stack's limits add up to 7 GB.

## Run 1: 20k msg/s for 10 minutes ([run-20261231-120712](stream/run-20261231-120712.md))

200 simulated cars × 10 Hz × 10× speed-up, so 100 simulated minutes per car, 333 simulated hours in all.

| metric | value |
|---|---|
| messages produced | 12,000,000 (10× the real dataset; each real row replayed by ~10 cars) |
| producer rate | 20,000 msg/s sustained; at worst 22 ms behind schedule |
| ClickHouse insert rate | 20,019 msg/s |
| rows in ClickHouse | 12,000,000 unique = 12,000,000 raw |
| lost / duplicated / sequence gaps | **0 / 0 / 0** |
| state latency, produce → queryable in ClickHouse | p50 300 ms, p99 580 ms, max 1.2 s |
| event latency, closing message → event in ClickHouse | p50 1.16 s, p99 1.97 s |
| peak lag: ClickHouse consumer / Flink source | 15.6k messages (under 1 s of traffic) / 294 messages |
| events vs batch `drivelog detect` | **2,319 of 2,319 matched (100%)**, 0 missing, 0 extra |
| severity on matched events | identical to batch (max difference 0.0) |
| Flink: late messages / duplicates dropped / checkpoints | 0 / 0 / 64 |

| event type | expected (batch) | streamed | matched |
|---|---|---|---|
| hard_brake | 560 | 560 | 560 |
| moderate_brake | 672 | 672 | 672 |
| tailgating | 1,087 | 1,087 | 1,087 |

**How the check works.** Each car replays whole real segments, so its expected events are the batch events
of the segments it replayed. The checker matches car, type, segment and start time (±0.5 s) and leaves
out each car's last, cut-off segment on both sides (3 streamed events this run).

**Where the event latency goes.** An event can only close once the rule allows it: a brake ends after
1 s of normal driving without braking (100 ms of wall time at 10×). After that, Flink emits it only when
the watermark passes, which runs 2 s of fleet time (200 ms wall) behind the newest message, and the
watermark itself updates every 200 ms. Then come the events topic and ClickHouse's 500 ms flush.

**Headroom at 20k/s.** Flink's task managers used about 5–9% CPU and Redpanda about 14%. ClickHouse
was the busiest (16–28% CPU, up to 1.7 of its 2 GB), which makes it the first suspect for the
push-to-breaking-point step.

## What broke while building it

1. **ClickHouse's Kafka engine rejects `DEFAULT` column expressions.** Removed them; a missing JSON field
   gets the type's default anyway.
2. **Jackson version clash in the Flink jar.** `jackson-databind` 2.17 was shaded with an older
   `jackson-core`, which failed at start-up with `NoSuchMethodError`. Fixed by pinning `jackson-core` to the same version.
3. **Flink couldn't write checkpoints.** The Docker volume was owned by root and Flink runs as user
   `flink`. Fixed by having the containers start as root just long enough to `chown` the volume; Flink
   itself still runs as `flink`.
4. **`localhost` resolved to IPv6 first.** Redpanda listens on IPv4, so every connection logged a
   refused IPv6 attempt before falling back. Fixed by advertising and connecting to `127.0.0.1`.
5. **Flink's committed offsets overstated its lag.** They only move at each 10 s checkpoint, so they showed
   ~200k "behind" when it was keeping up. The report now uses the Flink source's own `pendingRecords`.

## Next

Push the car count up until something saturates; then the crash and late/duplicate-data tests; then
cut-in, lane change and swerve.
