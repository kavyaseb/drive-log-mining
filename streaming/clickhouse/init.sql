-- Tables for the streaming replay. The cars are simulated: real comma2k19 rows replayed as a fleet.

CREATE DATABASE IF NOT EXISTS drivelog;

-- Raw 10 Hz state, read straight from the vehicle_state topic.
CREATE TABLE drivelog.kafka_vehicle_state
(
    car String, seq UInt64, et Int64, pt Int64, end UInt8,
    src String, seg UInt16, t Float64,
    v Nullable(Float64), a Nullable(Float64), ax Nullable(Float64), ay Nullable(Float64),
    st Nullable(Float64), str Nullable(Float64), yaw Nullable(Float64),
    ld Nullable(Float64), lv Nullable(Float64), lt Nullable(Float64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'vehicle_state',
         kafka_group_name = 'clickhouse-vehicle-state', kafka_format = 'JSONEachRow',
         kafka_num_consumers = 2, kafka_thread_per_consumer = 1,
         kafka_max_block_size = 65536, kafka_flush_interval_ms = 500,
         kafka_skip_broken_messages = 0;

-- (car, seq) is the dedupe key: a re-sent message replaces itself when parts merge, and FINAL
-- collapses any duplicates not merged yet.
CREATE TABLE drivelog.vehicle_state
(
    car LowCardinality(String), seq UInt64,
    et DateTime64(3), pt DateTime64(3), ingest DateTime64(3),
    src LowCardinality(String), seg UInt16, t Float64,
    v Nullable(Float32), a Nullable(Float32), ax Nullable(Float32), ay Nullable(Float32),
    st Nullable(Float32), str Nullable(Float32), yaw Nullable(Float32),
    ld Nullable(Float32), lv Nullable(Float32), lt Nullable(Float32)
)
ENGINE = ReplacingMergeTree
ORDER BY (car, seq);

CREATE MATERIALIZED VIEW drivelog.mv_vehicle_state TO drivelog.vehicle_state AS
SELECT car, seq, fromUnixTimestamp64Milli(et) AS et, fromUnixTimestamp64Milli(pt) AS pt, now64(3) AS ingest,
       src, seg, t, v, a, ax, ay, st, str, yaw, ld, lv, lt
FROM drivelog.kafka_vehicle_state
WHERE end = 0;

-- Per-car, per-minute rollup of the fleet clock. uniqExact(seq) counts each message once even if
-- a duplicate got in; the speed figures can be nudged by duplicates until the base table merges.
CREATE TABLE drivelog.state_1m
(
    car LowCardinality(String), minute DateTime,
    ticks AggregateFunction(uniqExact, UInt64),
    mean_speed AggregateFunction(avg, Nullable(Float32)),
    max_speed AggregateFunction(max, Nullable(Float32)),
    min_accel AggregateFunction(min, Nullable(Float32))
)
ENGINE = AggregatingMergeTree
ORDER BY (car, minute);

CREATE MATERIALIZED VIEW drivelog.mv_state_1m TO drivelog.state_1m AS
SELECT car, toStartOfMinute(et) AS minute, uniqExactState(seq) AS ticks,
       avgState(v) AS mean_speed, maxState(v) AS max_speed, minState(a) AS min_accel
FROM drivelog.vehicle_state
GROUP BY car, minute;

-- Events from the Flink job.
CREATE TABLE drivelog.kafka_events
(
    event_id String, car String, event_type String, src String, seg UInt16,
    t_start Float64, t_end Float64, duration_s Float64, et_start Int64, et_end Int64,
    severity Float64, speed_mph Nullable(Float64), min_accel Nullable(Float64),
    max_steer_rate Nullable(Float64), min_lead_dist Nullable(Float64), min_headway_s Nullable(Float64),
    close_pt Int64, emit_ms Int64, detector_version String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092', kafka_topic_list = 'events',
         kafka_group_name = 'clickhouse-events', kafka_format = 'JSONEachRow',
         kafka_flush_interval_ms = 500;

CREATE TABLE drivelog.events
(
    event_id String, car LowCardinality(String), event_type LowCardinality(String),
    src LowCardinality(String), seg UInt16, t_start Float64, t_end Float64, duration_s Float64,
    et_start DateTime64(3), et_end DateTime64(3), severity Float64,
    speed_mph Nullable(Float64), min_accel Nullable(Float64), max_steer_rate Nullable(Float64),
    min_lead_dist Nullable(Float64), min_headway_s Nullable(Float64),
    close_pt DateTime64(3), emit DateTime64(3), ingest DateTime64(3), detector_version String
)
ENGINE = ReplacingMergeTree
ORDER BY event_id;

CREATE MATERIALIZED VIEW drivelog.mv_events TO drivelog.events AS
SELECT event_id, car, event_type, src, seg, t_start, t_end, duration_s,
       fromUnixTimestamp64Milli(et_start) AS et_start, fromUnixTimestamp64Milli(et_end) AS et_end, severity,
       speed_mph, min_accel, max_steer_rate, min_lead_dist, min_headway_s,
       fromUnixTimestamp64Milli(close_pt) AS close_pt, fromUnixTimestamp64Milli(emit_ms) AS emit,
       now64(3) AS ingest, detector_version
FROM drivelog.kafka_events;
