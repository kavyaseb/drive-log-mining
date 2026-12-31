package drivelog.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.io.File;
import java.time.Duration;

/**
 * vehicle_state (Redpanda) -> per-car ordering, dedupe and detectors -> events (Redpanda) -> ClickHouse.
 *
 * Args: --config /jobs/config.json --bootstrap redpanda:9092 --late-ms 2000 --checkpoint-ms 10000
 */
public class DetectorJob {
    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        Rules rules = loadRules(p.get("config", "/jobs/config.json"));
        String bootstrap = p.get("bootstrap", "redpanda:9092");
        long lateMs = p.getLong("late-ms", 2000);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(p.getLong("checkpoint-ms", 10000), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2000);

        KafkaSource<Tick> source = KafkaSource.<Tick>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(p.get("in", "vehicle_state"))
                .setGroupId(p.get("group", "flink-detector"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new TickDeserializer())
                .setProperty("fetch.min.bytes", "65536")
                .build();

        WatermarkStrategy<Tick> wms = WatermarkStrategy.<Tick>forBoundedOutOfOrderness(Duration.ofMillis(lateMs))
                .withTimestampAssigner((tk, ts) -> tk.et)
                .withIdleness(Duration.ofSeconds(5));

        SingleOutputStreamOperator<Event> events = env.fromSource(source, wms, "vehicle_state")
                .keyBy(tk -> tk.car)
                .process(new DetectFn(rules))
                .name("detect");

        events.sinkTo(jsonSink(bootstrap, p.get("out", "events"))).name("events");
        events.getSideOutput(DetectFn.LATE).sinkTo(jsonSink(bootstrap, "late_dead_letter")).name("late");

        env.execute("drivelog-detect");
    }

    static Rules loadRules(String path) throws Exception {
        JsonNode c = new ObjectMapper().readTree(new File(path));
        Rules r = new Rules();
        r.version = c.get("version").asText();
        JsonNode hb = c.get("config").get("hard_brake"), mb = c.get("config").get("moderate_brake"), tg = c.get("config").get("tailgating");
        r.hardAccel = hb.get("accel").asDouble();
        r.hardMinS = hb.get("min_s").asDouble();
        r.hardMergeS = hb.get("merge_s").asDouble();
        r.modAccel = mb.get("accel").asDouble();
        r.modMinS = mb.get("min_s").asDouble();
        r.modMergeS = mb.get("merge_s").asDouble();
        r.tgMinMph = tg.get("min_mph").asDouble();
        r.tgHeadwayS = tg.get("headway_s").asDouble();
        r.tgMinS = tg.get("min_s").asDouble();
        r.tgMergeS = tg.get("merge_s").asDouble();
        return r;
    }

    static <T> KafkaSink<T> jsonSink(String bootstrap, String topic) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new JsonSer<T>())
                        .build())
                // At-least-once: ClickHouse dedupes on event_id, so a replay after a restart is harmless
                // and events show up without waiting for a checkpoint to commit a transaction.
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("linger.ms", "50")
                .setProperty("compression.type", "zstd")
                .build();
    }

    static class JsonSer<T> implements SerializationSchema<T> {
        private transient ObjectMapper om;

        @Override
        public byte[] serialize(T x) {
            if (om == null) om = new ObjectMapper();
            try {
                return om.writeValueAsBytes(x);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    static class TickDeserializer implements KafkaRecordDeserializationSchema<Tick> {
        private transient ObjectMapper om;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<Tick> out) throws java.io.IOException {
            if (om == null) om = new ObjectMapper();
            JsonNode n = om.readTree(rec.value());
            Tick t = new Tick();
            t.car = n.get("car").asText();
            t.seq = n.get("seq").asLong();
            t.et = n.get("et").asLong();
            t.pt = n.get("pt").asLong();
            JsonNode end = n.get("end");
            if (end != null && end.asBoolean()) {
                t.end = true;
                t.src = "";
                out.collect(t);
                return;
            }
            t.src = n.get("src").asText();
            t.seg = n.get("seg").asInt();
            t.t = n.get("t").asDouble();
            t.v = num(n, "v");
            t.a = num(n, "a");
            t.str = num(n, "str");
            t.ld = num(n, "ld");
            out.collect(t);
        }

        private static double num(JsonNode n, String k) {
            JsonNode x = n.get(k);
            return x == null || x.isNull() ? Double.NaN : x.asDouble();
        }

        @Override
        public TypeInformation<Tick> getProducedType() {
            return TypeInformation.of(Tick.class);
        }
    }
}
