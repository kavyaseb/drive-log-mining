package drivelog.stream;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Per-car event-time ordering, dedupe and detection.
 *
 * Each message is buffered under its event time and an event-time timer is set for it. Timers
 * fire in event-time order once the watermark passes, so the detectors see rows in order even if
 * the broker delivered them out of order. A message whose event time is already behind the
 * watermark is late: it goes to the late side output and is counted, never silently dropped.
 * A message whose event time was already buffered or processed is a duplicate and is dropped.
 */
public class DetectFn extends KeyedProcessFunction<String, Tick, Event> {
    public static final OutputTag<Tick> LATE = new OutputTag<Tick>("late") {};

    private final Rules rules;
    private transient ValueState<CarDetector> det;
    private transient MapState<Long, Tick> buffer;
    private transient Counter dupes, late, processed;

    public DetectFn(Rules rules) {
        this.rules = rules;
    }

    @Override
    public void open(Configuration parameters) {
        det = getRuntimeContext().getState(new ValueStateDescriptor<>("det", TypeInformation.of(CarDetector.class)));
        buffer = getRuntimeContext().getMapState(new MapStateDescriptor<>("buf", TypeInformation.of(Long.class), TypeInformation.of(Tick.class)));
        dupes = getRuntimeContext().getMetricGroup().counter("duplicates_dropped");
        late = getRuntimeContext().getMetricGroup().counter("late_messages");
        processed = getRuntimeContext().getMetricGroup().counter("ticks_processed");
    }

    @Override
    public void processElement(Tick tk, Context ctx, Collector<Event> out) throws Exception {
        CarDetector d = det.value();
        long wm = ctx.timerService().currentWatermark();
        if (d != null && tk.et <= d.lastEt) {      // already processed this time: a duplicate
            dupes.inc();
            return;
        }
        if (tk.et <= wm) {                         // behind the watermark and not seen before: late
            late.inc();
            ctx.output(LATE, tk);
            return;
        }
        if (buffer.contains(tk.et)) {             // a duplicate still waiting in the buffer
            dupes.inc();
            return;
        }
        buffer.put(tk.et, tk);
        ctx.timerService().registerEventTimeTimer(tk.et);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Event> out) throws Exception {
        Tick tk = buffer.get(ts);
        if (tk == null) return;
        buffer.remove(ts);
        CarDetector d = det.value();
        if (d == null) d = new CarDetector();
        for (Event e : d.process(tk, rules)) out.collect(e);
        if (!tk.end) processed.inc();
        det.update(d);
    }
}
