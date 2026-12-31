package drivelog.stream;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;

/**
 * All detectors for one car. Rows must arrive in event-time order (DetectFn guarantees it).
 * Detection is per real one-minute segment, as in batch: a change of (src, seg) closes every
 * open run, so a simulated car that jumps to another drive never joins two unrelated drives.
 */
public class CarDetector {
    public String car;
    public String src;
    public int seg = -1;
    public int idx;            // row index within the current segment
    public long lastEt = Long.MIN_VALUE;
    public RunDetector hard = new RunDetector();
    public RunDetector moderate = new RunDetector();
    public RunDetector tailgate = new RunDetector();
    public ArrayList<int[]> hardRuns = new ArrayList<>();  // emitted hard brakes in this segment, [a, b)

    public CarDetector() {}

    public List<Event> process(Tick tk, Rules r) {
        List<Event> out = new ArrayList<>();
        if (tk.end) {
            flush(out, r, tk.pt);
            return out;
        }
        if (!tk.src.equals(src) || tk.seg != seg) {
            flush(out, r, tk.pt);
            src = tk.src;
            seg = tk.seg;
            idx = 0;
            hardRuns.clear();
        }
        car = tk.car;
        double headway = tk.v > 1.0 ? tk.ld / tk.v : Double.NaN;
        boolean isHard = tk.a < r.hardAccel;
        boolean isMod = tk.a < r.modAccel;
        boolean isClose = headway < r.tgHeadwayS && tk.v * Rules.MPS_TO_MPH > r.tgMinMph;

        // hard first, so a moderate run closing on the same row can see it
        emitBrake(hard.step(idx, isHard, tk, headway, rows(r.hardMergeS)), "hard_brake", r, tk.pt, out);
        emitBrake(moderate.step(idx, isMod, tk, headway, rows(r.modMergeS)), "moderate_brake", r, tk.pt, out);
        emitTailgate(tailgate.step(idx, isClose, tk, headway, rows(r.tgMergeS)), r, tk.pt, out);
        idx++;
        lastEt = tk.et;
        return out;
    }

    private void flush(List<Event> out, Rules r, long pt) {
        emitBrake(hard.close(), "hard_brake", r, pt, out);
        emitBrake(moderate.close(), "moderate_brake", r, pt, out);
        emitTailgate(tailgate.close(), r, pt, out);
    }

    private static int rows(double s) {
        return (int) Math.round(s / Rules.DT);
    }

    private void emitBrake(RunDetector.Closed c, String kind, Rules r, long pt, List<Event> out) {
        if (c == null) return;
        boolean hardKind = kind.equals("hard_brake");
        double minS = hardKind ? r.hardMinS : r.modMinS;
        if (c.trueCount * Rules.DT < minS - 1e-9) return;
        if (hardKind) {
            hardRuns.add(new int[]{c.a, c.b});
        } else {
            for (int[] h : hardRuns) {
                if (c.a < h[1] && h[0] < c.b) return;  // already reported as a hard brake
            }
        }
        out.add(event(kind, c, -c.stats.minAccel, r, pt));
    }

    private void emitTailgate(RunDetector.Closed c, Rules r, long pt, List<Event> out) {
        if (c == null) return;
        if (c.trueCount * Rules.DT < r.tgMinS - 1e-9) return;
        out.add(event("tailgating", c, 1.0 / Math.max(c.stats.minHeadway, 1e-3), r, pt));
    }

    private Event event(String kind, RunDetector.Closed c, double severity, Rules r, long pt) {
        Event e = new Event();
        e.car = car;
        e.event_type = kind;
        e.src = src;
        e.seg = seg;
        e.t_start = round(c.tStart, 2);
        e.t_end = round(c.tEnd, 2);
        e.duration_s = round(c.tEnd - c.tStart, 2);
        e.et_start = c.etStart;
        e.et_end = c.etEnd;
        e.severity = round(severity, 3);
        e.speed_mph = nan(c.stats.maxSpeed * Rules.MPS_TO_MPH);
        e.min_accel = nan(c.stats.minAccel);
        e.max_steer_rate = nan(c.stats.maxAbsRate);
        e.min_lead_dist = nan(c.stats.minDist);
        e.min_headway_s = nan(c.stats.minHeadway);
        e.close_pt = pt;
        e.emit_ms = System.currentTimeMillis();
        e.detector_version = r.version;
        e.event_id = id(car + "/" + kind + "/" + c.etStart);
        return e;
    }

    private static Double nan(double x) {
        return Double.isNaN(x) || Double.isInfinite(x) ? null : x;
    }

    private static double round(double x, int d) {
        double m = Math.pow(10, d);
        return Math.round(x * m) / m;
    }

    static String id(String s) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-1").digest(s.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 8; i++) sb.append(String.format("%02x", h[i]));
            return sb.toString();
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }
}
