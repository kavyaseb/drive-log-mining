package drivelog.stream;

/**
 * Streaming version of detect.py's runs() + merge_runs() + min-duration check, one row at a time.
 *
 * Batch: runs of rows where the condition holds; two runs merge when the gap between them is
 * shorter than `mergeRows`; a merged run counts only if the rows that actually met the condition
 * add up to at least minS. The peak columns cover the whole merged window, gap rows included.
 *
 * Here: an open run keeps stats up to its last true row ("committed") and stats of the gap rows
 * after it ("pending"). A new true row within the merge distance folds the pending rows in. The
 * run closes when a row arrives more than `mergeRows` after the last true row, or at segment end.
 */
public class RunDetector {
    public boolean open;
    public int startIdx, lastTrueIdx, trueCount;
    public long startEt, lastTrueEt;
    public double startT, lastTrueT;
    public Stats committed = new Stats();
    public Stats pending = new Stats();

    public RunDetector() {}

    /** Closed run, or null. */
    public static class Closed {
        public int a, b;   // [a, b) row indexes within the segment
        public int trueCount;
        public long etStart, etEnd;
        public double tStart, tEnd;
        public Stats stats;
    }

    /** Feed one row. Returns a run that this row closed (before this row is added), or null. */
    public Closed step(int idx, boolean cond, Tick tk, double headway, int mergeRows) {
        Closed closed = null;
        if (open && idx - lastTrueIdx > mergeRows) {
            closed = close();
        }
        if (cond) {
            if (open) {
                committed.merge(pending);
                pending.reset();
            } else {
                open = true;
                startIdx = idx;
                startEt = tk.et;
                startT = tk.t;
                trueCount = 0;
                committed.reset();
                pending.reset();
            }
            committed.add(tk, headway);
            lastTrueIdx = idx;
            lastTrueEt = tk.et;
            lastTrueT = tk.t;
            trueCount++;
        } else if (open) {
            pending.add(tk, headway);
        }
        return closed;
    }

    /** Close the open run (segment end or merge distance passed). */
    public Closed close() {
        if (!open) return null;
        Closed c = new Closed();
        c.a = startIdx;
        c.b = lastTrueIdx + 1;
        c.trueCount = trueCount;
        c.etStart = startEt;
        c.etEnd = lastTrueEt + 100;
        c.tStart = startT;
        c.tEnd = lastTrueT + Rules.DT;
        c.stats = committed.copy();
        open = false;
        pending.reset();
        return c;
    }

    /** nan-aware peaks over a window, as detect.py computes them. */
    public static class Stats {
        public double maxSpeed = Double.NaN, minAccel = Double.NaN, maxAbsRate = Double.NaN;
        public double minDist = Double.NaN, minHeadway = Double.NaN;
        public int n;

        public Stats() {}

        void reset() {
            maxSpeed = minAccel = maxAbsRate = minDist = minHeadway = Double.NaN;
            n = 0;
        }

        void add(Tick tk, double headway) {
            maxSpeed = nmax(maxSpeed, tk.v);
            minAccel = nmin(minAccel, tk.a);
            maxAbsRate = nmax(maxAbsRate, Math.abs(tk.str));
            minDist = nmin(minDist, tk.ld);
            minHeadway = nmin(minHeadway, headway);
            n++;
        }

        void merge(Stats o) {
            maxSpeed = nmax(maxSpeed, o.maxSpeed);
            minAccel = nmin(minAccel, o.minAccel);
            maxAbsRate = nmax(maxAbsRate, o.maxAbsRate);
            minDist = nmin(minDist, o.minDist);
            minHeadway = nmin(minHeadway, o.minHeadway);
            n += o.n;
        }

        Stats copy() {
            Stats s = new Stats();
            s.merge(this);
            return s;
        }

        static double nmax(double cur, double x) {
            if (Double.isNaN(x)) return cur;
            return Double.isNaN(cur) ? x : Math.max(cur, x);
        }

        static double nmin(double cur, double x) {
            if (Double.isNaN(x)) return cur;
            return Double.isNaN(cur) ? x : Math.min(cur, x);
        }
    }
}
