package drivelog.stream;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CarDetectorTest {
    static Rules rules() {
        Rules r = new Rules();
        r.hardAccel = -3.0; r.hardMinS = 0.5; r.hardMergeS = 1.0;
        r.modAccel = -2.5; r.modMinS = 0.5; r.modMergeS = 1.0;
        r.tgMinMph = 30; r.tgHeadwayS = 0.8; r.tgMinS = 3.0; r.tgMergeS = 1.0;
        r.version = "test";
        return r;
    }

    static List<Event> run(double[] accel) {
        CarDetector d = new CarDetector();
        List<Event> out = new ArrayList<>();
        for (int i = 0; i < accel.length; i++) {
            Tick t = new Tick();
            t.car = "c"; t.src = "r"; t.seg = 0; t.seq = i; t.et = i * 100L; t.t = i * 0.1;
            t.v = 20; t.a = accel[i];
            out.addAll(d.process(t, rules()));
        }
        Tick end = new Tick();
        end.end = true; end.car = "c"; end.src = "";
        out.addAll(d.process(end, rules()));
        return out;
    }

    static double[] accel(int n, int[][] hardRuns, double value) {
        double[] a = new double[n];
        for (int[] r : hardRuns) for (int i = r[0]; i < r[1]; i++) a[i] = value;
        return a;
    }

    @Test
    void shortRunIsIgnored() {
        assertEquals(0, run(accel(50, new int[][]{{10, 14}}, -4)).size());  // 0.4 s < 0.5 s
    }

    @Test
    void runsWithinOneSecondMerge() {
        // 3 rows, gap of 9 rows, 3 rows: merged, 6 true rows = 0.6 s, so one hard brake
        List<Event> ev = run(accel(60, new int[][]{{10, 13}, {22, 25}}, -4));
        assertEquals(1, ev.size());
        assertEquals("hard_brake", ev.get(0).event_type);
        assertEquals(1.0, ev.get(0).t_start, 1e-9);
        assertEquals(2.5, ev.get(0).t_end, 1e-9);
    }

    @Test
    void runsTenRowsApartDoNotMerge() {
        assertEquals(0, run(accel(60, new int[][]{{10, 13}, {23, 26}}, -4)).size());
    }

    @Test
    void moderateInsideHardIsNotDoubleCounted() {
        double[] a = accel(60, new int[][]{{10, 20}}, -2.8);
        for (int i = 13; i < 19; i++) a[i] = -3.5;
        List<Event> ev = run(a);
        assertEquals(1, ev.size());
        assertEquals("hard_brake", ev.get(0).event_type);
    }

    @Test
    void segmentChangeClosesRuns() {
        CarDetector d = new CarDetector();
        List<Event> out = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Tick t = new Tick();
            t.car = "c"; t.src = "r"; t.seg = i < 10 ? 0 : 1; t.et = i * 100L; t.t = i * 0.1; t.v = 20;
            t.a = (i >= 4 && i < 10) || (i >= 10 && i < 13) ? -4 : 0;
            out.addAll(d.process(t, rules()));
        }
        assertEquals(1, out.size());   // 0.6 s in segment 0 counts; 0.3 s in segment 1 is never merged with it
        assertEquals(0, out.get(0).seg);
    }
}
