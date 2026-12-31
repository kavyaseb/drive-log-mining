package drivelog.stream;

/** One 10 Hz message from the replay producer. Missing signals are NaN. */
public class Tick {
    public String car;
    public long seq;
    public long et;      // event time: the simulated fleet clock, ms
    public long pt;      // wall-clock time the producer sent it, ms (for latency)
    public String src;   // real drive (route_id) this row was recorded in
    public int seg;      // real one-minute segment
    public double t;     // real time offset in the drive, s
    public double v = Double.NaN;    // speed, m/s
    public double a = Double.NaN;    // longitudinal acceleration, m/s^2
    public double str = Double.NaN;  // steering rate, deg/s
    public double ld = Double.NaN;   // distance to the car ahead, m
    public boolean end;  // end-of-replay marker for this car: flush, carries no data

    public Tick() {}
}
