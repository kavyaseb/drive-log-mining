package drivelog.stream;

/** A detected event, in the same columns as the batch Gold `events` table plus the stream's own. */
public class Event {
    public String event_id;
    public String car;
    public String event_type;
    public String src;
    public int seg;
    public double t_start;
    public double t_end;
    public double duration_s;
    public long et_start;
    public long et_end;
    public double severity;
    public Double speed_mph;
    public Double min_accel;
    public Double max_steer_rate;
    public Double min_lead_dist;
    public Double min_headway_s;
    public long close_pt;   // produce time of the message that let the detector close the event
    public long emit_ms;    // wall clock when Flink emitted it
    public String detector_version;

    public Event() {}
}
