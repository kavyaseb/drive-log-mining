package drivelog.stream;

import java.io.Serializable;

/** Thresholds, loaded from the JSON exported from drivelog/detect.py CONFIG, so batch and stream share them. */
public class Rules implements Serializable {
    public double hardAccel, hardMinS, hardMergeS;
    public double modAccel, modMinS, modMergeS;
    public double tgMinMph, tgHeadwayS, tgMinS, tgMergeS;
    public String version;

    public static final double DT = 0.1;
    public static final double MPS_TO_MPH = 2.236936;
}
