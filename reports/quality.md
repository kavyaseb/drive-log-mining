# Data-quality report

Segments in catalog: **2035**

## Segment status

| status | segments | rows |
|---|---|---|
| ok | 2035 | 130831289 |

## Signals

| signal | segments | rows | width | median Hz | worst gap s | max NaN frac |
|---|---|---|---|---|---|---|
| CAN/radar | 2035 | 34459350 | 7 | 20.04 | 42.70 | 0.29 |
| CAN/speed | 2035 | 6832231 | 1 | 46.41 | 0.08 | 0.00 |
| CAN/steering_angle | 2035 | 11788805 | 1 | 92.00 | 0.06 | 0.00 |
| CAN/wheel_speed | 2035 | 6832231 | 4 | 46.41 | 0.08 | 0.00 |
| GNSS/live_gnss_qcom | 2035 | 60740 | 6 | 0.50 | 16.01 | 0.00 |
| GNSS/live_gnss_ublox | 2035 | 1158425 | 6 | 10.00 | 3.59 | 0.00 |
| GNSS/raw_gnss_qcom | 1761 | 1143994 | 10 | 1.00 | 2.00 | 0.30 |
| GNSS/raw_gnss_ublox | 2035 | 18176328 | 10 | 10.00 | 5.50 | 0.15 |
| IMU/accelerometer | 2035 | 12323828 | 3 | 100.21 | 0.05 | 0.00 |
| IMU/gyro | 2035 | 11932268 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/gyro_bias | 2035 | 11888715 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/gyro_uncalibrated | 2035 | 11888715 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/magnetometer | 1962 | 1172829 | 3 | 10.01 | 0.15 | 0.00 |
| IMU/magnetometer_uncalibrated | 1962 | 1172830 | 3 | 10.01 | 0.15 | 0.00 |

## Signals missing from some segments

| signal | segments missing it |
|---|---|
| GNSS/raw_gnss_qcom | 274 |
| IMU/magnetometer | 73 |
| IMU/magnetometer_uncalibrated | 73 |

## Quarantine

_none_

## Gaps longer than 5 sample periods

| segment | signal | gap s |
|---|---|---|
| b0c9d2329ad1606b|2018-09-21--23-18-39/10 | CAN/radar | 42.70 |
| b0c9d2329ad1606b|2018-09-21--23-18-39/11 | CAN/radar | 28.30 |
| b0c9d2329ad1606b|2018-07-27--06-50-48/11 | CAN/radar | 16.99 |
| b0c9d2329ad1606b|2018-09-23--23-24-40/5 | CAN/radar | 16.05 |
| b0c9d2329ad1606b|2018-09-13--22-01-21/14 | GNSS/live_gnss_qcom | 16.01 |
| 99c94dc769b5d96e|2018-07-11--18-22-01/16 | GNSS/live_gnss_qcom | 13.00 |
| b0c9d2329ad1606b|2018-08-02--16-41-38/10 | GNSS/live_gnss_qcom | 13.00 |
| b0c9d2329ad1606b|2018-08-06--10-04-53/36 | GNSS/live_gnss_qcom | 13.00 |
| b0c9d2329ad1606b|2018-08-01--21-13-49/13 | CAN/radar | 12.95 |
| b0c9d2329ad1606b|2018-09-23--23-24-40/11 | CAN/radar | 12.45 |
| b0c9d2329ad1606b|2018-07-30--13-03-07/22 | GNSS/live_gnss_qcom | 12.02 |
| b0c9d2329ad1606b|2018-08-06--10-04-53/35 | GNSS/live_gnss_qcom | 11.99 |
| b0c9d2329ad1606b|2018-09-21--23-18-39/3 | CAN/radar | 11.90 |
| b0c9d2329ad1606b|2018-10-19--22-01-05/7 | CAN/radar | 11.75 |
| 99c94dc769b5d96e|2018-09-12--22-04-39/10 | GNSS/live_gnss_qcom | 11.02 |
| b0c9d2329ad1606b|2018-08-06--10-04-53/33 | GNSS/live_gnss_qcom | 11.02 |
| b0c9d2329ad1606b|2018-08-14--20-41-07/16 | CAN/radar | 10.80 |
| b0c9d2329ad1606b|2018-10-05--20-16-56/7 | GNSS/live_gnss_qcom | 10.01 |
| b0c9d2329ad1606b|2018-08-06--10-04-53/34 | GNSS/live_gnss_qcom | 10.00 |
| b0c9d2329ad1606b|2018-08-17--12-07-08/27 | CAN/radar | 10.00 |
