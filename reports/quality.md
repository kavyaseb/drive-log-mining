# Data-quality report

Segments in catalog: **170**

## Segment status

| status | segments | rows |
|---|---|---|
| ok | 170 | 10730694 |

## Signals

| signal | segments | rows | width | median Hz | worst gap s | max NaN frac |
|---|---|---|---|---|---|---|
| CAN/radar | 170 | 2724102 | 7 | 20.04 | 6.20 | 0.29 |
| CAN/speed | 170 | 606942 | 1 | 48.10 | 0.08 | 0.00 |
| CAN/steering_angle | 170 | 966794 | 1 | 91.65 | 0.06 | 0.00 |
| CAN/wheel_speed | 170 | 606942 | 4 | 48.10 | 0.08 | 0.00 |
| GNSS/live_gnss_qcom | 170 | 5037 | 6 | 0.50 | 16.01 | 0.00 |
| GNSS/live_gnss_ublox | 170 | 96755 | 6 | 9.99 | 3.59 | 0.00 |
| GNSS/raw_gnss_qcom | 148 | 94930 | 10 | 1.00 | 2.00 | 0.30 |
| GNSS/raw_gnss_ublox | 170 | 1521542 | 10 | 10.00 | 5.50 | 0.13 |
| IMU/accelerometer | 170 | 1036711 | 3 | 100.21 | 0.05 | 0.00 |
| IMU/gyro | 170 | 966366 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/gyro_bias | 170 | 958546 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/gyro_uncalibrated | 170 | 958546 | 3 | 100.21 | 0.10 | 0.00 |
| IMU/magnetometer | 157 | 93741 | 3 | 10.01 | 0.15 | 0.00 |
| IMU/magnetometer_uncalibrated | 157 | 93740 | 3 | 10.01 | 0.15 | 0.00 |

## Signals missing from some segments

| signal | segments missing it |
|---|---|
| GNSS/raw_gnss_qcom | 22 |
| IMU/magnetometer | 13 |
| IMU/magnetometer_uncalibrated | 13 |

## Quarantine

_none_

## Gaps longer than 5 sample periods

| segment | signal | gap s |
|---|---|---|
| b0c9d2329ad1606b|2018-09-13--22-01-21/14 | GNSS/live_gnss_qcom | 16.01 |
| 99c94dc769b5d96e|2018-09-12--22-04-39/10 | GNSS/live_gnss_qcom | 11.02 |
| b0c9d2329ad1606b|2018-10-05--20-16-56/7 | GNSS/live_gnss_qcom | 10.01 |
| b0c9d2329ad1606b|2018-10-05--22-20-31/7 | CAN/radar | 6.20 |
| 99c94dc769b5d96e|2018-09-12--22-04-39/10 | GNSS/raw_gnss_ublox | 5.50 |
| b0c9d2329ad1606b|2018-09-13--22-01-21/14 | CAN/radar | 4.15 |
| b0c9d2329ad1606b|2018-09-23--23-24-40/2 | CAN/radar | 3.85 |
| b0c9d2329ad1606b|2018-10-09--14-06-32/5 | CAN/radar | 3.70 |
| 99c94dc769b5d96e|2018-11-15--01-02-09/0 | GNSS/live_gnss_ublox | 3.59 |
| b0c9d2329ad1606b|2018-07-30--13-44-30/7 | CAN/radar | 2.65 |
| b0c9d2329ad1606b|2018-10-05--21-20-29/6 | GNSS/raw_gnss_ublox | 1.50 |
| b0c9d2329ad1606b|2018-11-11--13-08-44/9 | CAN/radar | 1.30 |
| b0c9d2329ad1606b|2018-09-21--23-18-39/0 | CAN/radar | 0.90 |
| b0c9d2329ad1606b|2018-10-05--20-16-56/7 | CAN/radar | 0.75 |
| b0c9d2329ad1606b|2018-11-03--15-33-09/4 | CAN/radar | 0.75 |
| 99c94dc769b5d96e|2018-06-12--18-52-46/0 | GNSS/live_gnss_ublox | 0.62 |
| b0c9d2329ad1606b|2018-11-03--15-05-15/5 | CAN/radar | 0.30 |
| 99c94dc769b5d96e|2018-11-12--23-26-14/5 | CAN/steering_angle | 0.06 |
