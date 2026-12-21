# Surprise ranking (isolation forest) vs the rules

8,486 one-second windows scored (moving > 5 mph), one model per vehicle: honda_civic 5,737, toyota_rav4 2,749. 4% of all seconds are within 1 s of a rule event.

## Do the most surprising seconds overlap rule events?

Precision@k here means: of the k most surprising seconds, the share within 1 s of any rule event. It is agreement with the rules, not correctness: neither side has been checked by a human yet.

| seconds | overlap a rule event |
|---|---|
| top 20 | 30% |
| top 50 | 26% |
| top 100 | 18% |


## How many rule events reach the top 1% (85 seconds, percentile ≥ 99.02)?

| rule | events in top 1% | share |
|---|---|---|
| cut_in | 0 of 3 | 0% |
| hard_brake | 2 of 4 | 50% |
| lane_change | 0 of 11 | 0% |
| moderate_brake | 2 of 6 | 33% |
| swerve | 3 of 14 | 21% |
| tailgating | 0 of 11 | 0% |
| all | 7 of 49 | 14% |


## Most surprising seconds that no rule flagged

One per 10 s of a segment. top_feature is the feature furthest from that car's median, in IQRs: a hint at why the model found it unusual, not a cause.

| segment | car | t | pct | top feature | mph | min accel | max jerk | steer rate | yaw | lat accel | min headway |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2018-09-03--15-07-21/6 | honda_civic | 1232289.7 | 100.00 | steer_rate_max | 16 | -1.85 | 3.4 | 177 | 22.6 | 2.60 | 4.02 |
| 2018-11-03--15-33-09/4 | toyota_rav4 | 18070.3 | 100.00 | steer_rate_max | 14 | 1.51 | 1.1 | 153 | 27.0 | 2.73 | 2.07 |
| 2018-09-19--14-14-47/1 | honda_civic | 1296.4 | 99.93 | steer_rate_max | 15 | 1.13 | 1.4 | 198 | 22.8 | 2.39 | 4.81 |
| 2018-11-03--15-05-15/5 | toyota_rav4 | 16444.5 | 99.93 | yaw_max | 16 | -1.47 | 3.3 | 116 | 26.0 | 3.12 | 3.97 |
| 2018-07-12--16-42-23/9 | honda_civic | 360930.1 | 99.88 | closing_max | 28 | 1.95 | 1.5 | 23 | 10.1 | 2.37 | 2.54 |
| 2018-06-12--18-52-46/0 | honda_civic | 45.9 | 99.83 | accel_max | 19 | 3.38 | 3.0 | 16 | 3.0 | 0.40 | 6.00 |
| 2018-07-12--18-23-15/13 | honda_civic | 367218.7 | 99.79 | closing_max | 78 | 0.29 | 3.2 | 17 | 3.0 | 1.79 | 5.43 |
| 2018-09-23--23-24-40/2 | toyota_rav4 | 974.4 | 99.78 | closing_max | 34 | 0.73 | 3.2 | 19 | 11.8 | 3.04 | 2.01 |
| 2018-10-06--10-19-44/5 | honda_civic | 936150.1 | 99.76 | steer_rate_max | 13 | -1.69 | 1.9 | 120 | 15.7 | 1.53 | 2.87 |
| 2018-08-03--10-35-16/14 | toyota_rav4 | 2210.7 | 99.75 | steer_rate_max | 7 | 0.37 | 4.6 | 136 | 9.1 | 0.59 | 2.74 |
