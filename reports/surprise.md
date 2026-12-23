# Surprise ranking (isolation forest) vs the rules

106,381 one-second windows scored (moving > 5 mph), one model per vehicle: honda_civic 85,753, toyota_rav4 20,628. 3% of all seconds are within 1 s of a rule event.

## Do the most surprising seconds overlap rule events?

Precision@k here means: of the k most surprising seconds, the share within 1 s of any rule event. It is agreement with the rules, not correctness: neither side has been checked by a human yet.

| seconds | overlap a rule event |
|---|---|
| top 20 | 20% |
| top 50 | 16% |
| top 100 | 18% |


## How many rule events reach the top 1% (1064 seconds, percentile ≥ 99.00)?

| rule | events in top 1% | share |
|---|---|---|
| cut_in | 1 of 48 | 2% |
| hard_brake | 38 of 57 | 67% |
| lane_change | 5 of 130 | 4% |
| moderate_brake | 31 of 68 | 46% |
| swerve | 12 of 92 | 13% |
| tailgating | 3 of 110 | 3% |
| all | 90 of 505 | 18% |


## Most surprising seconds that no rule flagged

One per 10 s of a segment. top_feature is the feature furthest from that car's median, in IQRs: a hint at why the model found it unusual, not a cause.

| segment | car | t | pct | top feature | mph | min accel | max jerk | steer rate | yaw | lat accel | min headway |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2018-10-25--20-02-58/33 | honda_civic | 422486.0 | 100.00 | steer_rate_max | 11 | 1.87 | 1.4 | 195 | 43.1 | 3.92 | 5.24 |
| 2018-11-03--15-33-09/4 | toyota_rav4 | 18069.3 | 100.00 | yaw_max | 10 | 1.08 | 1.5 | 93 | 28.7 | 2.47 | 2.90 |
| 2018-08-03--14-04-02/24 | honda_civic | 48816.5 | 100.00 | steer_rate_max | 13 | 0.92 | 3.6 | 279 | 54.9 | 4.88 | 1.97 |
| 2018-08-03--14-04-02/22 | honda_civic | 48716.5 | 99.99 | steer_rate_max | 13 | 1.64 | 2.8 | 204 | 34.7 | 3.71 | 2.34 |
| 2018-05-02--19-07-03/5 | honda_civic | 57354.1 | 99.99 | steer_rate_max | 7 | 1.51 | 3.6 | 163 | 26.3 | 2.09 | 5.37 |
| 2018-10-28--11-13-03/3 | honda_civic | 648074.3 | 99.99 | steer_rate_max | 16 | 1.92 | 1.0 | 132 | 26.1 | 2.89 | 6.00 |
| 2018-06-21--18-27-56/6 | honda_civic | 294147.2 | 99.99 | steer_rate_max | 14 | 1.51 | 1.0 | 281 | 49.9 | 4.60 | 1.63 |
| 2018-08-01--14-42-27/2 | honda_civic | 828.0 | 99.99 | steer_rate_max | 12 | 2.26 | 2.2 | 187 | 20.4 | 2.38 | 1.50 |
| 2018-08-17--09-18-11/53 | honda_civic | 647444.4 | 99.98 | steer_rate_max | 13 | 1.24 | 1.9 | 268 | 29.6 | 2.61 | 2.36 |
| 2018-08-17--14-17-47/12 | toyota_rav4 | 77058.6 | 99.98 | steer_rate_max | 18 | 0.87 | 0.8 | 114 | 27.0 | 3.67 | 1.22 |
