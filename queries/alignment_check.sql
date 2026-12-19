-- How stale is the steering sample attached to each speed sample?
-- Should be a few ms. Anything large means a gap or a clock problem.
SELECT round(quantile_cont(steer_age_s, 0.5) * 1000, 2)  AS p50_ms,
       round(quantile_cont(steer_age_s, 0.99) * 1000, 2) AS p99_ms,
       round(max(steer_age_s) * 1000, 2)                 AS max_ms,
       count(*) FILTER (WHERE steering_deg IS NULL)      AS speed_rows_without_steering
FROM vehicle_state;
