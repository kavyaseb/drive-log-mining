-- Phase 1 "done" query: every second of driving above 60 mph with |steering| > 5 deg.
SELECT route_id, segment_num, floor(t)::BIGINT AS second,
       round(avg(speed_mph), 1)        AS avg_mph,
       round(max(abs(steering_deg)), 1) AS max_abs_steer_deg
FROM vehicle_state
WHERE speed_mph > 60 AND abs(steering_deg) > 5
GROUP BY ALL
ORDER BY route_id, segment_num, second;
