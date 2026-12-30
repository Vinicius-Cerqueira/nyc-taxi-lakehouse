-- DuckDB. analysis.midtown supplies one verified set of trips and a calendar
-- of New York dates [start, end). The timestamps are local wall-clock values.
CREATE TEMP TABLE daily AS
WITH events AS (
    SELECT tpep_pickup_datetime AS event_at, PULocationID AS zone, true AS pickup,
           tpep_dropoff_datetime > tpep_pickup_datetime AS positive_duration
    FROM trips
    UNION ALL
    SELECT tpep_dropoff_datetime, DOLocationID, false,
           tpep_dropoff_datetime > tpep_pickup_datetime
    FROM trips
), hourly AS (
    -- Require geographic TLC zones (1..263, excluding 264/265 sentinels) across the fleet before interpreting zero in zone 161.
    SELECT event_at::DATE AS day, hour(event_at) AS hr, positive_only,
           countif(pickup) > 0 AND countif(NOT pickup) > 0 AS covered,
           countif(pickup AND zone = 161) AS pickups,
           countif(NOT pickup AND zone = 161) AS dropoffs
    FROM events CROSS JOIN (VALUES (false), (true)) AS filters(positive_only)
    WHERE zone BETWEEN 1 AND 263 AND (NOT positive_only OR positive_duration)
      AND (hour(event_at) BETWEEN 6 AND 10 OR hour(event_at) BETWEEN 18 AND 22)
    GROUP BY 1, 2, 3
), grid AS (
    SELECT day, scenario, positive_only, start_hour, start_hour + shift_hours + i AS hr
    FROM calendar
    CROSS JOIN (VALUES ('base', 0, false), ('earlier', -1, false),
                       ('later', 1, false), ('positive', 0, true))
        AS scenarios(scenario, shift_hours, positive_only)
    CROSS JOIN (VALUES (7), (19)) AS windows(start_hour)
    CROSS JOIN range(3) AS hours(i)
), totals AS (
    SELECT day, scenario, start_hour,
           CASE WHEN countif(covered) = 3 THEN sum(pickups) END AS pickups,
           CASE WHEN countif(covered) = 3 THEN sum(dropoffs) END AS dropoffs
    FROM grid LEFT JOIN hourly USING (day, hr, positive_only)
    GROUP BY 1, 2, 3
), paired AS (
    SELECT day, scenario,
           max(pickups)  FILTER (start_hour = 7)  AS am_pickups,
           max(dropoffs) FILTER (start_hour = 7)  AS am_dropoffs,
           max(pickups)  FILTER (start_hour = 19) AS pm_pickups,
           max(dropoffs) FILTER (start_hour = 19) AS pm_dropoffs
    FROM totals GROUP BY 1, 2
)
SELECT *, isodow(day) <= 5 AS weekday,
       am_pickups - am_dropoffs AS am, pm_pickups - pm_dropoffs AS pm,
       CASE WHEN am IS NOT NULL AND pm IS NOT NULL THEN am < 0 AND pm > 0 END AS reversal
FROM paired;

-- A missing pair makes the group's result inconclusive. Never shrink the denominator.
CREATE TEMP VIEW summary AS
WITH compared AS (
    SELECT s.*, s.reversal <> b.reversal AS changed
    FROM daily s JOIN daily b ON b.day = s.day AND b.scenario = 'base'
)
SELECT scenario, strftime(day, '%Y-%m') AS month, weekday,
       count(*) AS dates, count(reversal) AS paired,
       CASE WHEN count(reversal) = count(*) THEN countif(reversal) END AS reversals,
       CASE WHEN count(changed) = count(*) THEN countif(changed) END AS changed_dates,
       CASE WHEN count(reversal) = count(*) THEN median(am) END AS median_am,
       CASE WHEN count(reversal) = count(*) THEN median(pm) END AS median_pm
FROM compared
GROUP BY GROUPING SETS ((scenario, weekday), (scenario, month, weekday));

-- Cross-check the base case directly from each timestamp and zone column.
-- Count distinct hours in each direction independently, including outside Midtown.
CREATE TEMP VIEW recount AS
WITH pickups AS (
    SELECT tpep_pickup_datetime::DATE AS day,
           count(DISTINCT hour(tpep_pickup_datetime)) FILTER (morning) AS am_hours,
           count(DISTINCT hour(tpep_pickup_datetime)) FILTER (evening) AS pm_hours,
           count(*) FILTER (morning AND PULocationID = 161) AS am_count,
           count(*) FILTER (evening AND PULocationID = 161) AS pm_count
    FROM (
        SELECT tpep_pickup_datetime, PULocationID,
               tpep_pickup_datetime::TIME >= '07:00' AND tpep_pickup_datetime::TIME < '10:00' AS morning,
               tpep_pickup_datetime::TIME >= '19:00' AND tpep_pickup_datetime::TIME < '22:00' AS evening
        FROM trips WHERE PULocationID BETWEEN 1 AND 263
    )
    GROUP BY 1
), dropoffs AS (
    SELECT tpep_dropoff_datetime::DATE AS day,
           count(DISTINCT hour(tpep_dropoff_datetime)) FILTER (morning) AS am_hours,
           count(DISTINCT hour(tpep_dropoff_datetime)) FILTER (evening) AS pm_hours,
           count(*) FILTER (morning AND DOLocationID = 161) AS am_count,
           count(*) FILTER (evening AND DOLocationID = 161) AS pm_count
    FROM (
        SELECT tpep_dropoff_datetime, DOLocationID,
               tpep_dropoff_datetime::TIME >= '07:00' AND tpep_dropoff_datetime::TIME < '10:00' AS morning,
               tpep_dropoff_datetime::TIME >= '19:00' AND tpep_dropoff_datetime::TIME < '22:00' AS evening
        FROM trips WHERE DOLocationID BETWEEN 1 AND 263
    )
    GROUP BY 1
)
SELECT day,
       CASE WHEN p.am_hours = 3 AND d.am_hours = 3 THEN p.am_count END AS am_pickups,
       CASE WHEN p.am_hours = 3 AND d.am_hours = 3 THEN d.am_count END AS am_dropoffs,
       CASE WHEN p.pm_hours = 3 AND d.pm_hours = 3 THEN p.pm_count END AS pm_pickups,
       CASE WHEN p.pm_hours = 3 AND d.pm_hours = 3 THEN d.pm_count END AS pm_dropoffs
FROM calendar LEFT JOIN pickups p USING (day) LEFT JOIN dropoffs d USING (day);
