-- DuckDB. One row is one record of TLC's high-volume file, and no record is deleted. analysis.uber_lyft sets the
-- variables, fills in the names in braces and runs these blocks.
--
-- The interval is the pickup time minus the request time, in whole seconds, of trips that happened. The file has no
-- request that ended without a pickup, so this is not the wait of everybody who asked for a car.

-- name: zones
-- Yellow Zone is TLC's own name for Manhattan below West 110th and East 96th Street.
CREATE OR REPLACE TEMP TABLE zones AS
SELECT LocationID AS zone_id, Zone AS zone, Borough AS borough,
       CASE WHEN Borough IN ('Unknown', 'N/A') THEN 'Unknown place'
            WHEN service_zone = 'Yellow Zone' THEN 'Central Manhattan'
            ELSE 'Everywhere else' END AS area
FROM read_csv(getvariable('zone_file'), header = true, columns = {
    'LocationID': 'INTEGER', 'Borough': 'VARCHAR', 'Zone': 'VARCHAR', 'service_zone': 'VARCHAR'});

-- name: types
CREATE TYPE service AS ENUM ('Uber', 'Lyft');
CREATE TYPE kind AS ENUM ('missing', 'negative', 'zero', 'positive');
CREATE TYPE day_type AS ENUM ('weekday', 'weekend');
CREATE TYPE hours AS ENUM ('00-06', '06-10', '10-16', '16-20', '20-24');
CREATE TYPE area AS ENUM ('Central Manhattan', 'Everywhere else', 'Unknown place');
-- The borders at 6, 16 and 20 are the ones of the taxi fare: overnight from 20 to 6, and rush hour from 16 to 20.
CREATE MACRO hours_of(clock) AS (CASE WHEN hour(clock) < 6 THEN '00-06' WHEN hour(clock) < 10 THEN '06-10'
    WHEN hour(clock) < 16 THEN '10-16' WHEN hour(clock) < 20 THEN '16-20' WHEN hour(clock) < 24 THEN '20-24' END)::hours;
CREATE MACRO day_type_of(clock) AS (CASE WHEN isodow(clock) < 6 THEN 'weekday' WHEN isodow(clock) >= 6 THEN 'weekend' END)::day_type;

-- name: trips
-- A record without a pickup time has no month, so it stays here as missing. Pickups of other months are counted apart.
CREATE OR REPLACE TEMP TABLE trips AS
WITH source AS (
    SELECT hvfhs_license_num AS license, PULocationID AS zone_id, request_datetime AS requested, pickup_datetime AS pickup,
           on_scene_datetime AS on_scene, 'Y' IN (shared_request_flag, wav_request_flag, access_a_ride_flag) AS special,
           date_diff('second', request_datetime, pickup_datetime) AS seconds
    FROM read_parquet(getvariable('trip_file'))
    WHERE pickup_datetime IS NULL
       OR (pickup_datetime >= getvariable('first_day') AND pickup_datetime < getvariable('next_month'))
)
SELECT (CASE license WHEN 'HV0003' THEN 'Uber' WHEN 'HV0005' THEN 'Lyft' END)::service AS service,
       zone_id::SMALLINT                                                               AS zone_id,
       coalesce(zones.area, 'Unknown place')::area                                     AS area,
       pickup::DATE                                                                    AS pickup_day,
       day_type_of(pickup)                                                             AS day_type,
       hours_of(pickup)                                                                AS hours,
       (isodow(pickup) * 100 + hour(pickup))::SMALLINT                                 AS hour_of_week,
       -- Four blocks of seven days, each with five weekdays and a weekend. The last days of the month are in none.
       (if(day(pickup) <= 28, (day(pickup) - 1) // 7 + 1, NULL))::TINYINT               AS week,
       day_type_of(requested)                                                          AS request_day_type,
       hours_of(requested)                                                             AS request_hours,
       seconds::INTEGER                                                                AS seconds,
       (CASE WHEN seconds IS NULL THEN 'missing' WHEN seconds < 0 THEN 'negative'
             WHEN seconds = 0 THEN 'zero' ELSE 'positive' END)::kind                   AS kind,
       coalesce(seconds >= 0, false)                                                   AS usable,
       coalesce(second(requested) = 0 AND minute(requested) % 5 = 0, false)            AS on_five_minutes,
       coalesce(on_scene < requested, false)                                           AS driver_first,
       coalesce(special, false)                                                        AS special
FROM source LEFT JOIN zones USING (zone_id);

-- name: summary
-- quantile_cont interpolates between the two nearest trips. PySpark's percentile does the same.
SELECT {keys}, count(*)                                           AS records,
       count(*) FILTER (kind = 'missing')                         AS missing,
       count(*) FILTER (kind = 'negative')                        AS negative,
       count(*) FILTER (kind = 'zero')                            AS zero,
       count(*) FILTER (kind = 'positive')                        AS positive,
       count(*) FILTER (usable)                                   AS usable,
       quantile_cont(seconds, 0.5) FILTER (usable)                AS p50_seconds,
       quantile_cont(seconds, 0.9) FILTER (usable)                AS p90_seconds,
       count(*) FILTER (usable AND seconds > getvariable('soon')) AS over_5_min,
       count(*) FILTER (usable AND seconds > getvariable('long')) AS over_10_min
FROM trips
WHERE {condition}
GROUP BY {keys}
ORDER BY {keys};

-- name: rule
-- The percentiles of the city and of its two parts when another rule decides which trips count.
SELECT service, if(grouping(area) = 1, 'New York City', area::VARCHAR) AS area, count(*) AS usable,
       quantile_cont(seconds, 0.5) AS p50_seconds, quantile_cont(seconds, 0.9) AS p90_seconds,
       count(*) FILTER (seconds > getvariable('soon')) AS over_5_min,
       count(*) FILTER (seconds > getvariable('long')) AS over_10_min
FROM trips
WHERE {condition}
GROUP BY GROUPING SETS ((service), (service, area))
ORDER BY service, grouping(area) DESC, area;

-- name: same_mix
-- Every cell weighs the same on both sides, and the percentiles are those of the weighted trips. A mean of the
-- percentiles of each zone would be something else.
WITH by_second AS (
    SELECT service, {cell}, seconds, count(*) AS trips FROM trips WHERE usable AND area <> 'Unknown place' GROUP BY ALL
), cells AS (
    SELECT {cell}, sum(trips) FILTER (service = 'Uber') AS uber, sum(trips) FILTER (service = 'Lyft') AS lyft
    FROM by_second GROUP BY ALL HAVING uber > 0 AND lyft > 0
), weighted AS (
    SELECT service, seconds, sum(trips * ({weight}) / if(service = 'Uber', uber, lyft)) AS weight, sum(trips) AS trips
    FROM by_second JOIN cells USING ({cell}) GROUP BY ALL
), ranked AS (
    SELECT *, sum(weight) OVER (PARTITION BY service ORDER BY seconds) / sum(weight) OVER (PARTITION BY service) AS share
    FROM weighted
)
SELECT service, sum(trips)::BIGINT AS usable, min(seconds) FILTER (share >= 0.5 - 1e-9) AS p50_seconds,
       min(seconds) FILTER (share >= 0.9 - 1e-9) AS p90_seconds
FROM ranked GROUP BY service ORDER BY service;

-- name: weeks
CREATE OR REPLACE TEMP TABLE weeks AS
SELECT service, zone_id, day_type, hours, week, count(*) AS usable, quantile_cont(seconds, 0.5) AS p50_seconds,
       quantile_cont(seconds, 0.9) AS p90_seconds, count(*) FILTER (seconds > getvariable('long')) AS over_10_min
FROM trips
WHERE usable AND week IS NOT NULL AND area <> 'Unknown place'
GROUP BY ALL;

-- name: cells
-- A cell is compared when both services have enough trips there in each of the four weeks.
SELECT mine.service, zone_id, day_type, hours,
       count(*) FILTER (mine.p50_seconds < other.p50_seconds)                         AS weeks_sooner_p50,
       count(*) FILTER (mine.p90_seconds < other.p90_seconds)                         AS weeks_sooner_p90,
       count(*) FILTER (mine.over_10_min >= getvariable('long_share') * mine.usable)  AS weeks_long
FROM weeks AS mine JOIN weeks AS other USING (zone_id, day_type, hours, week)
WHERE mine.service <> other.service
GROUP BY ALL
HAVING count(*) = 4 AND min(least(mine.usable, other.usable)) >= getvariable('week_minimum');

-- name: places
-- Where at least one in five trips of each service took more than ten minutes in each of the four weeks. Ranked by such
-- trips per day of that type, both services together, with one cell per zone.
WITH by_week AS (
    SELECT service, zone_id, {day_type} AS day_type, {hours} AS hours, week, count(*) AS usable,
           count(*) FILTER (seconds > getvariable('long')) AS over_10_min
    FROM trips WHERE ({condition}) AND area <> 'Unknown place' GROUP BY ALL
), recurrent AS (
    SELECT zone_id, day_type, hours FROM by_week WHERE week IS NOT NULL GROUP BY ALL
    HAVING count(*) = 8 AND min(usable) >= getvariable('week_minimum')
       AND min(over_10_min / usable) >= getvariable('long_share')
), calendar AS (
    SELECT day_type_of(day) AS day_type, count(*) AS days
    FROM range(getvariable('first_day'), getvariable('next_month'), INTERVAL 1 DAY) AS t(day) GROUP BY ALL
), ranked AS (
    SELECT zone_id, day_type, hours, sum(usable)::BIGINT AS usable, sum(over_10_min)::BIGINT AS over_10_min,
           any_value(days) AS days, sum(over_10_min) / any_value(days) AS per_day
    FROM by_week JOIN recurrent USING (zone_id, day_type, hours) JOIN calendar USING (day_type) GROUP BY ALL
)
SELECT row_number() OVER (ORDER BY per_day DESC, zone_id) AS rank, zone_id, zone, borough, day_type, hours, usable,
       over_10_min, days, per_day
FROM (SELECT * FROM ranked QUALIFY row_number() OVER (PARTITION BY zone_id ORDER BY per_day DESC, day_type, hours) = 1)
JOIN zones USING (zone_id)
ORDER BY rank LIMIT 3;

-- name: counted_percentiles
-- The same percentiles of the city without quantile_cont: count the trips of each second, and add them up in order.
WITH by_second AS (SELECT service, seconds, count(*) AS trips FROM trips WHERE usable GROUP BY ALL), ranked AS (
    SELECT service, seconds, sum(trips) OVER (PARTITION BY service ORDER BY seconds)
                             / sum(trips) OVER (PARTITION BY service) AS share
    FROM by_second
)
SELECT service, min(seconds) FILTER (share >= 0.5) AS p50_seconds, min(seconds) FILTER (share >= 0.9) AS p90_seconds
FROM ranked GROUP BY service;

-- name: first_place
-- The place that comes first: its long pickups day by day, and where the time goes if on_scene_datetime is the arrival.
-- TLC defines that field for accessible vehicles only, although almost every record has it.
WITH place AS (
    SELECT pickup_datetime::DATE AS day, hvfhs_license_num = 'HV0003' AS uber,
           date_diff('second', request_datetime, pickup_datetime)   AS seconds,
           date_diff('second', request_datetime, on_scene_datetime) AS to_arrival,
           date_diff('second', on_scene_datetime, pickup_datetime)  AS from_arrival
    FROM read_parquet(getvariable('trip_file'))
    WHERE PULocationID = {zone_id} AND day_type_of(pickup_datetime) = '{day_type}' AND hours_of(pickup_datetime) = '{hours}'
      AND pickup_datetime >= getvariable('first_day') AND pickup_datetime < getvariable('next_month')
      AND request_datetime <= pickup_datetime
), days AS (
    SELECT day, count(*) FILTER (seconds > getvariable('long')) AS over_10_min FROM place GROUP BY day
)
SELECT (SELECT min(over_10_min) FROM days)                            AS fewest,
       (SELECT max(over_10_min) FROM days)                            AS most,
       median(to_arrival) FILTER (uber AND to_arrival >= 0)           AS uber_arrival,
       median(to_arrival) FILTER (NOT uber AND to_arrival >= 0)       AS lyft_arrival,
       median(from_arrival) FILTER (uber AND to_arrival >= 0)         AS uber_rest,
       median(from_arrival) FILTER (NOT uber AND to_arrival >= 0)     AS lyft_rest
FROM place;

-- name: negatives
-- What the records with a request after the pickup have in common, next to the others.
SELECT (CASE hvfhs_license_num WHEN 'HV0003' THEN 'Uber' ELSE 'Lyft' END) AS service,
       request_datetime > pickup_datetime                                AS negative,
       count(*)                                                          AS records,
       count(*) FILTER (second(request_datetime) = 0)                    AS on_minute,
       count(*) FILTER (second(request_datetime) = 0 AND minute(request_datetime) % 5 = 0) AS on_five_minutes,
       count(on_scene_datetime)                                          AS with_arrival,
       count(*) FILTER (on_scene_datetime < request_datetime)            AS driver_first,
       count(*) FILTER (DOLocationID IN (1, 132, 138))                   AS to_airport,
       avg(trip_miles)                                                   AS miles
FROM read_parquet(getvariable('trip_file'))
WHERE request_datetime IS NOT NULL
  AND pickup_datetime >= getvariable('first_day') AND pickup_datetime < getvariable('next_month')
GROUP BY ALL ORDER BY service DESC, negative DESC;
