-- DuckDB. analysis.app_trips points the trips view at pinned public files and runs one block at a time.
-- A row is one trip record. It counts in the month named by its file. Nothing is deduplicated.

-- name: months
-- payment_type 0 is Flex Fare: a price agreed before the trip. A missing payment type is not Flex Fare.
-- A contradiction is a trip whose passenger count is missing for any other reason.
CREATE TEMP TABLE IF NOT EXISTS months (
    month           VARCHAR,
    trips           BIGINT,
    flex_fare       BIGINT,
    others          BIGINT,
    with_passengers BIGINT,
    contradictions  BIGINT
);
INSERT INTO months
SELECT regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1),
       count(*),
       count(*) FILTER (payment_type = 0),
       count(*) FILTER (payment_type IS DISTINCT FROM 0),
       count(*) FILTER (passenger_count > 0),
       count(*) FILTER ((passenger_count IS NULL) <> (payment_type IS NOT DISTINCT FROM 0))
FROM trips
GROUP BY 1;

-- Compare the years on the same months, from January to the last one that TLC delivered.
CREATE TEMP VIEW IF NOT EXISTS same_months AS
SELECT month[:4]                    AS year,
       sum(trips)::BIGINT           AS trips,
       sum(flex_fare)::BIGINT       AS flex_fare,
       sum(others)::BIGINT          AS others,
       sum(with_passengers)::BIGINT AS with_passengers
FROM months
WHERE month[6:] <= (SELECT max(month)[6:] FROM months)
GROUP BY 1;

-- name: requests
-- The files say who sent each Flex Fare request since June 2026.
CREATE TEMP TABLE requests AS
SELECT regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1) AS month,
       request_source                                                         AS source,
       count(*) FILTER (payment_type = 0)                                     AS flex_fare,
       count(*) FILTER (payment_type IS DISTINCT FROM 0)                      AS others
FROM trips
GROUP BY 1, 2;

-- name: recorded_twice
-- Flex Fare rides that the same provider also sent as an ordinary trip, with the same times to the second,
-- zones and distance. The runner sends one file at a time.
CREATE TEMP TABLE IF NOT EXISTS recorded_twice (month VARCHAR, rides BIGINT);
INSERT INTO recorded_twice
SELECT regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1), count(*)
FROM (SELECT * FROM trips WHERE payment_type = 0)
SEMI JOIN (SELECT * FROM trips WHERE payment_type IS DISTINCT FROM 0)
    USING (VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance)
GROUP BY 1;

-- name: look_alikes
-- Could a ride have two records that differ a little? Look for a trip outside Flex Fare with the same
-- zones, a distance within 0.1 mile and a pickup within 60 seconds, from any provider. Moving the Flex Fare
-- clock by 10 or 30 minutes breaks every true pair, so the shifted rows show how many look-alikes chance
-- produces.
CREATE TEMP TABLE rides AS
SELECT row_number() OVER ()                    AS ride,
       payment_type IS NOT DISTINCT FROM 0     AS flex_fare,
       PULocationID                            AS origin,
       DOLocationID                            AS destination,
       trip_distance                           AS miles,
       epoch_ms(tpep_pickup_datetime) // 1000  AS pickup,
       epoch_ms(tpep_dropoff_datetime) // 1000 AS dropoff
FROM trips;

CREATE TEMP TABLE look_alikes AS
WITH shifts(shift) AS (
    VALUES (0), (-10), (10), (-30), (30)
), candidates AS (
    -- Pickups within 60 seconds fall in the same minute or in a neighboring one. Joining on it is fast.
    SELECT shift, ride, origin, destination, miles,
           pickup + 60 * shift                       AS pickup,
           dropoff + 60 * shift                      AS dropoff,
           pickup // 60 + shift + unnest([-1, 0, 1]) AS minute
    FROM rides CROSS JOIN shifts
    WHERE flex_fare
), matched AS (
    SELECT c.shift, c.ride, bool_or(abs(m.dropoff - c.dropoff) <= 60) AS same_dropoff
    FROM candidates c
    JOIN rides m ON m.origin = c.origin AND m.destination = c.destination AND m.pickup // 60 = c.minute
    WHERE NOT m.flex_fare AND abs(m.miles - c.miles) <= 0.1 AND abs(m.pickup - c.pickup) <= 60
    GROUP BY 1, 2
)
SELECT shift, count(ride) AS same_pickup, count(ride) FILTER (same_dropoff) AS same_trip
FROM shifts LEFT JOIN matched USING (shift)
GROUP BY 1;

-- name: row_checks
-- Three kinds of rows may not be separate rides. A negative total usually reverses an earlier charge. A
-- repeated row has the provider, times, zones and distance of another one. A second record repeats them on
-- the other side, as an ordinary trip. The runner sends one file at a time to keep the grouping in memory.
CREATE TEMP TABLE IF NOT EXISTS row_checks (
    month VARCHAR, flex_fare BOOLEAN, refunds BIGINT, repeats BIGINT, second_records BIGINT
);
INSERT INTO row_checks
WITH copies AS (
    SELECT regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1) AS month,
           payment_type IS NOT DISTINCT FROM 0                                    AS flex_fare,
           coalesce(total_amount < 0, false)                                      AS refund,
           VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance,
           count(*)                                                               AS copies
    FROM trips
    GROUP BY ALL
), rides AS (
    SELECT *, bool_or(flex_fare) OVER (
        PARTITION BY VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance
    ) AS has_flex_fare
    FROM copies
)
SELECT month, flex_fare,
       coalesce(sum(copies) FILTER (refund), 0),
       coalesce(sum(copies - 1) FILTER (NOT refund), 0),
       coalesce(count(*) FILTER (NOT refund AND NOT flex_fare AND has_flex_fare), 0)
FROM rides
GROUP BY 1, 2;

-- name: rows_left
CREATE TEMP VIEW rows_left AS
WITH doubtful AS (
    SELECT month[:4]                                        AS year,
           coalesce(sum(refunds) FILTER (flex_fare), 0)     AS flex_refunds,
           coalesce(sum(refunds) FILTER (NOT flex_fare), 0) AS other_refunds,
           coalesce(sum(repeats) FILTER (flex_fare), 0)     AS flex_repeats,
           coalesce(sum(repeats) FILTER (NOT flex_fare), 0) AS other_repeats,
           sum(second_records)                              AS second_records
    FROM row_checks
    GROUP BY 1
)
SELECT year, flex_refunds, other_refunds, flex_repeats, other_repeats, second_records,
       trips - flex_refunds - other_refunds - flex_repeats - other_repeats - second_records AS trips_left,
       others - other_refunds - other_repeats - second_records                              AS others_left
FROM same_months JOIN doubtful USING (year);
