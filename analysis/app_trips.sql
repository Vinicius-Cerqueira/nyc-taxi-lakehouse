-- DuckDB. analysis.app_trips points the trips view at pinned public files and runs one block at a time.
-- A row is one trip record. It counts in the month named by its file. Nothing is deduplicated.

-- name: months
-- payment_type 0 is Flex Fare: a price agreed before the trip. A missing payment type is not Flex Fare.
-- A contradiction is a trip whose passenger count is missing for any other reason. Since June 2026 the files
-- also say who sent each request.
CREATE TEMP TABLE IF NOT EXISTS senders (
    month           VARCHAR,
    source          VARCHAR,
    trips           BIGINT,
    flex_fare       BIGINT,
    others          BIGINT,
    with_passengers BIGINT,
    contradictions  BIGINT
);
INSERT INTO senders
SELECT regexp_extract(filename, 'yellow_tripdata_(\d{4}-\d{2})\.parquet$', 1),
       request_source,
       count(*),
       count(*) FILTER (payment_type = 0),
       count(*) FILTER (payment_type IS DISTINCT FROM 0),
       count(*) FILTER (passenger_count > 0),
       count(*) FILTER ((passenger_count IS NULL) <> (payment_type IS NOT DISTINCT FROM 0))
FROM trips
GROUP BY 1, 2;

CREATE TEMP VIEW IF NOT EXISTS months AS
SELECT month,
       sum(trips)::BIGINT           AS trips,
       sum(flex_fare)::BIGINT       AS flex_fare,
       sum(others)::BIGINT          AS others,
       sum(with_passengers)::BIGINT AS with_passengers,
       sum(contradictions)::BIGINT  AS contradictions
FROM senders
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

-- name: rides
-- The fields that identify a ride, read once. Over HTTP, each column is several requests.
CREATE OR REPLACE TEMP TABLE rides AS
SELECT row_number() OVER ()                    AS ride,
       payment_type IS NOT DISTINCT FROM 0     AS flex_fare,
       VendorID                                AS provider,
       PULocationID                            AS origin,
       DOLocationID                            AS destination,
       trip_distance                           AS miles,
       epoch_ms(tpep_pickup_datetime) // 1000  AS pickup,
       epoch_ms(tpep_dropoff_datetime) // 1000 AS dropoff
FROM trips;

-- Flex Fare rides that the same provider also sent as an ordinary trip, with the same times to the second,
-- zones and distance.
CREATE TEMP TABLE IF NOT EXISTS recorded_twice (month VARCHAR, rides BIGINT);
INSERT INTO recorded_twice
SELECT getvariable('month'), count(*)
FROM (SELECT * FROM rides WHERE flex_fare)
SEMI JOIN (SELECT * FROM rides WHERE NOT flex_fare) USING (provider, pickup, dropoff, origin, destination, miles);

-- name: look_alikes
-- Could a ride have two records that differ a little? Look for a trip outside Flex Fare with the same
-- zones, a distance within 0.1 mile and a pickup within 60 seconds, from any provider. Moving the Flex Fare
-- clock by 10 or 30 minutes breaks every true pair, so the shifted rows show how many look-alikes chance
-- produces.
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

-- name: rides_once
-- From records to rides. Records with the same provider, times, zones and distance are one ride. Say why the
-- others exist: a negative total reverses a charge, a repeat is on the same side of Flex Fare, and a second
-- record is an ordinary trip of a Flex Fare ride. The runner sends one file at a time to save memory.
CREATE TEMP TABLE IF NOT EXISTS rides_once (
    month VARCHAR, records BIGINT, refunds BIGINT, repeats BIGINT, second_records BIGINT, rides BIGINT, other_rides BIGINT
);
INSERT INTO rides_once
WITH by_ride AS (
    SELECT count(*) FILTER (total_amount < 0)                                                      AS refunds,
           count(*) FILTER (payment_type IS NOT DISTINCT FROM 0 AND NOT coalesce(total_amount < 0, false)) AS flex,
           count(*) FILTER (payment_type IS DISTINCT FROM 0 AND NOT coalesce(total_amount < 0, false))     AS others,
           bool_or(payment_type IS NOT DISTINCT FROM 0)                                            AS flex_fare
    FROM trips
    GROUP BY VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, trip_distance
)
SELECT getvariable('month'),
       sum(refunds + flex + others),
       sum(if(flex + others = 0, refunds - 1, refunds)),  -- A refund without its charge is still a ride.
       sum(greatest(if(flex > 0, flex, others) - 1, 0)),
       sum(if(flex > 0, others, 0)),
       count(*),
       count(*) FILTER (NOT flex_fare)
FROM by_ride;

CREATE TEMP VIEW IF NOT EXISTS rides_by_year AS
SELECT month[:4]                   AS year,
       sum(records)::BIGINT        AS records,
       sum(refunds)::BIGINT        AS refunds,
       sum(repeats)::BIGINT        AS repeats,
       sum(second_records)::BIGINT AS second_records,
       sum(rides)::BIGINT          AS rides,
       sum(other_rides)::BIGINT    AS other_rides
FROM rides_once
WHERE month[6:] <= (SELECT max(month)[6:] FROM rides_once)
GROUP BY 1;
