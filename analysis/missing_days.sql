-- DuckDB. analysis.missing_days points yellow_files and green_files at the files of each service and runs these blocks.
--
-- A day is the local day of the pickup. Flex Fare is payment type 0 in the yellow files. No green record has that code,
-- so every green trip counts, requested or not. A trip outside the window [first_day, next_day) is left out.

-- name: trips
-- The same names for both services. Only the columns of the times have another prefix.
CREATE OR REPLACE TEMP VIEW trips AS
SELECT 'yellow' AS service, filename, VendorID AS provider, tpep_pickup_datetime AS pickup,
       tpep_dropoff_datetime AS dropoff, PULocationID AS origin, DOLocationID AS destination,
       trip_distance AS miles, passenger_count, payment_type IS NOT DISTINCT FROM 0 AS flex_fare
FROM yellow_files
UNION ALL
SELECT 'green', filename, VendorID, lpep_pickup_datetime,
       lpep_dropoff_datetime, PULocationID, DOLocationID,
       trip_distance, passenger_count, false
FROM green_files;

-- name: days
CREATE OR REPLACE TEMP TABLE days AS
SELECT service, provider, flex_fare, pickup::DATE AS day,
       count(*) AS records, count(*) FILTER (passenger_count > 0) AS with_passengers
FROM trips
WHERE pickup >= getvariable('first_day') AND pickup < getvariable('next_day')
GROUP BY ALL;

-- name: levels
-- A channel is one provider, such as "yellow 1", or a whole service, such as "green". Both leave Flex Fare out. Two more
-- have the yellow trips of providers 1 and 2 together: "street" outside Flex Fare, and "flex fare".
--
-- A channel without a trip on a day has a zero there, and not a missing row. The usual level of a day is the median of
-- the same weekday in the four weeks before and the four weeks after, as far as they are in the window.
CREATE OR REPLACE TEMP TABLE levels AS
WITH counted AS (
    SELECT service || ' ' || provider AS channel, day, sum(records)::BIGINT AS trips FROM days WHERE NOT flex_fare GROUP BY ALL
    UNION ALL
    SELECT service, day, sum(records)::BIGINT FROM days WHERE NOT flex_fare GROUP BY ALL
    UNION ALL
    SELECT if(flex_fare, 'flex fare', 'street'), day, sum(records)::BIGINT
    FROM days WHERE service = 'yellow' AND provider IN (1, 2) GROUP BY ALL
), calendar AS (
    SELECT unnest(range(getvariable('first_day'), getvariable('next_day'), INTERVAL 1 DAY))::DATE AS day
), complete AS (
    SELECT channel, day, coalesce(trips, 0) AS trips
    FROM (SELECT DISTINCT channel FROM counted) CROSS JOIN calendar LEFT JOIN counted USING (channel, day)
)
SELECT today.channel, today.day, today.trips, median(around.trips) AS usual
FROM complete AS today LEFT JOIN complete AS around
  ON around.channel = today.channel AND abs(around.day - today.day) IN (7, 14, 21, 28)
GROUP BY ALL;

-- name: quiet
-- A provider falls and the other service does not. In a storm or on a holiday both of them fall.
SELECT mine.day, split_part(mine.channel, ' ', 1) AS service, split_part(mine.channel, ' ', 2)::BIGINT AS provider
FROM levels AS mine JOIN levels AS other
  ON other.day = mine.day AND other.channel = if(mine.channel LIKE 'yellow %', 'green', 'yellow')
WHERE mine.channel SIMILAR TO '(yellow|green) [0-9]+'
  AND mine.usual >= $minimum AND 100 * mine.trips < $low * mine.usual AND 100 * other.trips >= $keep * other.usual
ORDER BY ALL;

-- name: around
-- The records of the quiet providers, from four weeks before to four weeks after. They come from the files of these
-- months. A few trips of older files claim to be from these days, and their clock can only be wrong.
CREATE OR REPLACE TEMP TABLE around AS
SELECT service, provider, filename, pickup, dropoff, origin, destination, miles, passenger_count
FROM trips
WHERE NOT flex_fare AND (service, provider) IN (SELECT (service, provider) FROM quiet)
  AND pickup >= (SELECT min(day) FROM quiet) - INTERVAL 28 DAY
  AND pickup < (SELECT max(day) FROM quiet) + INTERVAL 29 DAY
  AND regexp_extract(filename, '(\d{4}-\d{2})\.parquet$', 1)
      BETWEEN (SELECT strftime(min(day) - 28, '%Y-%m') FROM quiet) AND (SELECT strftime(max(day) + 28, '%Y-%m') FROM quiet);

-- name: missing
-- Fill every quiet day of a provider from the same weekday of one week, and add up what that week has more. A week
-- that is not whole in the window gives no total. Records of one file with the same provider, times, zones and
-- distance are one ride, as in analysis/ride_key.md.
WITH by_day AS (
    SELECT service, provider, pickup::DATE AS day, count(*) AS records,
           count(DISTINCT (filename, pickup, dropoff, origin, destination, miles)) AS rides,
           count(*) FILTER (passenger_count > 0) AS with_passengers
    FROM around
    GROUP BY ALL
), pairs AS (
    SELECT quiet.*, quiet.day + shift AS other_day, shift
    FROM quiet CROSS JOIN (SELECT unnest([-28, -21, -14, -7, 7, 14, 21, 28]) AS shift)
    WHERE quiet.day + shift >= getvariable('first_day') AND quiet.day + shift < getvariable('next_day')
)
SELECT shift,
       sum(coalesce(other.records, 0) - coalesce(found.records, 0))::BIGINT                 AS missing_records,
       sum(coalesce(other.rides, 0) - coalesce(found.rides, 0))::BIGINT                     AS missing_rides,
       sum(coalesce(other.with_passengers, 0) - coalesce(found.with_passengers, 0))::BIGINT AS missing_with_passengers
FROM pairs
LEFT JOIN by_day AS other ON (other.service, other.provider, other.day) = (pairs.service, pairs.provider, pairs.other_day)
LEFT JOIN by_day AS found ON (found.service, found.provider, found.day) = (pairs.service, pairs.provider, pairs.day)
GROUP BY shift
HAVING count(*) = (SELECT count(*) FROM quiet)
ORDER BY shift;

-- name: edges
-- The pickups of each provider in the last minute before the gap, in its first one, in the last hour before its end and
-- in the hour after it. left_over has every pickup between the two ends.
SELECT count(*) FILTER (pickup >= $first - INTERVAL 1 MINUTE AND pickup < $first) AS before_first,
       count(*) FILTER (pickup >= $first AND pickup < $first + INTERVAL 1 MINUTE) AS first_minute,
       count(*) FILTER (pickup >= $after - INTERVAL 1 HOUR AND pickup < $after)   AS last_hour,
       count(*) FILTER (pickup >= $after AND pickup < $after + INTERVAL 1 HOUR)   AS next_hour,
       count(*) FILTER (pickup >= $first AND pickup < $after)                     AS left_over
FROM around
GROUP BY provider
ORDER BY provider;

-- name: under_way
-- The trips that had begun and had not ended at the minute in which the gap starts, on its day and at the same minute of
-- the eight weeks around.
SELECT shift, count(pickup)
FROM (SELECT unnest([-28, -21, -14, -7, 0, 7, 14, 21, 28]) AS shift)
LEFT JOIN around ON pickup::DATE = $first::DATE + shift
                AND pickup < $first + to_days(shift) AND dropoff >= $first + to_days(shift)
GROUP BY shift
ORDER BY shift;

-- name: months
SELECT service, strftime(day, '%Y-%m') AS month, sum(records)::BIGINT AS records,
       coalesce(sum(records) FILTER (NOT flex_fare), 0)::BIGINT AS other_fares, sum(with_passengers)::BIGINT AS with_passengers
FROM days
GROUP BY ALL
ORDER BY ALL;
