-- DuckDB. analysis.ride_key points the trips view at one file at a time and runs these blocks. The view gives both
-- services the same names. A marked record is a Flex Fare one in the yellow files and one without a payment type in
-- the green files, where no record has the code of Flex Fare.
--
-- The key of a ride is the provider, both times, both zones and the distance. GROUP BY takes two missing values as
-- equal, as Spark does in the Gold table. Times are compared as they are, to the microsecond.

-- name: tables
CREATE OR REPLACE TEMP TABLE moved (
    VendorID BIGINT, pickup TIMESTAMP, dropoff TIMESTAMP, PULocationID BIGINT, DOLocationID BIGINT, miles DOUBLE
);
CREATE OR REPLACE TEMP TABLE groups (pickup_month VARCHAR, marked INT, plain INT, refunds INT, rides BIGINT);
CREATE OR REPLACE TEMP TABLE files (
    file_month VARCHAR, records BIGINT, missing BIGINT, fractions BIGINT, rides BIGINT, chance BIGINT,
    pairs BIGINT, uneven BIGINT, other_fare BIGINT, other_total BIGINT, plain_amount DECIMAL(38, 2)
);
CREATE OR REPLACE TEMP TABLE near (moved BOOLEAN, pairs BIGINT);
CREATE OR REPLACE TEMP TABLE seen (
    file_month VARCHAR, VendorID BIGINT, pickup TIMESTAMP, dropoff TIMESTAMP, PULocationID BIGINT,
    DOLocationID BIGINT, miles DOUBLE, amount DECIMAL(38, 2)
);

-- name: moved
-- A key can be in two files only if one of its records is outside the file of its pickup month. There are few of
-- those, so the next block looks for their keys in every file and finds all the cases.
INSERT INTO moved
SELECT DISTINCT VendorID, pickup, dropoff, PULocationID, DOLocationID, miles
FROM trips
WHERE pickup >= getvariable('start')
  AND NOT (pickup >= getvariable('month') AND pickup < getvariable('month') + INTERVAL 1 MONTH);

-- name: groups
-- One row per key in this file. A negative total reverses a charge.
CREATE OR REPLACE TEMP TABLE keys AS
SELECT VendorID, pickup, dropoff, PULocationID, DOLocationID, miles,
       count(*) FILTER (is_marked AND NOT is_refund)     AS marked,
       count(*) FILTER (NOT is_marked AND NOT is_refund) AS plain,
       count(*) FILTER (is_refund)                       AS refunds,
       count(*) FILTER (is_marked)                       AS marked_records,
       count(*) FILTER (NOT is_marked)                   AS plain_records,
       min(fare_amount) IS DISTINCT FROM max(fare_amount) AS two_fares,
       min(amount) IS DISTINCT FROM max(amount)        AS two_totals,
       sum(amount)                                     AS amount,
       sum(amount) FILTER (NOT is_marked)              AS plain_amount
FROM (
    SELECT *, coalesce(total_amount < 0, false) AS is_refund, total_amount::DECIMAL(18, 2) AS amount
    FROM trips
    WHERE pickup >= getvariable('start')
)
GROUP BY ALL;

INSERT INTO groups
SELECT strftime(pickup, '%Y-%m'), marked, plain, refunds, count(*) FROM keys GROUP BY ALL;

INSERT INTO seen
SELECT strftime(getvariable('month'), '%Y-%m'), k.VendorID, k.pickup, k.dropoff, k.PULocationID, k.DOLocationID, k.miles, k.amount
FROM keys AS k SEMI JOIN moved AS m
  ON k.pickup = m.pickup AND k.VendorID IS NOT DISTINCT FROM m.VendorID AND k.dropoff IS NOT DISTINCT FROM m.dropoff
 AND k.PULocationID IS NOT DISTINCT FROM m.PULocationID AND k.DOLocationID IS NOT DISTINCT FROM m.DOLocationID
 AND k.miles IS NOT DISTINCT FROM m.miles;

-- Two rides that start ten minutes apart are not the same one. Count how often they agree in everything else.
INSERT INTO files
SELECT strftime(getvariable('month'), '%Y-%m'),
       sum(marked + plain + refunds),
       coalesce(sum(marked + plain + refunds) FILTER (VendorID IS NULL OR dropoff IS NULL OR PULocationID IS NULL
                                                    OR DOLocationID IS NULL OR miles IS NULL), 0),
       coalesce(sum(marked + plain + refunds) FILTER (epoch_us(pickup) % 1000000 <> 0 OR epoch_us(dropoff) % 1000000 <> 0), 0),
       count(*),
       (SELECT count(*) FROM keys AS a JOIN keys AS b
          ON a.VendorID = b.VendorID AND a.PULocationID = b.PULocationID AND a.DOLocationID = b.DOLocationID
         AND a.miles = b.miles AND a.pickup + INTERVAL 10 MINUTE = b.pickup AND a.dropoff + INTERVAL 10 MINUTE = b.dropoff),
       count(*) FILTER (marked_records > 0 AND plain_records > 0),
       count(*) FILTER (marked_records > 0 AND plain_records > 0 AND (marked_records > 1 OR plain_records > 1)),
       count(*) FILTER (marked_records > 0 AND plain_records > 0 AND two_fares),
       count(*) FILTER (marked_records > 0 AND plain_records > 0 AND two_totals),
       coalesce(sum(plain_amount) FILTER (marked_records > 0 AND plain_records > 0), 0)
FROM keys;

-- name: near
-- Could a second record of a ride differ a little? Count the pairs of one provider with the same zones, a distance
-- within 0.1 mile and both times within 60 seconds. Ten minutes apart they are two rides, so the pairs that a moved
-- clock finds are what chance produces. As recorded, each pair counts once.
INSERT INTO near
WITH charges AS (
    SELECT row_number() OVER () AS ride, VendorID, PULocationID, DOLocationID, miles, epoch(pickup) AS pickup, epoch(dropoff) AS dropoff
    FROM keys WHERE marked + plain > 0
)
SELECT moved, count(b.ride)
FROM charges AS a CROSS JOIN (VALUES (false, 0), (true, 600)) AS clock(moved, seconds)
JOIN charges AS b
  ON a.VendorID = b.VendorID AND a.PULocationID = b.PULocationID AND a.DOLocationID = b.DOLocationID
 AND abs(b.pickup - a.pickup - seconds) <= 60 AND abs(b.dropoff - a.dropoff - seconds) <= 60
 AND abs(b.miles - a.miles) <= 0.1 AND (moved OR a.ride < b.ride)
GROUP BY moved;

-- name: rules
CREATE OR REPLACE TEMP VIEW two_files AS
SELECT pickup, strftime(pickup, '%Y-%m') AS pickup_month, count(*) AS files,
       min(file_month) AS first_file, arg_min(amount, file_month) AS first_amount,
       max(file_month) AS last_file, arg_max(amount, file_month) AS last_amount
FROM seen
GROUP BY VendorID, pickup, dropoff, PULocationID, DOLocationID, miles
HAVING count(*) > 1;

CREATE OR REPLACE TEMP VIEW rules AS
SELECT pickup_month,
       sum(rides)                                                                                     AS published,
       sum(rides) - (SELECT coalesce(sum(files - 1), 0) FROM two_files t WHERE t.pickup_month = g.pickup_month) AS any_file,
       coalesce(sum(rides) FILTER (marked + plain > 0), 0)                                            AS with_charge,
       sum(rides * greatest(marked + plain, 1))                                                       AS every_charge,
       sum(rides * (marked + plain + refunds))                                                        AS records
FROM groups g
GROUP BY pickup_month;
