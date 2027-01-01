-- DuckDB. analysis.green points the trips view at one file at a time, yellow or green, and runs these blocks.
-- A row is one trip record. Nothing is removed and nothing is joined. Both months stay: the one of the file and the
-- one of the pickup.

-- name: start
CREATE OR REPLACE TEMP TABLE records (
    service VARCHAR, file_month VARCHAR, pickup_month VARCHAR, passengers VARCHAR, payment VARCHAR,
    has_source BOOLEAN, source VARCHAR, records BIGINT
);
CREATE OR REPLACE TEMP TABLE empty_fields (
    service VARCHAR, file_month VARCHAR, known BOOLEAN, field VARCHAR, missing BIGINT
);

-- name: count_file
-- A missing value, a zero and a code outside TLC's list are three different things.
INSERT INTO records
SELECT getvariable('service'), getvariable('file_month'), strftime(pickup, '%Y-%m'),
       CASE WHEN passenger_count > 0 THEN 'Above zero'
            WHEN passenger_count = 0 THEN 'Zero'
            WHEN passenger_count < 0 THEN 'Below zero'
            ELSE 'Missing' END,
       CASE WHEN payment_type = 0 THEN 'Flex Fare'
            WHEN payment_type BETWEEN 1 AND 6 THEN 'Other fare'
            WHEN payment_type IS NULL THEN 'Missing'
            ELSE 'Unknown code' END,
       has_source, request_source, count(*)
FROM trips
GROUP BY ALL;
