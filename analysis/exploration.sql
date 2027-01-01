-- DuckDB. analysis.exploration points the source view at the 43 approved files and prints one table per block.
-- delivered is the month in the file name and pickup_month the month when the trip began.

-- name: lateness
-- How many months after the pickup month is the file that holds the trip?
SELECT CASE WHEN later > 1 THEN later || ' months later'
            WHEN later = 1 THEN '1 month later'
            WHEN later = 0 THEN 'The file of the pickup month'
            WHEN later = -1 THEN '1 month earlier'
            ELSE 'More than 1 month earlier' END AS "Delivered in",
       count(*)                                  AS "Trips",
       sum(total_amount::DECIMAL(18, 2))         AS "Charges (US$)"
FROM (SELECT date_diff('month', (pickup_month || '-01')::DATE, (delivered || '-01')::DATE) AS later, total_amount
      FROM source WHERE pickup_month >= '2023-01')
GROUP BY 1
ORDER BY max(later) DESC;

-- name: edges
-- The trips of January and May 2023 that the files of January to May 2023 do not have.
SELECT delivered                         AS "File",
       pickup_month                      AS "Pickup month",
       count(*)                          AS "Trips",
       sum(total_amount::DECIMAL(18, 2)) AS "Charges (US$)"
FROM source
WHERE pickup_month BETWEEN '2023-01' AND '2023-05' AND delivered NOT BETWEEN '2023-01' AND '2023-05'
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: passengers
SELECT pickup_month[:4]                            AS "Pickup year",
       count(*)                                    AS "Trips",
       count(*) FILTER (passenger_count IS NULL)   AS "No count",
       count(*) FILTER (passenger_count = 0)       AS "Count of zero",
       count(*) FILTER (passenger_count > 0)       AS "Count above zero",
       max(passenger_count)::BIGINT                AS "Highest count"
FROM source WHERE pickup_month >= '2023-01'
GROUP BY 1
ORDER BY 1;

-- name: charges
SELECT pickup_month[:4]                                                     AS "Pickup year",
       count(*) FILTER (total_amount < 0)                                   AS "Negative",
       sum(total_amount::DECIMAL(18, 2)) FILTER (total_amount < 0)          AS "Sum of negatives (US$)",
       count(*) FILTER (total_amount = 0)                                   AS "Zero",
       count(*) FILTER (total_amount > 1000)                                AS "Above US$ 1,000",
       max(total_amount::DECIMAL(18, 2))                                    AS "Highest (US$)"
FROM source WHERE pickup_month >= '2023-01'
GROUP BY 1
ORDER BY 1;

-- name: times
SELECT count(*) FILTER (tpep_dropoff_datetime < tpep_pickup_datetime)       AS "Drop-off before the pickup",
       count(*) FILTER (tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL) AS "Missing time",
       count(*) FILTER (total_amount IS NULL)                               AS "Missing charge",
       count(*) FILTER (payment_type IS NULL)                               AS "Missing payment type"
FROM source WHERE pickup_month >= '2023-01';
