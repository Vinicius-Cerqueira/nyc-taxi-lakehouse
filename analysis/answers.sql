-- The questions of answers.md, asked of the two Gold tables.
--
-- analysis/run_analysis.py runs every block on Databricks. analysis/reproduce.py runs the same text in DuckDB,
-- on tables rebuilt from the public files. In a SQL editor, replace {gold} and {gold_monthly} with the full
-- table names, for example workspace.nyc_yellow_taxi.gold_monthly_trips, and {last_month} with a month such as
-- 2026-10. A file can hold a few trips of the next month, which is not delivered yet.

-- name: same_months
-- Did yellow taxis grow? The same months of each year, from January to the last month delivered, counted in
-- several ways. A year without all of them is left out. A ride can have more than one record, and TLC publishes
-- no trip ID, so the rides are an estimate.
SELECT substring(pickup_month, 1, 4)                                     AS year,
       sum(trips)                                                        AS trips,
       sum(rides)                                                        AS rides,
       sum(CASE WHEN fare_type = 'flex_fare' THEN rides ELSE 0 END)      AS flex_rides,
       sum(CASE WHEN fare_type = 'other' THEN rides ELSE 0 END)          AS other_rides,
       sum(trips_with_passenger_count)                                   AS with_passenger_count
FROM {gold_monthly}
WHERE substring(pickup_month, 6, 2) <= substring('{last_month}', 6, 2) AND pickup_month <= '{last_month}'
GROUP BY substring(pickup_month, 1, 4)
HAVING count(DISTINCT pickup_month) = CAST(substring('{last_month}', 6, 2) AS INT)
ORDER BY year;

-- name: months
-- One row per pickup month. The occupancy columns use only the trips with a passenger count above zero.
SELECT pickup_month,
       sum(trips)                                                        AS trips,
       sum(rides)                                                        AS rides,
       sum(CASE WHEN fare_type = 'flex_fare' THEN trips ELSE 0 END)      AS flex_fare,
       sum(total_amount)                                                 AS total_amount,
       sum(CASE WHEN fare_type = 'flex_fare' THEN total_amount END)      AS flex_fare_amount,
       sum(trips_with_passenger_count)                                   AS with_passenger_count,
       sum(passengers)                                                   AS passengers,
       sum(trips_from_other_files)                                       AS from_other_files,
       sum(trips_recorded_twice)                                         AS recorded_twice,
       sum(amount_recorded_twice)                                        AS amount_recorded_twice
FROM {gold_monthly}
WHERE pickup_month <= '{last_month}'
GROUP BY pickup_month
ORDER BY pickup_month;

-- name: recount
-- The same months counted again from the single trips. Both Gold tables must agree. The last two columns are the
-- records that a filter on the passenger count drops.
SELECT date_format(tpep_pickup_datetime, 'yyyy-MM')                      AS pickup_month,
       count(*)                                                          AS trips,
       sum(CAST(total_amount AS DECIMAL(38,6)))                          AS total_amount,
       count(CASE WHEN passenger_count > 0 THEN 1 END)                   AS with_passenger_count,
       count(CASE WHEN passenger_count <= 0 THEN 1 END)                  AS zero_count,
       count(CASE WHEN passenger_count IS NULL THEN 1 END)               AS missing_count
FROM {gold}
WHERE date_format(tpep_pickup_datetime, 'yyyy-MM') <= '{last_month}'
GROUP BY 1
ORDER BY 1;
