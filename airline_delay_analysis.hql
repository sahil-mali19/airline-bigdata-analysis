-- ===========================================================================
-- AIRLINE DELAY ANALYTICS — APACHE HIVE QUERIES
-- Author  : Sahil Mali | MSc Business Analysis & Consulting, Strathclyde
-- Cluster : AWS EMR (Hadoop 3.3 + Hive 3.1)
-- Dataset : 500,000+ flight records (2023-2024)
-- ===========================================================================


-- ===========================================================================
-- STEP 1: Create External Table pointing to HDFS data
-- ===========================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS airline_flights (
    flight_date     STRING,
    year            INT,
    month           INT,
    quarter         INT,
    day_of_week     INT,
    carrier         STRING,
    carrier_name    STRING,
    origin          STRING,
    origin_city     STRING,
    origin_region   STRING,
    dest            STRING,
    dest_city       STRING,
    dep_time        INT,
    arr_delay       FLOAT,
    delay_minutes   FLOAT,
    delay_cause     STRING,
    weather_delay   FLOAT,
    cancelled       INT,
    diverted        INT,
    flight_dist     INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://sahilmali-airline-data/raw/'   -- S3 bucket on AWS EMR
TBLPROPERTIES ("skip.header.line.count"="1");


-- ===========================================================================
-- STEP 2: Create Partitioned ORC Table for Optimised Queries (~40% faster)
-- ===========================================================================

CREATE TABLE airline_flights_partitioned (
    carrier         STRING,
    carrier_name    STRING,
    origin          STRING,
    origin_city     STRING,
    dest            STRING,
    arr_delay       FLOAT,
    delay_minutes   FLOAT,
    delay_cause     STRING,
    cancelled       INT,
    flight_dist     INT
)
PARTITIONED BY (year INT, month INT)
STORED AS ORC
TBLPROPERTIES ("orc.compress"="SNAPPY");

-- Load data into partitioned table
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT INTO airline_flights_partitioned PARTITION (year, month)
SELECT carrier, carrier_name, origin, origin_city, dest,
       arr_delay, delay_minutes, delay_cause, cancelled, flight_dist,
       year, month
FROM airline_flights;


-- ===========================================================================
-- QUERY 1: Top 10 Worst Delay Airports
-- Business Question: Which airports cause the most delays?
-- ===========================================================================

SELECT
    origin,
    origin_city,
    COUNT(*)                                        AS total_flights,
    ROUND(AVG(arr_delay), 2)                       AS avg_delay_mins,
    ROUND(SUM(CASE WHEN arr_delay > 15 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1)
                                                    AS delay_rate_pct,
    SUM(cancelled)                                  AS total_cancellations,
    ROUND(SUM(cancelled) * 100.0 / COUNT(*), 2)   AS cancel_rate_pct
FROM airline_flights_partitioned
GROUP BY origin, origin_city
ORDER BY avg_delay_mins DESC
LIMIT 10;


-- ===========================================================================
-- QUERY 2: Monthly Delay Trend (Seasonal Patterns)
-- Business Question: Which months have the worst delays? Q4 spike?
-- ===========================================================================

SELECT
    year,
    month,
    COUNT(*)                             AS total_flights,
    ROUND(AVG(arr_delay), 2)            AS avg_delay_mins,
    ROUND(AVG(arr_delay) - LAG(AVG(arr_delay)) OVER (ORDER BY year, month), 2)
                                         AS mom_change,
    ROUND(AVG(CASE WHEN arr_delay > 15 THEN 1.0 ELSE 0.0 END) * 100, 1)
                                         AS delay_rate_pct,
    SUM(cancelled)                       AS cancellations
FROM airline_flights_partitioned
GROUP BY year, month
ORDER BY year, month;


-- ===========================================================================
-- QUERY 3: Airline On-Time Performance (OTP) Ranking
-- Business Question: Which carriers perform best/worst?
-- ===========================================================================

SELECT
    carrier,
    carrier_name,
    COUNT(*)                                                    AS total_flights,
    ROUND(AVG(arr_delay), 2)                                   AS avg_delay_mins,
    ROUND(SUM(CASE WHEN arr_delay <= 15 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1)
                                                                AS otp_pct,
    ROUND(SUM(CASE WHEN arr_delay > 15 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1)
                                                                AS delay_rate_pct,
    SUM(cancelled)                                              AS cancellations,
    ROUND(SUM(cancelled) * 100.0 / COUNT(*), 2)               AS cancel_rate_pct
FROM airline_flights_partitioned
GROUP BY carrier, carrier_name
ORDER BY otp_pct DESC;


-- ===========================================================================
-- QUERY 4: Q4 Seasonal Spike Analysis
-- Business Question: Quantify Q4 delay premium vs rest of year
-- ===========================================================================

SELECT
    quarter,
    COUNT(*)                                AS flights,
    ROUND(AVG(arr_delay), 2)               AS avg_delay,
    ROUND(AVG(arr_delay) /
          AVG(AVG(arr_delay)) OVER () * 100 - 100, 1)
                                            AS pct_vs_annual_avg,
    ROUND(SUM(CASE WHEN arr_delay > 15 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1)
                                            AS delay_rate_pct,
    SUM(cancelled)                          AS cancellations
FROM airline_flights_partitioned
GROUP BY quarter
ORDER BY quarter;


-- ===========================================================================
-- QUERY 5: Delay Cause Attribution
-- Business Question: What causes the most delays?
-- ===========================================================================

SELECT
    delay_cause,
    COUNT(*)                                            AS delayed_flights,
    ROUND(COUNT(*) * 100.0 /
          SUM(COUNT(*)) OVER (), 1)                    AS share_pct,
    ROUND(AVG(arr_delay), 1)                           AS avg_delay_mins,
    ROUND(SUM(delay_minutes) / 60.0, 0)               AS total_delay_hours
FROM airline_flights_partitioned
WHERE arr_delay > 15
GROUP BY delay_cause
ORDER BY delayed_flights DESC;


-- ===========================================================================
-- QUERY 6: Route-Level Analysis (Worst Delay Routes)
-- Business Question: Which specific routes underperform consistently?
-- ===========================================================================

SELECT
    CONCAT(origin, ' → ', dest)         AS route,
    origin_city,
    dest_city,
    COUNT(*)                             AS flights,
    ROUND(AVG(arr_delay), 2)            AS avg_delay_mins,
    ROUND(AVG(flight_dist), 0)          AS avg_distance_miles
FROM airline_flights_partitioned
GROUP BY origin, dest, origin_city, dest_city
HAVING COUNT(*) >= 100
ORDER BY avg_delay_mins DESC
LIMIT 20;


-- ===========================================================================
-- QUERY 7: Time-of-Day Congestion Analysis
-- Business Question: Do morning/evening rush hours amplify delays?
-- ===========================================================================

SELECT
    CASE
        WHEN dep_time BETWEEN 500  AND 859  THEN '05:00–08:59 (Morning Rush)'
        WHEN dep_time BETWEEN 900  AND 1159 THEN '09:00–11:59 (Mid-Morning)'
        WHEN dep_time BETWEEN 1200 AND 1559 THEN '12:00–15:59 (Afternoon)'
        WHEN dep_time BETWEEN 1600 AND 1859 THEN '16:00–18:59 (Evening Rush)'
        WHEN dep_time BETWEEN 1900 AND 2159 THEN '19:00–21:59 (Evening)'
        ELSE                                     '22:00–04:59 (Night/Red-Eye)'
    END                                  AS time_window,
    COUNT(*)                             AS flights,
    ROUND(AVG(arr_delay), 2)            AS avg_delay_mins,
    ROUND(SUM(CASE WHEN arr_delay > 15 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1)
                                         AS delay_rate_pct
FROM airline_flights_partitioned
GROUP BY
    CASE
        WHEN dep_time BETWEEN 500  AND 859  THEN '05:00–08:59 (Morning Rush)'
        WHEN dep_time BETWEEN 900  AND 1159 THEN '09:00–11:59 (Mid-Morning)'
        WHEN dep_time BETWEEN 1200 AND 1559 THEN '12:00–15:59 (Afternoon)'
        WHEN dep_time BETWEEN 1600 AND 1859 THEN '16:00–18:59 (Evening Rush)'
        WHEN dep_time BETWEEN 1900 AND 2159 THEN '19:00–21:59 (Evening)'
        ELSE                                     '22:00–04:59 (Night/Red-Eye)'
    END
ORDER BY avg_delay_mins DESC;
