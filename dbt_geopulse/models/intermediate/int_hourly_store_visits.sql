-- Intermediate hourly aggregation of unique devices and total pings per store

SELECT
    store_id,
    ping_hour,
    hour_of_day,
    COUNT(DISTINCT device_id) AS unique_visitors,
    COUNT(*) AS total_pings,
    ROUND(AVG(distance_meters), 2) AS avg_distance_meters,
    ROUND(MIN(distance_meters), 2) AS min_distance_meters
FROM {{ ref('stg_catchment_hits') }}
GROUP BY
    store_id,
    ping_hour,
    hour_of_day
