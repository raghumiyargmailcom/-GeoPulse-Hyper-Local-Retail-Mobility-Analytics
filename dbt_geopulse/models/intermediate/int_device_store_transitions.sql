-- Week 3 Intermediate Model: tracks unique DeviceID store visits per day
-- Grain: (device_id, store_id, visit_date)

WITH daily_device_store AS (
    SELECT
        device_id,
        store_id,
        CAST(ping_timestamp AS DATE) AS visit_date,
        MIN(ping_timestamp) AS first_ping_at,
        MAX(ping_timestamp) AS last_ping_at,
        COUNT(*) AS ping_count,
        SUM(CASE WHEN hour_of_day BETWEEN 6 AND 10 THEN 1 ELSE 0 END) AS morning_commute_pings,
        ROUND(MIN(distance_meters), 2) AS closest_distance_meters
    FROM {{ ref('stg_catchment_hits') }}
    GROUP BY
        device_id,
        store_id,
        CAST(ping_timestamp AS DATE)
)
SELECT
    device_id,
    store_id,
    visit_date,
    first_ping_at,
    last_ping_at,
    ping_count,
    morning_commute_pings,
    closest_distance_meters,
    COUNT(*) OVER (PARTITION BY device_id, visit_date) AS stores_visited_same_day,
    COUNT(*) OVER (PARTITION BY device_id) AS total_store_day_visits
FROM daily_device_store
