-- Cleansed Week 2 spatial join hits (pings inside 500m store catchments)

SELECT
    TRIM(device_id) AS device_id,
    TRIM(store_id) AS store_id,
    CAST(ping_timestamp AS TIMESTAMP) AS ping_timestamp,
    DATE_TRUNC('hour', CAST(ping_timestamp AS TIMESTAMP)) AS ping_hour,
    CAST(EXTRACT(HOUR FROM CAST(ping_timestamp AS TIMESTAMP)) AS INTEGER) AS hour_of_day,
    CAST(lat AS DOUBLE) AS lat,
    CAST(long AS DOUBLE) AS long,
    CAST(distance_meters AS DOUBLE) AS distance_meters
FROM {{ source('geopulse_raw', 'catchment_hits') }}
WHERE device_id IS NOT NULL
  AND store_id IS NOT NULL
  AND distance_meters >= 0
