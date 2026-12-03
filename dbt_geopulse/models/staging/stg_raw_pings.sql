-- Cleansed raw GPS ping staging model with valid WGS84 coordinate bounds

SELECT
    TRIM(device_id) AS device_id,
    CAST(lat AS DOUBLE) AS lat,
    CAST(long AS DOUBLE) AS long,
    CAST(ping_timestamp AS TIMESTAMP) AS ping_timestamp,
    DATE_TRUNC('hour', CAST(ping_timestamp AS TIMESTAMP)) AS ping_hour
FROM {{ source('geopulse_raw', 'mobile_pings') }}
WHERE device_id IS NOT NULL
  AND lat BETWEEN -90.0 AND 90.0
  AND long BETWEEN -180.0 AND 180.0
