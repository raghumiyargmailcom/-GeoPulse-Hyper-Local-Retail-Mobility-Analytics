-- Cleansed store dimension staging model

SELECT
    store_id,
    store_name,
    street_address,
    neighborhood,
    LOWER(TRIM(status)) AS store_status,
    latitude,
    longitude,
    opening_hour,
    closing_hour,
    catchment_radius_m
FROM {{ source('geopulse_raw', 'stores') }}
WHERE store_id IS NOT NULL
