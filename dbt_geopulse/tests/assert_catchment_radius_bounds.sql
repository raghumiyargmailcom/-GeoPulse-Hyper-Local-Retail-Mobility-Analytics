-- Data integrity check: verify all catchment hits fall within store catchment radius + UTM/sphere tolerance

SELECT
    h.device_id,
    h.store_id,
    h.distance_meters,
    s.catchment_radius_m
FROM {{ ref('stg_catchment_hits') }} AS h
INNER JOIN {{ ref('stg_stores') }} AS s
    ON h.store_id = s.store_id
WHERE h.distance_meters < 0
   OR h.distance_meters > (s.catchment_radius_m + 10.0)
