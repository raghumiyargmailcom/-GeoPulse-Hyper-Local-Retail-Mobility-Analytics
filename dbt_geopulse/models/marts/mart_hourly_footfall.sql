-- Week 2 Mart: Hourly Footfall Traffic metrics per store location

SELECT
    s.store_id,
    s.store_name,
    s.neighborhood,
    s.store_status,
    s.latitude,
    s.longitude,
    v.ping_hour,
    v.hour_of_day,
    CASE
        WHEN v.hour_of_day BETWEEN 6 AND 10 THEN 'morning_commute'
        WHEN v.hour_of_day BETWEEN 11 AND 14 THEN 'midday_lunch'
        WHEN v.hour_of_day BETWEEN 17 AND 21 THEN 'evening_peak'
        ELSE 'off_peak'
    END AS daypart,
    CASE
        WHEN v.hour_of_day BETWEEN s.opening_hour AND s.closing_hour THEN TRUE
        ELSE FALSE
    END AS is_operating_hour,
    v.unique_visitors,
    v.total_pings,
    v.avg_distance_meters,
    v.min_distance_meters
FROM {{ ref('int_hourly_store_visits') }} AS v
INNER JOIN {{ ref('stg_stores') }} AS s
    ON v.store_id = s.store_id
