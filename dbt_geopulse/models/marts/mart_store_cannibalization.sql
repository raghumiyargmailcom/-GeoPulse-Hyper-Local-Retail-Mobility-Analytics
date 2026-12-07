-- Week 3 Mart: Store-to-Store Cannibalization & Multi-Store Overlap Metrics
-- Quantifies what percentage of an existing store's unique visitors are intercepted
-- by proposed or neighboring store catchments on the same day.

WITH existing_stores AS (
    SELECT
        store_id,
        store_name,
        neighborhood
    FROM {{ ref('stg_stores') }}
    WHERE store_status = 'existing'
),
all_stores AS (
    SELECT
        store_id,
        store_name,
        neighborhood,
        store_status
    FROM {{ ref('stg_stores') }}
),
existing_totals AS (
    SELECT
        t.store_id AS existing_store_id,
        COUNT(DISTINCT t.device_id) AS existing_unique_devices,
        COUNT(DISTINCT CASE WHEN t.morning_commute_pings > 0 THEN t.device_id END) AS existing_morning_devices
    FROM {{ ref('int_device_store_transitions') }} AS t
    INNER JOIN existing_stores AS es
        ON t.store_id = es.store_id
    GROUP BY t.store_id
),
pairwise_overlap AS (
    SELECT
        a.store_id AS existing_store_id,
        b.store_id AS overlapping_store_id,
        COUNT(DISTINCT a.device_id) AS shared_unique_devices,
        COUNT(DISTINCT CASE
            WHEN a.morning_commute_pings > 0
             AND b.morning_commute_pings > 0
             AND b.first_ping_at <= a.last_ping_at
            THEN a.device_id
        END) AS morning_intercepted_devices,
        ROUND(AVG(ABS(DATEDIFF('minute', b.first_ping_at, a.first_ping_at))), 1) AS avg_minutes_between_visits
    FROM {{ ref('int_device_store_transitions') }} AS a
    INNER JOIN {{ ref('int_device_store_transitions') }} AS b
        ON a.device_id = b.device_id
       AND a.visit_date = b.visit_date
       AND a.store_id <> b.store_id
    INNER JOIN existing_stores AS es
        ON a.store_id = es.store_id
    GROUP BY
        a.store_id,
        b.store_id
)
SELECT
    p.existing_store_id || '__' || p.overlapping_store_id AS store_pair_id,
    p.existing_store_id,
    es.store_name AS existing_store_name,
    es.neighborhood AS existing_neighborhood,
    p.overlapping_store_id,
    os.store_name AS overlapping_store_name,
    os.neighborhood AS overlapping_neighborhood,
    os.store_status AS overlapping_store_status,
    et.existing_unique_devices,
    et.existing_morning_devices,
    p.shared_unique_devices,
    p.morning_intercepted_devices,
    ROUND(100.0 * p.shared_unique_devices / NULLIF(et.existing_unique_devices, 0), 2) AS cannibalization_rate_pct,
    ROUND(100.0 * p.morning_intercepted_devices / NULLIF(et.existing_morning_devices, 0), 2) AS morning_interception_pct,
    p.avg_minutes_between_visits
FROM pairwise_overlap AS p
INNER JOIN existing_totals AS et
    ON p.existing_store_id = et.existing_store_id
INNER JOIN existing_stores AS es
    ON p.existing_store_id = es.store_id
INNER JOIN all_stores AS os
    ON p.overlapping_store_id = os.store_id
ORDER BY cannibalization_rate_pct DESC
