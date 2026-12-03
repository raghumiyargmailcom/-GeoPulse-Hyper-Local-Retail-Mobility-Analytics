-- Data integrity check: Store A & Store B morning commute (7-10) exceeds off-peak (0-4)

WITH comparison AS (
    SELECT
        store_id,
        AVG(CASE WHEN hour_of_day BETWEEN 7 AND 10 THEN unique_visitors END) AS morning_avg,
        AVG(CASE WHEN hour_of_day BETWEEN 0 AND 4 THEN unique_visitors END) AS overnight_avg
    FROM {{ ref('mart_hourly_footfall') }}
    WHERE store_id IN ('STR-001', 'STR-002')
    GROUP BY store_id
)
SELECT *
FROM comparison
WHERE morning_avg IS NULL
   OR overnight_avg IS NULL
   OR morning_avg <= overnight_avg
