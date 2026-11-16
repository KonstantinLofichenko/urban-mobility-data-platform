
WITH source_ids AS (
    SELECT trip_row_id
    FROM {{ source('mobility', 'yellow_taxi_raw') }}
),
silver_ids AS (
    SELECT trip_row_id
    FROM {{ ref('fct_yellow_taxi_trips') }}
)

SELECT
    'missing_in_silver' AS issue,
    trip_row_id
FROM source_ids
WHERE trip_row_id NOT IN (
    SELECT trip_row_id FROM silver_ids
)

UNION ALL

SELECT
    'unexpected_in_silver' AS issue,
    trip_row_id
FROM silver_ids
WHERE trip_row_id NOT IN (
    SELECT trip_row_id FROM source_ids
)
