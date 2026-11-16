
WITH source_counts AS (
    SELECT count() AS row_count
    FROM {{ ref('stg_yellow_taxi') }}
),

silver_counts AS (
    SELECT count() AS row_count
    FROM {{ ref('fct_yellow_taxi_trips') }}
)

SELECT
    source_counts.row_count AS source_rows,
    silver_counts.row_count AS silver_rows
FROM source_counts
CROSS JOIN silver_counts
WHERE source_counts.row_count != silver_counts.row_count
