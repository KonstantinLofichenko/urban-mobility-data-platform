
{{ config(materialized='view') }}

SELECT *
FROM {{ source('mobility', 'yellow_taxi_raw') }}
