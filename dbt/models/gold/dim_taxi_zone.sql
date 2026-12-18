{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by=['location_id']
) }}

SELECT
    LocationID AS location_id,
    coalesce(nullIf(trimBoth(Borough), ''), 'Unknown') AS borough,
    coalesce(nullIf(trimBoth(Zone), ''), 'Unknown') AS zone_name,
    coalesce(nullIf(trimBoth(service_zone), ''), 'Unknown') AS service_zone
FROM {{ ref('taxi_zone_lookup') }}
