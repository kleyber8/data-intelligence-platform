{{ config(
    materialized='table',
    tags=['gfw','gfw_gold'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'Data provided by Global Fishing Watch'"]
) }}
-- Data provided by Global Fishing Watch
SELECT
    CONCAT(FLOOR(lat)::INT, '_', FLOOR(lon)::INT) AS cell_id,
    DATE_TRUNC('day', start_ts) AS day,
    SUM(COALESCE(fishing_hours,
        EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0))::DOUBLE PRECISION AS fishing_hours,
    COUNT(DISTINCT vessel_id) AS unique_vessels
FROM {{ ref('stg_gfw_fishing_events') }}
WHERE lat IS NOT NULL AND lon IS NOT NULL
GROUP BY 1, 2
