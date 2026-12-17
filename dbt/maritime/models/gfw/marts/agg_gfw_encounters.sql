{{ config(
    materialized='table',
    tags=['gfw','gfw_gold'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'Data provided by Global Fishing Watch'"]
) }}
-- Data provided by Global Fishing Watch
SELECT
    vessel_id AS vessel_id_1,
    vessel_id_2,
    DATE_TRUNC('month', start_ts) AS month,
    COUNT(*) AS encounter_count,
    SUM(EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION AS total_duration_hours
FROM {{ ref('stg_gfw_encounters') }}
GROUP BY 1, 2, 3
