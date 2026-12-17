{{ config(
    materialized='table',
    tags=['gfw','gfw_gold'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'Data provided by Global Fishing Watch'"]
) }}
-- Data provided by Global Fishing Watch
SELECT
    port_id,
    DATE_TRUNC('hour', start_ts) AS hour,
    COUNT(DISTINCT vessel_id) AS unique_vessels,
    COUNT(*) AS visits,
    (COUNT(*)::DOUBLE PRECISION / NULLIF(COUNT(DISTINCT vessel_id), 0)) AS congestion_score
FROM {{ ref('fact_gfw_port_calls') }}
GROUP BY 1, 2
