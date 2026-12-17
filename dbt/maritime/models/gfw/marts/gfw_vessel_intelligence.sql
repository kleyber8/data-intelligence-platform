{{ config(
    materialized='table',
    tags=['gfw','gfw_gold'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'Data provided by Global Fishing Watch'"]
) }}
-- Data provided by Global Fishing Watch
WITH ev AS (
    SELECT vessel_id, COUNT(*) AS total_events,
           MIN(start_ts) AS first_event_ts, MAX(end_ts) AS last_event_ts
    FROM {{ ref('int_gfw_events') }}
    GROUP BY 1
),
calls AS (
    SELECT vessel_id, COUNT(*) AS total_port_calls FROM {{ ref('fact_gfw_port_calls') }} GROUP BY 1
),
fish AS (
    SELECT vessel_id, SUM(COALESCE(fishing_hours,
        EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)) AS total_fishing_hours
    FROM {{ ref('stg_gfw_fishing_events') }} GROUP BY 1
)
SELECT
    v.vessel_id,
    v.ssvid,
    v.name,
    v.flag,
    v.vessel_type,
    e.total_events,
    COALESCE(c.total_port_calls, 0) AS total_port_calls,
    COALESCE(f.total_fishing_hours, 0)::DOUBLE PRECISION AS total_fishing_hours,
    e.first_event_ts,
    e.last_event_ts
FROM {{ ref('stg_gfw_vessels') }} v
JOIN ev e USING (vessel_id)
LEFT JOIN calls c USING (vessel_id)
LEFT JOIN fish f USING (vessel_id)
