{{ config(
    materialized='table',
    tags=['gfw','gfw_gold'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'Data provided by Global Fishing Watch'"]
) }}
-- Data provided by Global Fishing Watch
SELECT
    p.event_id,
    v.ssvid,
    p.vessel_id,
    p.port_id,
    p.port_name,
    p.country_iso3,
    p.start_ts,
    p.end_ts,
    p.duration_hours,
    p.confidence
FROM {{ ref('stg_gfw_port_visits') }} p
LEFT JOIN {{ ref('stg_gfw_vessels') }} v USING (vessel_id)
