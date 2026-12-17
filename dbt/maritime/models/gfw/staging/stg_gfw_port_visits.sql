{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
-- Deduplicación por event_id: reingestas pueden repetir el mismo evento.
WITH ranked AS (
    SELECT
        event_id,
        vessel_id,
        port_id,
        port_name,
        country_iso3,
        start_ts,
        end_ts,
        lat,
        lon,
        confidence,
        distance_to_shore_km,
        distance_to_port_km,
        regions,
        raw_payload,
        ROW_NUMBER() OVER (
            PARTITION BY event_id ORDER BY start_ts DESC, record_id DESC
        ) AS row_num
    FROM {{ source('bronze_gfw', 'bronze_gfw_port_visits') }}
    WHERE event_id IS NOT NULL
)
SELECT
    event_id,
    vessel_id,
    port_id,
    port_name,
    country_iso3,
    start_ts,
    end_ts,
    lat,
    lon,
    confidence,
    distance_to_shore_km,
    distance_to_port_km,
    (EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION AS duration_hours,
    regions,
    raw_payload
FROM ranked
WHERE row_num = 1
