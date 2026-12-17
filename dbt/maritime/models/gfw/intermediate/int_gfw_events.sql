{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
WITH events AS (
    SELECT event_id, 'PORT_VISIT' AS event_type, vessel_id, port_id, start_ts, end_ts,
           lat, lon, confidence, duration_hours, regions
    FROM {{ ref('stg_gfw_port_visits') }}
    UNION ALL
    SELECT event_id, 'FISHING', vessel_id, CAST(NULL AS TEXT), start_ts, end_ts,
           lat, lon, CAST(NULL AS INTEGER),
           (EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION, regions
    FROM {{ ref('stg_gfw_fishing_events') }}
    UNION ALL
    SELECT event_id, 'ENCOUNTER', vessel_id, CAST(NULL AS TEXT), start_ts, end_ts,
           lat, lon, CAST(NULL AS INTEGER),
           (EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION, regions
    FROM {{ ref('stg_gfw_encounters') }}
    UNION ALL
    SELECT event_id, 'LOITERING', vessel_id, CAST(NULL AS TEXT), start_ts, end_ts,
           lat, lon, CAST(NULL AS INTEGER),
           (EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION, regions
    FROM {{ ref('stg_gfw_loitering') }}
    UNION ALL
    SELECT event_id, 'GAP', vessel_id, CAST(NULL AS TEXT), start_ts, end_ts,
           lat_start AS lat, lon_start AS lon, CAST(NULL AS INTEGER),
           (EXTRACT(EPOCH FROM (end_ts - start_ts)) / 3600.0)::DOUBLE PRECISION, regions
    FROM {{ ref('stg_gfw_gaps') }}
)
SELECT * FROM events
