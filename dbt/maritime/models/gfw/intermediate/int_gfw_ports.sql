{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
-- Catálogo de puertos/anchorage extraído de los eventos de visita.
WITH anchors AS (
    SELECT
        jsonb_extract_path_text(raw_payload, 'port_visit', 'startAnchorage', 'anchorageId') AS gfw_port_id,
        jsonb_extract_path_text(raw_payload, 'port_visit', 'startAnchorage', 'name') AS port_name,
        jsonb_extract_path_text(raw_payload, 'port_visit', 'startAnchorage', 'flag') AS country_iso3,
        (jsonb_extract_path_text(raw_payload, 'port_visit', 'startAnchorage', 'lat'))::DOUBLE PRECISION AS lat,
        (jsonb_extract_path_text(raw_payload, 'port_visit', 'startAnchorage', 'lon'))::DOUBLE PRECISION AS lon
    FROM {{ ref('stg_gfw_port_visits') }}
)
SELECT DISTINCT ON (gfw_port_id) *
FROM anchors
WHERE gfw_port_id IS NOT NULL
ORDER BY gfw_port_id, port_name
