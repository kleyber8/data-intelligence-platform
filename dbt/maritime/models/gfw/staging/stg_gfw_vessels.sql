{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
-- Los eventos traen identidad embebida en raw_payload; se normaliza aquí.
WITH all_events AS (
    SELECT raw_payload FROM {{ ref('stg_gfw_port_visits') }}
    UNION ALL SELECT raw_payload FROM {{ ref('stg_gfw_fishing_events') }}
    UNION ALL SELECT raw_payload FROM {{ ref('stg_gfw_encounters') }}
    UNION ALL SELECT raw_payload FROM {{ ref('stg_gfw_loitering') }}
    UNION ALL SELECT raw_payload FROM {{ ref('stg_gfw_gaps') }}
),
extracted AS (
    SELECT
        jsonb_extract_path_text(raw_payload, 'vessel', 'id') AS vessel_id,
        jsonb_extract_path_text(raw_payload, 'vessel', 'ssvid') AS ssvid,
        jsonb_extract_path_text(raw_payload, 'vessel', 'name') AS name,
        jsonb_extract_path_text(raw_payload, 'vessel', 'flag') AS flag,
        jsonb_extract_path_text(raw_payload, 'vessel', 'type') AS vessel_type,
        ROW_NUMBER() OVER (
            PARTITION BY jsonb_extract_path_text(raw_payload, 'vessel', 'id')
            ORDER BY jsonb_extract_path_text(raw_payload, 'vessel', 'ssvid') DESC NULLS LAST
        ) AS row_num
    FROM all_events
    WHERE jsonb_extract_path_text(raw_payload, 'vessel', 'id') IS NOT NULL
)
SELECT vessel_id,
       COALESCE(ssvid, '') AS ssvid,
       COALESCE(name, 'UNKNOWN') AS name,
       COALESCE(flag, 'UNK') AS flag,
       COALESCE(vessel_type, 'Unknown') AS vessel_type
FROM extracted
WHERE row_num = 1
