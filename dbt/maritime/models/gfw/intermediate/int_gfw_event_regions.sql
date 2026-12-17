{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
SELECT event_id, 'eez' AS region_type, region_code
FROM {{ ref('int_gfw_events') }},
     jsonb_array_elements_text(COALESCE(regions -> 'eez', '[]'::JSONB)) AS region_code
UNION ALL
SELECT event_id, 'mpa', region_code
FROM {{ ref('int_gfw_events') }},
     jsonb_array_elements_text(COALESCE(regions -> 'mpa', '[]'::JSONB)) AS region_code
UNION ALL
SELECT event_id, 'high_seas', region_code
FROM {{ ref('int_gfw_events') }},
     jsonb_array_elements_text(COALESCE(regions -> 'highSeas', '[]'::JSONB)) AS region_code
