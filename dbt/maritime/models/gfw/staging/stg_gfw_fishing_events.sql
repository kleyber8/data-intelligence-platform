{{ config(materialized='view', tags=['gfw', 'gfw_silver']) }}
-- Data provided by Global Fishing Watch
WITH ranked AS (
    SELECT event_id, vessel_id, start_ts, end_ts, lat, lon, fishing_hours,
           total_distance_km, avg_speed_knots, regions, raw_payload,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY start_ts DESC, record_id DESC) AS row_num
    FROM {{ source('bronze_gfw', 'bronze_gfw_fishing_events') }}
    WHERE event_id IS NOT NULL
)
SELECT event_id, vessel_id, start_ts, end_ts, lat, lon, fishing_hours,
       total_distance_km, avg_speed_knots, regions, raw_payload
FROM ranked
WHERE row_num = 1
