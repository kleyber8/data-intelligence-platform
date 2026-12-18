{{ config(
    tags=['staging', 'silver']
) }}

WITH source AS (
    SELECT *
    FROM {{ source('bronze', 'bronze_ports') }}
    WHERE latitude IS NOT NULL
      AND longitude IS NOT NULL
),

typed AS (
    SELECT
        port_index::VARCHAR(20)                                     AS port_id,
        COALESCE(NULLIF(TRIM(port_name), ''), 'UNKNOWN')::VARCHAR(255) AS port_name,
        COALESCE(NULLIF(TRIM(country), ''), 'UNK')::VARCHAR(10)        AS country_code,
        COALESCE(NULLIF(TRIM(region_name), ''), 'UNKNOWN')::VARCHAR(50) AS region_name,
        
        -- bronze.bronze_ports YA está en WGS84 (rango -90..90 / -180..180).
        -- Aplicar aquí la conversión Web Mercator -> WGS84 era un error:
        -- producía ~0.0004 en vez de ~48 grados y rompía dim_port y sus bboxes.
        latitude::DOUBLE PRECISION AS latitude,
        longitude::DOUBLE PRECISION AS longitude,
        
        COALESCE(NULLIF(TRIM(harbor_size), ''), 'Unknown')::VARCHAR(50) AS harbor_size,
        COALESCE(NULLIF(TRIM(harbor_type), ''), 'Unknown')::VARCHAR(50) AS harbor_type
    FROM source
)

SELECT * FROM typed
