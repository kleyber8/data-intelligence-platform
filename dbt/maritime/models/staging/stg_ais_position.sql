{# Fase 9 (D4): incremental por ingestion_run_id #}
{% set v_run_id = var('ingestion_run_id', '') %}
{% set v_window_start = var('window_start', '1970-01-01 00:00:00+00') %}

{% if is_incremental() and not v_run_id %}
  {% do exceptions.raise_compiler_error(
      'Fase 9: ingestion_run_id es obligatorio en modo incremental (inyectarlo desde Airflow con --vars).') %}
{% endif %}

{# Patrón Shadow en Silver: se quitan los índices en pre_hook y se
   recrean en post_hook para no mantenerlos durante el INSERT.
   idx_stg_ais_lat_lon soporta el join por bbox con dim_port en agg_port_congestion. #}
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    unique_key='ingestion_row_id',
    on_schema_change='append_new_columns',
    pre_hook=[
      guard_full_refresh(),
      "DROP INDEX IF EXISTS silver.idx_stg_ais_mmsi_ts",
      "DROP INDEX IF EXISTS silver.idx_stg_ais_row_id",
      "DROP INDEX IF EXISTS silver.idx_stg_ais_lat_lon",
      "DELETE FROM {{ this }} WHERE ingestion_run_id::text = '" ~ v_run_id ~ "'"
        if v_run_id else "SELECT 1"
    ],
    post_hook=[
      "CREATE INDEX IF NOT EXISTS idx_stg_ais_mmsi_ts ON {{ this }}(mmsi, position_ts)",
      "CREATE INDEX IF NOT EXISTS idx_stg_ais_row_id ON {{ this }}(ingestion_row_id)",
      "CREATE INDEX IF NOT EXISTS idx_stg_ais_lat_lon ON {{ this }}(latitude, longitude)",
      "ANALYZE {{ this }}"
    ]
) }}

WITH source AS (
    SELECT *
    FROM {{ source('bronze', 'bronze_ais_position') }}
    WHERE quality_status = 'validated'
    {% if is_incremental() %}
      AND ingestion_run_id = '{{ v_run_id }}'::uuid
      AND position_ts >= '{{ v_window_start }}'::timestamptz
    {% endif %}
),
renamed AS (
    SELECT
        ingestion_row_id, ingestion_run_id, mmsi, latitude, longitude,
        speed_over_ground, course_over_ground, heading, position_ts,
        COALESCE(vessel_name, 'UNKNOWN') AS vessel_name,
        COALESCE(vessel_type, 'Unknown') AS vessel_type,
        COALESCE(nav_status, 'Unknown') AS nav_status,
        source_file, created_at
    FROM source
)
SELECT * FROM renamed
