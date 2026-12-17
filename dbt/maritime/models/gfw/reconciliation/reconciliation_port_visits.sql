{{ config(
    materialized='table',
    tags=['gfw','reconciliation'],
    post_hook=["COMMENT ON TABLE {{ this }} IS 'NOAA + Global Fishing Watch reconciliation'"]
) }}
-- Data provided by Global Fishing Watch + NOAA
WITH noaa_visits AS (
    SELECT
        f.mmsi,
        bp.port_index AS noaa_port_id,
        f.start_ts AS noaa_visit_ts,
        f.track_id
    FROM {{ ref('fact_vessel_voyage') }} f
    JOIN {{ source('bronze', 'bronze_ports') }} bp
      ON f.start_latitude BETWEEN bp.latitude - 0.15 AND bp.latitude + 0.15
     AND f.start_longitude BETWEEN bp.longitude - 0.15 AND bp.longitude + 0.15
    WHERE f.mmsi IS NOT NULL
),
gfw_visits AS (
    SELECT
        c.ssvid,
        c.port_id AS gfw_port_id,
        c.start_ts AS gfw_visit_ts,
        c.event_id
    FROM {{ ref('fact_gfw_port_calls') }} c
    WHERE c.ssvid IS NOT NULL
),
mapped AS (
    SELECT g.*, m.noaa_port_id AS mapped_noaa_port_id
    FROM gfw_visits g
    LEFT JOIN {{ source('reconciliation', 'port_mapping') }} m
      ON m.gfw_port_id = g.gfw_port_id
),
paired AS (
    SELECT
        COALESCE(n.mmsi, g.ssvid) AS ssvid,
        COALESCE(n.noaa_port_id, g.mapped_noaa_port_id) AS port_id_reconciled,
        n.noaa_visit_ts,
        g.gfw_visit_ts,
        EXTRACT(EPOCH FROM (g.gfw_visit_ts - n.noaa_visit_ts)) / 3600.0 AS delta_hours,
        n.track_id,
        g.event_id,
        g.gfw_port_id
    FROM mapped g
    FULL OUTER JOIN noaa_visits n
      ON n.mmsi = g.ssvid
     AND n.noaa_port_id = g.mapped_noaa_port_id
     AND ABS(EXTRACT(EPOCH FROM (g.gfw_visit_ts - n.noaa_visit_ts)) / 3600.0) <= 24
),
classified AS (
    SELECT *,
        CASE
            WHEN noaa_visit_ts IS NOT NULL AND gfw_visit_ts IS NOT NULL
                 AND ABS(delta_hours) <= 24 THEN 'both_agree'
            WHEN noaa_visit_ts IS NOT NULL AND gfw_visit_ts IS NULL THEN 'noaa_only'
            WHEN noaa_visit_ts IS NULL AND gfw_visit_ts IS NOT NULL THEN 'gfw_only'
            ELSE 'both_disagree'
        END AS match_status,
        CASE
            WHEN noaa_visit_ts IS NOT NULL AND gfw_visit_ts IS NOT NULL
                 AND ABS(delta_hours) <= 6 THEN 'alta'
            WHEN noaa_visit_ts IS NOT NULL AND gfw_visit_ts IS NOT NULL
                 AND ABS(delta_hours) <= 24 THEN 'media'
            ELSE 'baja'
        END AS confidence
    FROM paired
)
SELECT * FROM classified
