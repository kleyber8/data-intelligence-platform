#!/usr/bin/env bash
# ============================================================
# Fase 9 (D8) — Cutover controlado Bronze + Gold a tablas particionadas
# EJECUTAR SOLO con el stack levantado y DAGs pausados.
# Cualquier error detiene el script (set -e).
# ============================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$PROJECT_ROOT"
set -a
source "$PROJECT_ROOT/.env"
set +a

PG=dip-project-postgres
SCHED=dip-airflow-scheduler
PSQL="docker exec -i $PG psql -U ${POSTGRES_USER} -d ${POSTGRES_DB} -v ON_ERROR_STOP=1"
STAMP="$(date +%Y%m%d_%H%M%S)"

echo "[1/9] Pausando DAGs 01, 02 y 03"
for d in dag_01_discovery_ingestion dag_02_silver_transformation dag_03_gold_transformation; do
  docker exec "$SCHED" airflow dags pause "$d"
done

echo "[2/9] Verificando que no haya runs activos (revisar salida)"
docker exec "$SCHED" airflow dags list-runs -d dag_01_discovery_ingestion || true

echo "[3/9] Backup lógico completo"
mkdir -p "$PROJECT_ROOT/backups"
docker exec "$PG" sh -c 'pg_dump -U "$POSTGRES_USER" -Fc -d "$POSTGRES_DB" -f /tmp/maritime_pre_fase9.dump'
docker cp "$PG:/tmp/maritime_pre_fase9.dump" \
  "$PROJECT_ROOT/backups/maritime_pre_fase9_${STAMP}.dump"
echo "Backup: backups/maritime_pre_fase9_${STAMP}.dump"

echo "[4/9] Renombrando tablas monolíticas a *_legacy (y sus índices)"
$PSQL <<'SQL'
BEGIN;
SET lock_timeout = '5s';
ALTER TABLE bronze.bronze_ais_position RENAME TO bronze_ais_position_legacy;
ALTER TABLE gold.fact_vessel_voyage    RENAME TO fact_vessel_voyage_legacy;

-- Renombrar índicesConflictivos de forma genérica
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT indexname FROM pg_indexes
           WHERE schemaname='bronze' AND tablename='bronze_ais_position_legacy'
  LOOP
    EXECUTE format('ALTER INDEX bronze.%I RENAME TO %I',
                   r.indexname, left(r.indexname || '_legacy', 63));
  END LOOP;
  FOR r IN SELECT indexname FROM pg_indexes
           WHERE schemaname='gold' AND tablename='fact_vessel_voyage_legacy'
  LOOP
    EXECUTE format('ALTER INDEX gold.%I RENAME TO %I',
                   r.indexname, left(r.indexname || '_legacy', 63));
  END LOOP;
END $$;

ALTER SEQUENCE bronze.bronze_ais_position_record_id_seq
  RENAME TO bronze_ais_position_legacy_record_id_seq;
COMMIT;
SQL

echo "[5/9] Creando nuevas estructuras (D1+D2), RBAC y seguridad (D3)"
$PSQL < docker/postgres/init/03_phase9_partitions.sql
bash scripts/security/apply_rbac.sh
$PSQL < scripts/security/03_partition_rls.sql

echo "[6/9] Pre-creando particiones históricas + 14 días / 3 meses"
$PSQL <<'SQL'
SELECT DISTINCT metadata.ensure_daily_partition('bronze.bronze_ais_position'::regclass, d::date)
FROM (
  SELECT DISTINCT position_ts::date AS d FROM bronze.bronze_ais_position_legacy
  UNION
  SELECT d::date FROM generate_series(CURRENT_DATE, CURRENT_DATE + INTERVAL '14 days', INTERVAL '1 day') g(d)
) x;

SELECT DISTINCT metadata.ensure_monthly_partition('gold.fact_vessel_voyage'::regclass, m::date)
FROM (
  SELECT DISTINCT date_trunc('month', start_ts)::date AS m FROM gold.fact_vessel_voyage_legacy
  UNION
  SELECT date_trunc('month', m)::date FROM generate_series(CURRENT_DATE, CURRENT_DATE + INTERVAL '3 months', INTERVAL '1 month') g(m)
) x;
SQL

echo "[7/9] Migrando datos históricos día a día / mes a mes (\\gexec)"
$PSQL <<'SQL'
SET lock_timeout = '5s';
SET maintenance_work_mem = '512MB';

SELECT format(
 'INSERT INTO bronze.bronze_ais_position (
    record_id, ingestion_row_id, mmsi, latitude, longitude,
    speed_over_ground, course_over_ground, heading, position_ts,
    vessel_name, vessel_type, nav_status, ingestion_run_id,
    source_file, quality_status, quality_checked_at, created_at)
  SELECT
    record_id, ingestion_row_id, mmsi, latitude, longitude,
    speed_over_ground, course_over_ground, heading, position_ts,
    vessel_name, vessel_type, nav_status, ingestion_run_id,
    source_file, quality_status, quality_checked_at, created_at
  FROM bronze.bronze_ais_position_legacy
  WHERE position_ts >= %L AND position_ts < %L', d::date, (d::date + 1))
FROM (SELECT DISTINCT position_ts::date AS d FROM bronze.bronze_ais_position_legacy) g(d)
\gexec

SELECT format(
 'INSERT INTO gold.fact_vessel_voyage (
    track_id, mmsi, vessel_name, vessel_type, start_ts, end_ts,
    duration_seconds, total_distance_km, avg_speed_knots, max_speed_knots,
    num_positions, start_latitude, start_longitude, end_latitude,
    end_longitude, created_at)
  SELECT
    track_id, mmsi, vessel_name, vessel_type, start_ts, end_ts,
    duration_seconds, total_distance_km, avg_speed_knots, max_speed_knots,
    num_positions, start_latitude, start_longitude, end_latitude,
    end_longitude, created_at
  FROM gold.fact_vessel_voyage_legacy
  WHERE start_ts >= %L AND start_ts < %L', m, (m + INTERVAL '1 month'))
FROM (SELECT DISTINCT date_trunc('month', start_ts) AS m FROM gold.fact_vessel_voyage_legacy) g(m)
\gexec

SELECT setval('bronze.bronze_ais_position_record_id_seq',
  (SELECT COALESCE(max(record_id), 1) FROM bronze.bronze_ais_position));
SQL

echo "[8/9] Verificación de conteos"
$PSQL <<'SQL'
SELECT
  (SELECT count(*) FROM bronze.bronze_ais_position_legacy) AS bronze_legacy,
  (SELECT count(*) FROM bronze.bronze_ais_position)        AS bronze_nueva,
  (SELECT count(*) FROM bronze.bronze_ais_position_default) AS bronze_default,
  (SELECT count(*) FROM gold.fact_vessel_voyage_legacy)    AS gold_legacy,
  (SELECT count(*) FROM gold.fact_vessel_voyage)           AS gold_nueva,
  (SELECT count(*) FROM gold.fact_vessel_voyage_default)   AS gold_default;

SELECT l.dia, l.n AS legacy_n, n.n AS nuevas_n
FROM (SELECT position_ts::date dia, count(*) n FROM bronze.bronze_ais_position_legacy GROUP BY 1) l
FULL JOIN (SELECT position_ts::date dia, count(*) n FROM bronze.bronze_ais_position GROUP BY 1) n USING (dia)
WHERE l.n IS DISTINCT FROM n.n;

ANALYZE bronze.bronze_ais_position;
ANALYZE gold.fact_vessel_voyage;
SQL

echo "[9/9] Reactivando DAGs 01, 02 y 03"
for d in dag_01_discovery_ingestion dag_02_silver_transformation dag_03_gold_transformation; do
  docker exec "$SCHED" airflow dags unpause "$d"
done

echo "CUTOVER FINALIZADO. Revisar la salida de conteos antes de eliminar los *_legacy."
