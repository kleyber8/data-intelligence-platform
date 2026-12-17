"""Quality Gate 1 — patrón Shadow Partition (Fase 9).

En lugar de UPDATE masivo sobre 8.1M filas (MVCC, bloat y WAL), se crea una
tabla sombra con las reglas ya aplicadas en el SELECT y se hace un swap
atómico: DETACH de la partición vieja -> ATTACH de la nueva -> verificación
-> DROP de la tabla vieja. Solo toca la partición del día del run.
"""
import logging
import uuid
from datetime import timedelta
from time import perf_counter

import psycopg2
from psycopg2 import sql
from src.config import settings

logger = logging.getLogger(__name__)

PARENT = sql.Identifier("bronze", "bronze_ais_position")
COLS = (
    "record_id", "ingestion_row_id", "mmsi", "latitude", "longitude",
    "speed_over_ground", "course_over_ground", "heading", "position_ts",
    "vessel_name", "vessel_type", "nav_status", "ingestion_run_id",
    "source_file", "quality_status", "quality_checked_at", "created_at",
)


def run_quality_gate_1(ingestion_run_id: str, window_start=None, window_end=None) -> dict:
    logger.info("QG1 (shadow) → run_id=%s, ventana=%s..%s", ingestion_run_id, window_start, window_end)

    conn = psycopg2.connect(
        dbname=settings.postgres_db, user=settings.postgres_user,
        password=settings.postgres_password, host=settings.postgres_host, port=settings.postgres_port
    )
    cursor = conn.cursor()

    try:
        cursor.execute("SET LOCAL synchronous_commit = OFF;")
        cursor.execute("SET LOCAL lock_timeout = '30s';")

        # ---------- 1. Resolver la ventana real de datos ----------
        if window_start is None or window_end is None:
            cursor.execute("""
                SELECT data_period_start, data_period_end
                FROM metadata.ingestion_runs WHERE ingestion_run_id = %s
            """, (ingestion_run_id,))
            meta = cursor.fetchone()
            window_start = meta[0] if meta and meta[0] else None
            window_end = meta[1] if meta and meta[1] else None
            if window_start is None or window_end is None:
                cursor.execute("""
                    SELECT MIN(position_ts), MAX(position_ts) + interval '1 microsecond'
                    FROM bronze.bronze_ais_position WHERE ingestion_run_id = %s
                """, (ingestion_run_id,))
                data = cursor.fetchone()
                if data:
                    window_start = window_start or data[0]
                    window_end = window_end or data[1]

        if window_start is None or window_end is None:
            raise ValueError("QG1 requiere una ventana de fechas válida")

        # Límites de partición (día natural, half-open).
        lo = window_start.replace(hour=0, minute=0, second=0, microsecond=0)
        hi = lo + timedelta(days=1)
        if window_end >= hi + timedelta(days=1):
            raise ValueError("El run abarca más de un día: usar shadow poreach día")

        day = lo.strftime("%Y_%m_%d")
        canonical = f"bronze_ais_position_{day}"
        shadow = f"bronze_ais_position_{day}_shadow"
        old_tmp = f"bronze_ais_position_{day}_old"
        t_canonical = sql.Identifier("bronze", canonical)
        t_shadow = sql.Identifier("bronze", shadow)
        t_old_tmp = sql.Identifier("bronze", old_tmp)
        idx_suffix = uuid.uuid4().hex[:8]

        # ---------- 2. Crear la tabla sombra (mismo esquema + CHECK de rango) ----------
        # Los intentos fallidos pueden dejar sombras huérfanas: se limpian
        # antes de recrear (artefactos temporales, no datos históricos).
        cursor.execute(sql.SQL("DROP TABLE IF EXISTS {shadow} CASCADE").format(shadow=t_shadow))
        logger.info("Creando partición sombra %s...", shadow)
        cursor.execute(sql.SQL("""
            CREATE TABLE {shadow} (
                LIKE {parent} INCLUDING DEFAULTS,
                CONSTRAINT chk_shadow_window
                    CHECK (position_ts >= {lo}::timestamptz
                       AND position_ts <  {hi}::timestamptz)
            )
        """).format(
            shadow=t_shadow, parent=PARENT,
            lo=sql.Literal(lo), hi=sql.Literal(hi),
        ))

        # ---------- 3. INSERT ... SELECT SIN índices (patrón optimizado) ----------
        logger.info("Clasificando registros en la tabla sombra (INSERT ... SELECT sin índices)...")
        insert_start = perf_counter()
        cursor.execute(sql.SQL("""
            INSERT INTO {shadow} (
                record_id, ingestion_row_id, mmsi, latitude, longitude,
                speed_over_ground, course_over_ground, heading, position_ts,
                vessel_name, vessel_type, nav_status, ingestion_run_id,
                source_file, quality_status, quality_checked_at, created_at
            )
            SELECT
                record_id, ingestion_row_id, mmsi, latitude, longitude,
                speed_over_ground, course_over_ground, heading, position_ts,
                vessel_name, vessel_type, nav_status, ingestion_run_id,
                source_file,
                CASE
                    WHEN mmsi IS NULL OR mmsi !~ '^\\d{{9}}$' THEN 'quarantined'
                    WHEN latitude IS NULL OR latitude NOT BETWEEN -90 AND 90 THEN 'quarantined'
                    WHEN longitude IS NULL OR longitude NOT BETWEEN -180 AND 180 THEN 'quarantined'
                    WHEN speed_over_ground IS NULL OR speed_over_ground < 0 OR speed_over_ground >= 100 THEN 'quarantined'
                    WHEN position_ts IS NULL OR position_ts > NOW() THEN 'quarantined'
                    ELSE 'validated'
                END AS quality_status,
                NOW() AS quality_checked_at,
                created_at
            FROM {parent}
            WHERE ingestion_run_id = %s
              AND position_ts >= %s
              AND position_ts <  %s
        """).format(shadow=t_shadow, parent=PARENT), (ingestion_run_id, lo, hi))
        insert_seconds = perf_counter() - insert_start
        logger.info("INSERT sombra completado en %.1f s", insert_seconds)

        # ---------- 3b. Índices DESPUÉS del INSERT (1 construcción por índice) ----------
        cursor.execute("SET LOCAL maintenance_work_mem = '512MB';")
        cursor.execute("SET LOCAL max_parallel_maintenance_workers = 4;")
        index_start = perf_counter()
        logger.info("Creando índices sobre la sombra (después del INSERT)...")
        # Sufijo UUID: los nombres de índice son únicos por schema. La
        # partición canónica conserva los índices de un shadow anterior
        # renombrado; sin sufijo colisionarían al re-ejecutar QG1.
        cursor.execute(sql.SQL(
            "ALTER TABLE {shadow} ADD CONSTRAINT {pk} PRIMARY KEY (position_ts, record_id)"
        ).format(shadow=t_shadow, pk=sql.Identifier(f"{shadow}_pk_{idx_suffix}")))
        cursor.execute(sql.SQL(
            "ALTER TABLE {shadow} ADD CONSTRAINT {uq} UNIQUE (ingestion_row_id, position_ts)"
        ).format(shadow=t_shadow, uq=sql.Identifier(f"{shadow}_row_uq_{idx_suffix}")))
        cursor.execute(sql.SQL(
            "CREATE INDEX {ix} ON {shadow} (ingestion_run_id)"
        ).format(ix=sql.Identifier(f"{shadow}_run_idx_{idx_suffix}"), shadow=t_shadow))
        cursor.execute(sql.SQL(
            "CREATE INDEX {ix} ON {shadow} (mmsi, position_ts DESC)"
        ).format(ix=sql.Identifier(f"{shadow}_mmsi_idx_{idx_suffix}"), shadow=t_shadow))
        cursor.execute(sql.SQL(
            "CREATE INDEX {ix} ON {shadow} (position_ts DESC)"
        ).format(ix=sql.Identifier(f"{shadow}_ts_idx_{idx_suffix}"), shadow=t_shadow))
        cursor.execute(sql.SQL(
            "CREATE INDEX {ix} ON {shadow} (quality_status)"
        ).format(ix=sql.Identifier(f"{shadow}_status_idx_{idx_suffix}"), shadow=t_shadow))
        cursor.execute(sql.SQL(
            "CREATE INDEX {ix} ON {shadow} (ingestion_run_id) WHERE quality_status = 'pending'"
        ).format(ix=sql.Identifier(f"{shadow}_pending_idx_{idx_suffix}"), shadow=t_shadow))
        index_seconds = perf_counter() - index_start
        logger.info("Índices creados en %.1f s", index_seconds)

        # ---------- 4. Conteos en la sombra ----------
        cursor.execute(sql.SQL("""
            SELECT COUNT(*) FILTER (WHERE quality_status = 'validated'),
                   COUNT(*) FILTER (WHERE quality_status = 'quarantined'),
                   COUNT(*)
            FROM {shadow}
        """).format(shadow=t_shadow))
        valid_count, invalid_count, total = cursor.fetchone()
        if total == 0:
            raise ValueError("La tabla sombra quedó vacía: no se hace el swap")
        if valid_count + invalid_count != total:
            raise ValueError("Conteos inconsistentes en la tabla sombra")

        # ---------- 5. Cuarentena (regenerable, sin duplicados) ----------
        cursor.execute("""
            DELETE FROM quarantine.quarantine_records
            WHERE ingestion_run_id = %s
              AND source_table = 'bronze.bronze_ais_position'
        """, (ingestion_run_id,))

        cursor.execute(sql.SQL("""
            INSERT INTO quarantine.quarantine_records (
                source_record_id, failure_reason, quality_rule,
                ingestion_run_id, source_table, original_payload
            )
            SELECT
                ingestion_row_id::text,
                'Fallo en validación estructural',
                CASE
                    WHEN mmsi IS NULL OR mmsi !~ '^\\d{{9}}$' THEN 'valid_mmsi'
                    WHEN latitude IS NULL OR latitude NOT BETWEEN -90 AND 90 THEN 'valid_latitude'
                    WHEN longitude IS NULL OR longitude NOT BETWEEN -180 AND 180 THEN 'valid_longitude'
                    WHEN speed_over_ground IS NULL OR speed_over_ground < 0 OR speed_over_ground >= 100 THEN 'valid_speed'
                    WHEN position_ts IS NULL OR position_ts > NOW() THEN 'valid_timestamp'
                    ELSE 'unknown'
                END,
                ingestion_run_id,
                'bronze.bronze_ais_position',
                jsonb_build_object(
                    'mmsi', mmsi,
                    'latitude', latitude,
                    'longitude', longitude,
                    'speed_over_ground', speed_over_ground,
                    'position_ts', position_ts
                )
            FROM {shadow}
            WHERE quality_status = 'quarantined'
        """).format(shadow=t_shadow))

        # ---------- 6. Swap atómico DETACH -> ATTACH ----------
        # Si la partición del día no existía, los datos quedaron en DEFAULT;
        # en ese caso se adjunta la sombra directamente, sin DETACH de una
        # partición inexistente (que además violaría el constraint de DEFAULT).
        cursor.execute("SELECT to_regclass(%s) IS NOT NULL", (f"bronze.{canonical}",))
        had_old = bool(cursor.fetchone()[0])
        logger.info("Swap atómico: DETACH=%s -> ATTACH %s", had_old, canonical)
        if had_old:
            cursor.execute(sql.SQL("ALTER TABLE {parent} DETACH PARTITION {old}").format(
                parent=PARENT, old=t_canonical))
            cursor.execute(sql.SQL("ALTER TABLE {old} RENAME TO {old_tmp}").format(
                old=t_canonical, old_tmp=sql.Identifier(old_tmp)))
        cursor.execute(sql.SQL("ALTER TABLE {shadow} RENAME TO {canonical}").format(
            shadow=t_shadow, canonical=sql.Identifier(canonical)))
        # DEFAULT contiene filas del día: se desacopla temporalmente para
        # poder adjuntar la partición sin violar su constraint.
        default_part = sql.Identifier("bronze", "bronze_ais_position_default")
        cursor.execute(sql.SQL("ALTER TABLE {parent} DETACH PARTITION {default_part}").format(
            parent=PARENT, default_part=default_part))
        cursor.execute(sql.SQL(
            "ALTER TABLE {parent} ATTACH PARTITION {canonical} "
            "FOR VALUES FROM ({lo}) TO ({hi})"
        ).format(parent=PARENT, canonical=t_canonical,
                 lo=sql.Literal(lo), hi=sql.Literal(hi)))
        # El DEFAULT antiguo contiene filas del día; se conserva como tabla
        # histórica y se crea un DEFAULT nuevo y vacío.
        old_default = f"bronze_ais_position_default_old_{uuid.uuid4().hex[:8]}"
        cursor.execute(sql.SQL("ALTER TABLE {old} RENAME TO {new}").format(
            old=default_part, new=sql.Identifier(old_default)))
        cursor.execute(sql.SQL("CREATE TABLE {default_part} PARTITION OF {parent} DEFAULT").format(
            default_part=default_part, parent=PARENT))
        conn.commit()

        # ---------- 7. Verificación y limpieza de la partición vieja ----------
        cursor.execute(sql.SQL("""
            SELECT COUNT(*) FROM {parent}
            WHERE ingestion_run_id = %s AND position_ts >= %s AND position_ts < %s
        """).format(parent=PARENT), (ingestion_run_id, lo, hi))
        attached_total = cursor.fetchone()[0]
        if attached_total < total:
            raise ValueError(
                f"Verificación fallida: sombra={total}, partición adjunta={attached_total}")
        if attached_total > total:
            logger.warning(
                "Verificación: %s filas adjuntas vs %s en sombra (reingestas en DEFAULT); "
                "la capa Silver deduplica por ingestion_row_id", attached_total, total)
        if had_old:
            logger.info("Verificación OK (%s filas). Eliminando tabla vieja %s...", total, old_tmp)
            cursor.execute(sql.SQL("DROP TABLE {old_tmp}").format(old_tmp=t_old_tmp))
        conn.commit()

    except Exception as e:
        conn.rollback()
        logger.error("Error en QG1 (shadow): %s", e)
        raise
    finally:
        cursor.close()
        conn.close()

    result = {
        "ingestion_run_id": ingestion_run_id,
        "total": total,
        "valid": valid_count,
        "invalid": invalid_count,
        "strategy": "shadow_partition_optimized",
        "partition": canonical,
        "insert_seconds": round(insert_seconds, 1),
        "index_seconds": round(index_seconds, 1),
    }
    logger.info("QG1 Resultado: %s", result)
    return result
