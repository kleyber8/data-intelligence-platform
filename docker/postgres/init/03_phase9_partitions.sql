-- ============================================================
-- Fase 9 (D1 + D2) — Estructuras particionadas y mantenimiento
-- Se ejecuta automáticamente al CREAR el volumen de PostgreSQL.
-- En una BD ya existente se aplica manualmente DESPUÉS del rename
-- del script scripts/migration/phase9_cutover.sh.
-- PostgreSQL 16 · RANGE diaria en Bronze / mensual en Gold.
-- REGLA DE ORO: nunca DROP PARTITION sin exportación verificada.
-- ============================================================

-- ---------- BRONZE: RANGE diaria sobre position_ts ----------
CREATE TABLE IF NOT EXISTS bronze.bronze_ais_position (
    record_id           BIGSERIAL       NOT NULL,
    ingestion_row_id    UUID            NOT NULL,
    mmsi                VARCHAR(20),
    latitude            DOUBLE PRECISION,
    longitude           DOUBLE PRECISION,
    speed_over_ground   DOUBLE PRECISION,
    course_over_ground  DOUBLE PRECISION,
    heading             INTEGER,
    position_ts         TIMESTAMPTZ     NOT NULL,
    vessel_name         VARCHAR(255),
    vessel_type         VARCHAR(100),
    nav_status          VARCHAR(100),
    ingestion_run_id    UUID            NOT NULL,
    source_file         VARCHAR(500),
    quality_status      VARCHAR(20)     NOT NULL DEFAULT 'pending',
    quality_checked_at  TIMESTAMPTZ,
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT bronze_ais_position_pk PRIMARY KEY (position_ts, record_id),
    CONSTRAINT bronze_ais_position_row_uq UNIQUE (ingestion_row_id, position_ts)
) PARTITION BY RANGE (position_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_ais_position_default
    PARTITION OF bronze.bronze_ais_position DEFAULT;

CREATE INDEX IF NOT EXISTS idx_bronze_ais_position_run
    ON bronze.bronze_ais_position (ingestion_run_id);
CREATE INDEX IF NOT EXISTS idx_bronze_ais_position_mmsi
    ON bronze.bronze_ais_position (mmsi, position_ts DESC);
CREATE INDEX IF NOT EXISTS idx_bronze_ais_position_ts
    ON bronze.bronze_ais_position (position_ts DESC);
CREATE INDEX IF NOT EXISTS idx_bronze_ais_position_status
    ON bronze.bronze_ais_position (quality_status);
CREATE INDEX IF NOT EXISTS idx_bronze_ais_position_pending
    ON bronze.bronze_ais_position (ingestion_run_id)
    WHERE quality_status = 'pending';

-- ---------- GOLD: RANGE mensual sobre start_ts ----------
CREATE TABLE IF NOT EXISTS gold.fact_vessel_voyage (
    track_id              TEXT            NOT NULL,
    mmsi                  VARCHAR(20)     NOT NULL,
    vessel_name           TEXT,
    vessel_type           TEXT,
    start_ts              TIMESTAMPTZ     NOT NULL,
    end_ts                TIMESTAMPTZ     NOT NULL,
    duration_seconds      DOUBLE PRECISION,
    total_distance_km     DOUBLE PRECISION,
    avg_speed_knots       DOUBLE PRECISION,
    max_speed_knots       DOUBLE PRECISION,
    num_positions         INTEGER,
    start_latitude        DOUBLE PRECISION,
    start_longitude       DOUBLE PRECISION,
    end_latitude          DOUBLE PRECISION,
    end_longitude         DOUBLE PRECISION,
    last_ingestion_run_id UUID,
    created_at            TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT fact_vessel_voyage_pk PRIMARY KEY (track_id, start_ts)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS gold.fact_vessel_voyage_default
    PARTITION OF gold.fact_vessel_voyage DEFAULT;

CREATE INDEX IF NOT EXISTS idx_fact_vessel_voyage_mmsi_start
    ON gold.fact_vessel_voyage (mmsi, start_ts DESC);
CREATE INDEX IF NOT EXISTS idx_fact_vessel_voyage_end
    ON gold.fact_vessel_voyage (end_ts DESC);
CREATE INDEX IF NOT EXISTS idx_fact_vessel_voyage_run
    ON gold.fact_vessel_voyage (last_ingestion_run_id);

-- ---------- Contrato D3 (stub que será sustituido) ----------
CREATE OR REPLACE FUNCTION metadata.apply_partition_policies(
    p_part   regclass,
    p_parent regclass
) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    RAISE NOTICE 'D3 pendiente: aplicar GRANT/RLS a % (padre %)', p_part, p_parent;
END $$;

-- ---------- D2: creación idempotente de particiones diarias ----------
CREATE OR REPLACE FUNCTION metadata.ensure_daily_partition(
    p_parent         regclass,
    p_day            date,
    p_apply_policies boolean DEFAULT true
) RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_schema      text;
    v_parent_name text;
    v_part_name   text;
    v_part        regclass;
    v_start       timestamptz;
    v_end         timestamptz;
    v_parent_idx  text;
    v_idx_name    text;
    v_created     boolean := false;
BEGIN
    SELECT n.nspname, c.relname INTO v_schema, v_parent_name
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = p_parent;
    IF v_schema IS NULL THEN
        RAISE EXCEPTION 'La tabla padre % no existe', p_parent;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid = p_parent) THEN
        RAISE EXCEPTION '% no es una tabla particionada', p_parent;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_partitioned_table pt
        JOIN pg_attribute a ON a.attrelid = pt.partrelid AND a.attnum = pt.partattrs[0]
        WHERE pt.partrelid = p_parent AND a.attname = 'position_ts'
    ) THEN
        RAISE EXCEPTION '% no está particionada por position_ts', p_parent;
    END IF;

    v_part_name := v_parent_name || '_' || to_char(p_day, 'YYYY_MM_DD');
    v_part      := to_regclass(format('%I.%I', v_schema, v_part_name));

    IF v_part IS NULL THEN
        v_start := (p_day::timestamp AT TIME ZONE 'UTC');
        v_end   := ((p_day + 1)::timestamp AT TIME ZONE 'UTC');
        BEGIN
            EXECUTE format(
                'CREATE TABLE %I.%I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                v_schema, v_part_name, p_parent::text, v_start, v_end);
            v_created := true;
        EXCEPTION WHEN duplicate_table THEN
            NULL;
        END;
        v_part := to_regclass(format('%I.%I', v_schema, v_part_name));
    END IF;

    SELECT i.relname INTO v_parent_idx
      FROM pg_index x
      JOIN pg_class i ON i.oid = x.indexrelid
      JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = x.indkey[0]
     WHERE x.indrelid = p_parent AND a.attname = 'ingestion_run_id' AND x.indnatts = 1
     ORDER BY i.relname LIMIT 1;

    IF v_parent_idx IS NOT NULL THEN
        v_idx_name := left(v_parent_idx || '_' || v_part_name, 63);
        EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %s (ingestion_run_id)',
                       v_idx_name, v_part::text);
    END IF;

    IF p_apply_policies THEN
        PERFORM metadata.apply_partition_policies(v_part, p_parent);
    END IF;

    RETURN CASE WHEN v_created THEN 'created' ELSE 'exists' END;
END $$;

-- ---------- D2: creación idempotente de particiones mensuales ----------
CREATE OR REPLACE FUNCTION metadata.ensure_monthly_partition(
    p_parent         regclass,
    p_month          date,
    p_apply_policies boolean DEFAULT true
) RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_schema      text;
    v_parent_name text;
    v_first       date := date_trunc('month', p_month)::date;
    v_part_name   text;
    v_part        regclass;
    v_start       timestamptz;
    v_end         timestamptz;
    v_parent_idx  text;
    v_idx_name    text;
    v_created     boolean := false;
BEGIN
    SELECT n.nspname, c.relname INTO v_schema, v_parent_name
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = p_parent;
    IF v_schema IS NULL THEN
        RAISE EXCEPTION 'La tabla padre % no existe', p_parent;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid = p_parent) THEN
        RAISE EXCEPTION '% no es una tabla particionada', p_parent;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_partitioned_table pt
        JOIN pg_attribute a ON a.attrelid = pt.partrelid AND a.attnum = pt.partattrs[0]
        WHERE pt.partrelid = p_parent AND a.attname = 'start_ts'
    ) THEN
        RAISE EXCEPTION '% no está particionada por start_ts', p_parent;
    END IF;

    v_part_name := v_parent_name || '_' || to_char(v_first, 'YYYY_MM');
    v_part      := to_regclass(format('%I.%I', v_schema, v_part_name));

    IF v_part IS NULL THEN
        v_start := (v_first::timestamp AT TIME ZONE 'UTC');
        v_end   := ((v_first + INTERVAL '1 month')::timestamp AT TIME ZONE 'UTC');
        BEGIN
            EXECUTE format(
                'CREATE TABLE %I.%I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                v_schema, v_part_name, p_parent::text, v_start, v_end);
            v_created := true;
        EXCEPTION WHEN duplicate_table THEN
            NULL;
        END;
        v_part := to_regclass(format('%I.%I', v_schema, v_part_name));
    END IF;

    SELECT i.relname INTO v_parent_idx
      FROM pg_index x
      JOIN pg_class i ON i.oid = x.indexrelid
      JOIN pg_attribute a1 ON a1.attrelid = x.indrelid AND a1.attnum = x.indkey[0]
      JOIN pg_attribute a2 ON a2.attrelid = x.indrelid AND a2.attnum = x.indkey[1]
     WHERE x.indrelid = p_parent AND a1.attname = 'mmsi' AND a2.attname = 'start_ts'
       AND x.indnatts >= 2
     ORDER BY i.relname LIMIT 1;

    IF v_parent_idx IS NOT NULL THEN
        v_idx_name := left(v_parent_idx || '_' || v_part_name, 63);
        EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %s (mmsi, start_ts DESC)',
                       v_idx_name, v_part::text);
    END IF;

    IF p_apply_policies THEN
        PERFORM metadata.apply_partition_policies(v_part, p_parent);
    END IF;

    RETURN CASE WHEN v_created THEN 'created' ELSE 'exists' END;
END $$;
