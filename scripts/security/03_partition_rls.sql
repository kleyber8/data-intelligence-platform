-- ============================================================
-- Fase 9 (D3) — Seguridad sobre particiones y vista segura
-- Requiere: 03_phase9_partitions.sql + init_rbac_roles.sql
-- ============================================================

-- Limpieza de privilegios heredados que contradicen D3
REVOKE ALL ON ALL TABLES IN SCHEMA gold   FROM api_user, analyst_user;
REVOKE ALL ON ALL TABLES IN SCHEMA bronze FROM api_user, analyst_user;
ALTER DEFAULT PRIVILEGES FOR ROLE maritime_user IN SCHEMA gold
    REVOKE SELECT ON TABLES FROM api_user, analyst_user;
GRANT USAGE ON SCHEMA gold TO api_user, analyst_user;

-- Funciones de mantenimiento como SECURITY DEFINER con search_path fijo
REVOKE ALL ON FUNCTION metadata.ensure_daily_partition(regclass, date, boolean)   FROM PUBLIC;
REVOKE ALL ON FUNCTION metadata.ensure_monthly_partition(regclass, date, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION metadata.apply_partition_policies(regclass, regclass)       FROM PUBLIC;
ALTER FUNCTION metadata.ensure_daily_partition(regclass, date, boolean)
    SECURITY DEFINER SET search_path = pg_catalog, public;
ALTER FUNCTION metadata.ensure_monthly_partition(regclass, date, boolean)
    SECURITY DEFINER SET search_path = pg_catalog, public;
ALTER FUNCTION metadata.apply_partition_policies(regclass, regclass)
    SECURITY DEFINER SET search_path = pg_catalog, public;
GRANT EXECUTE ON FUNCTION metadata.ensure_daily_partition(regclass, date, boolean)   TO pipeline_user;
GRANT EXECUTE ON FUNCTION metadata.ensure_monthly_partition(regclass, date, boolean) TO pipeline_user;
GRANT EXECUTE ON FUNCTION metadata.apply_partition_policies(regclass, regclass)       TO pipeline_user;

-- RLS en los padres
ALTER TABLE bronze.bronze_ais_position ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS pol_bronze_ais_current ON bronze.bronze_ais_position;
DROP POLICY IF EXISTS pol_bronze_ais_rw      ON bronze.bronze_ais_position;
CREATE POLICY pol_bronze_ais_current ON bronze.bronze_ais_position FOR SELECT
    TO api_user, analyst_user USING (position_ts <= now());
CREATE POLICY pol_bronze_ais_rw ON bronze.bronze_ais_position FOR ALL
    TO pipeline_user, dbt_user USING (true) WITH CHECK (true);

ALTER TABLE gold.fact_vessel_voyage ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS pol_fact_voyage_current ON gold.fact_vessel_voyage;
DROP POLICY IF EXISTS pol_fact_voyage_rw      ON gold.fact_vessel_voyage;
CREATE POLICY pol_fact_voyage_current ON gold.fact_vessel_voyage FOR SELECT
    TO api_user, analyst_user USING (start_ts <= now());
CREATE POLICY pol_fact_voyage_rw ON gold.fact_vessel_voyage FOR ALL
    TO pipeline_user, dbt_user USING (true) WITH CHECK (true);

-- Sustituye al stub de D2. Idempotente: se llama en cada mantenimiento.
CREATE OR REPLACE FUNCTION metadata.apply_partition_policies(
    p_part   regclass,
    p_parent regclass
) RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_schema    text;
    v_part_name text;
    v_key_col   text;
    v_pol_sel   text;
    v_pol_rw    text;
BEGIN
    SELECT n.nspname, c.relname INTO v_schema, v_part_name
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = p_part;
    IF v_schema IS NULL THEN
        RAISE EXCEPTION 'La partición % no existe', p_part;
    END IF;

    SELECT a.attname INTO v_key_col
      FROM pg_partitioned_table pt
      JOIN pg_attribute a ON a.attrelid = pt.partrelid AND a.attnum = pt.partattrs[0]
     WHERE pt.partrelid = p_parent;
    IF v_key_col IS NULL THEN
        RAISE EXCEPTION '% no es una tabla particionada por fecha', p_parent;
    END IF;

    EXECUTE format('REVOKE ALL ON %s FROM api_user, analyst_user', p_part::text);
    EXECUTE format('REVOKE ALL ON %s FROM PUBLIC',                 p_part::text);
    EXECUTE format('ALTER TABLE %s ENABLE ROW LEVEL SECURITY',     p_part::text);

    v_pol_sel := left(format('pol_%s_current', v_part_name), 63);
    v_pol_rw  := left(format('pol_%s_rw',      v_part_name), 63);
    EXECUTE format('DROP POLICY IF EXISTS %I ON %s', v_pol_sel, p_part::text);
    EXECUTE format('DROP POLICY IF EXISTS %I ON %s', v_pol_rw,  p_part::text);
    EXECUTE format(
        'CREATE POLICY %I ON %s FOR SELECT TO api_user, analyst_user USING (%I <= now())',
        v_pol_sel, p_part::text, v_key_col);
    EXECUTE format(
        'CREATE POLICY %I ON %s FOR ALL TO pipeline_user, dbt_user USING (true) WITH CHECK (true)',
        v_pol_rw, p_part::text);
END $$;

-- Vista segura: único punto de entrada para la API
CREATE OR REPLACE VIEW gold.v_fact_vessel_voyage_current
WITH (security_barrier = true) AS
SELECT track_id, mmsi, vessel_name, vessel_type, start_ts, end_ts,
       duration_seconds, total_distance_km, avg_speed_knots, max_speed_knots,
       num_positions, start_latitude, start_longitude, end_latitude,
       end_longitude, last_ingestion_run_id, created_at
FROM gold.fact_vessel_voyage
WHERE start_ts <= now();

ALTER VIEW gold.v_fact_vessel_voyage_current OWNER TO maritime_user;
REVOKE ALL ON gold.v_fact_vessel_voyage_current FROM PUBLIC, api_user, analyst_user;
GRANT SELECT ON gold.v_fact_vessel_voyage_current TO api_user, analyst_user;

-- Aplicar a las DEFAULT ya existentes
SELECT metadata.apply_partition_policies(
    'bronze.bronze_ais_position_default'::regclass,
    'bronze.bronze_ais_position'::regclass);
SELECT metadata.apply_partition_policies(
    'gold.fact_vessel_voyage_default'::regclass,
    'gold.fact_vessel_voyage'::regclass);
