-- ============================================================
-- Fase 9.1 — Estructuras GFW (FUENTE COMPLEMENTARIA)
-- NO modifica ninguna tabla/dag del pipeline NOAA (Fase 9 cerrada).
-- Particionado mensual; esquemas propios hasta Gold.
-- ATRIBUCIÓN: Data provided by Global Fishing Watch
-- ============================================================

CREATE SCHEMA IF NOT EXISTS silver_gfw;
CREATE SCHEMA IF NOT EXISTS gold_gfw;
CREATE SCHEMA IF NOT EXISTS reconciliation;

COMMENT ON SCHEMA silver_gfw IS 'Data provided by Global Fishing Watch';
COMMENT ON SCHEMA gold_gfw IS 'Data provided by Global Fishing Watch';
COMMENT ON SCHEMA reconciliation IS 'NOAA + Global Fishing Watch reconciliation';

-- ---------- metadata.gfw_runs (separado de NOAA) ----------
CREATE TABLE IF NOT EXISTS metadata.gfw_runs (
    gfw_run_id       UUID PRIMARY KEY,
    endpoint         VARCHAR(40)  NOT NULL,
    source_url       TEXT         NOT NULL,
    date_range_start DATE         NOT NULL,
    date_range_end   DATE         NOT NULL,
    rows_ingested    INTEGER      NOT NULL DEFAULT 0,
    checksum_sha256  CHAR(64)     NOT NULL,   -- clave determinista endpoint+ventana
    content_sha256   CHAR(64),               -- SHA-256 real del JSON descargado
    status           VARCHAR(20)  NOT NULL DEFAULT 'landed',
    error_message    TEXT,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_gfw_runs_checksum
    ON metadata.gfw_runs (checksum_sha256);
CREATE INDEX IF NOT EXISTS idx_gfw_runs_endpoint
    ON metadata.gfw_runs (endpoint, date_range_start DESC);

-- ---------- Cuarentena GFW (separada de NOAA) ----------
CREATE TABLE IF NOT EXISTS quarantine.gfw_quarantine_records (
    record_id         BIGSERIAL PRIMARY KEY,
    event_id          TEXT,
    failure_reason    TEXT NOT NULL,
    quality_rule      VARCHAR(100) NOT NULL,
    gfw_run_id        UUID NOT NULL,
    original_payload  JSONB NOT NULL,
    quarantine_ts     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_gfw_quarantine_run
    ON quarantine.gfw_quarantine_records (gfw_run_id);

-- ---------- Función de particiones mensuales GFW ----------
CREATE OR REPLACE FUNCTION metadata.ensure_gfw_monthly_partition(
    p_parent regclass,
    p_month  date
) RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_schema text; v_rel text; v_first date; v_part text; v_start timestamptz; v_end timestamptz;
BEGIN
    SELECT n.nspname, c.relname INTO v_schema, v_rel
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=p_parent;
    v_first := date_trunc('month', p_month)::date;
    v_part  := format('%I.%I', v_schema, v_rel || '_' || to_char(v_first, 'YYYY_MM'));
    IF to_regclass(v_part) IS NOT NULL THEN RETURN 'exists'; END IF;
    v_start := (v_first::timestamp AT TIME ZONE 'UTC');
    v_end   := ((v_first + INTERVAL '1 month')::timestamp AT TIME ZONE 'UTC');
    EXECUTE format('CREATE TABLE %s PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                   v_part, p_parent::text, v_start, v_end);
    RETURN 'created';
END $$;

-- ---------- Bronze GFW: eventos ----------
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_port_visits (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    event_id TEXT NOT NULL,
    vessel_id TEXT,
    port_id TEXT,
    port_name TEXT,
    country_iso3 TEXT,
    event_type TEXT NOT NULL DEFAULT 'PORT_VISIT',
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    confidence INTEGER,
    distance_to_shore_km DOUBLE PRECISION,
    distance_to_port_km DOUBLE PRECISION,
    regions JSONB,
    raw_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_port_visits_pk PRIMARY KEY (start_ts, record_id)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_fishing_events (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    event_id TEXT NOT NULL,
    vessel_id TEXT,
    event_type TEXT NOT NULL DEFAULT 'FISHING',
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    fishing_hours DOUBLE PRECISION,
    total_distance_km DOUBLE PRECISION,
    avg_speed_knots DOUBLE PRECISION,
    regions JSONB,
    raw_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_fishing_events_pk PRIMARY KEY (start_ts, record_id)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_encounters (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    event_id TEXT NOT NULL,
    vessel_id TEXT,
    vessel_id_2 TEXT,
    event_type TEXT NOT NULL DEFAULT 'ENCOUNTER',
    encounter_type TEXT,
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    regions JSONB,
    raw_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_encounters_pk PRIMARY KEY (start_ts, record_id)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_loitering (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    event_id TEXT NOT NULL,
    vessel_id TEXT,
    event_type TEXT NOT NULL DEFAULT 'LOITERING',
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    regions JSONB,
    raw_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_loitering_pk PRIMARY KEY (start_ts, record_id)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_gaps (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    event_id TEXT NOT NULL,
    vessel_id TEXT,
    event_type TEXT NOT NULL DEFAULT 'GAP',
    start_ts TIMESTAMPTZ NOT NULL,
    end_ts TIMESTAMPTZ,
    lat_start DOUBLE PRECISION,
    lon_start DOUBLE PRECISION,
    lat_end DOUBLE PRECISION,
    lon_end DOUBLE PRECISION,
    intentional BOOLEAN,
    is_closed BOOLEAN,
    regions JSONB,
    raw_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_gaps_pk PRIMARY KEY (start_ts, record_id)
) PARTITION BY RANGE (start_ts);

CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_vessels (
    record_id BIGSERIAL NOT NULL,
    gfw_run_id UUID NOT NULL,
    ingestion_row_id UUID NOT NULL,
    vessel_id TEXT NOT NULL,
    ssvid TEXT,
    imo TEXT,
    name TEXT,
    flag TEXT,
    vessel_type TEXT,
    gt DOUBLE PRECISION,
    dwt DOUBLE PRECISION,
    raw_payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT bronze_gfw_vessels_pk PRIMARY KEY (vessel_id, record_id)
);

-- Particiones DEFAULT (deben permanecer vacías)
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_port_visits_default
    PARTITION OF bronze.bronze_gfw_port_visits DEFAULT;
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_fishing_events_default
    PARTITION OF bronze.bronze_gfw_fishing_events DEFAULT;
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_encounters_default
    PARTITION OF bronze.bronze_gfw_encounters DEFAULT;
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_loitering_default
    PARTITION OF bronze.bronze_gfw_loitering DEFAULT;
CREATE TABLE IF NOT EXISTS bronze.bronze_gfw_gaps_default
    PARTITION OF bronze.bronze_gfw_gaps DEFAULT;

-- Índices en padres (se propagan a particiones)
CREATE INDEX IF NOT EXISTS idx_gfw_pv_run ON bronze.bronze_gfw_port_visits (gfw_run_id);
CREATE INDEX IF NOT EXISTS idx_gfw_pv_vessel ON bronze.bronze_gfw_port_visits (vessel_id, start_ts DESC);
CREATE INDEX IF NOT EXISTS idx_gfw_pv_port ON bronze.bronze_gfw_port_visits (port_id);
CREATE INDEX IF NOT EXISTS idx_gfw_fe_run ON bronze.bronze_gfw_fishing_events (gfw_run_id);
CREATE INDEX IF NOT EXISTS idx_gfw_fe_vessel ON bronze.bronze_gfw_fishing_events (vessel_id, start_ts DESC);
CREATE INDEX IF NOT EXISTS idx_gfw_en_run ON bronze.bronze_gfw_encounters (gfw_run_id);
CREATE INDEX IF NOT EXISTS idx_gfw_lo_run ON bronze.bronze_gfw_loitering (gfw_run_id);
CREATE INDEX IF NOT EXISTS idx_gfw_gap_run ON bronze.bronze_gfw_gaps (gfw_run_id);
CREATE INDEX IF NOT EXISTS idx_gfw_vessels_ssvid ON bronze.bronze_gfw_vessels (ssvid);

-- ---------- Reconciliation: mapeo de puertos y mart base ----------
CREATE TABLE IF NOT EXISTS reconciliation.port_mapping (
    noaa_port_id TEXT PRIMARY KEY,
    gfw_port_id TEXT NOT NULL,
    noaa_port_name TEXT,
    gfw_port_name TEXT,
    distance_km DOUBLE PRECISION,
    name_similarity DOUBLE PRECISION,
    match_method TEXT NOT NULL,
    match_confidence TEXT NOT NULL,
    mapped_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
COMMENT ON TABLE reconciliation.port_mapping IS 'Data provided by Global Fishing Watch (puertos GFW)';

-- La tabla reconciliation_port_visits la materializa dbt (Fase 5 del plan).
