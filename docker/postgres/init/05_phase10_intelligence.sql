-- ============================================================
-- Fase 10 — Capa de Inteligencia LLM (DDL 100% aditivo)
-- Solo CREATE ... IF NOT EXISTS / COMMENT. No destructivo.
-- Los eventos y briefings que usen datos GFW incluyen atribución:
--   Data provided by Global Fishing Watch
--   Datos proporcionados por Global Fishing Watch
-- ============================================================

-- ---------- gold.intelligence_events ----------
-- Eventos deterministas detectados sobre Gold/Reconciliation.
CREATE TABLE IF NOT EXISTS gold.intelligence_events (
    event_id      TEXT PRIMARY KEY,
    event_type    TEXT NOT NULL,
    severity      TEXT NOT NULL,
    port_id       TEXT,
    vessel_id     TEXT,
    mmsi          TEXT,
    occurred_at   TIMESTAMPTZ NOT NULL,
    metrics_json  JSONB NOT NULL,
    source        TEXT NOT NULL CHECK (source IN ('noaa', 'gfw', 'reconciliation')),
    attribution   TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_intelligence_events_occurred_type
    ON gold.intelligence_events (occurred_at DESC, event_type);
CREATE INDEX IF NOT EXISTS idx_intelligence_events_source
    ON gold.intelligence_events (source);

COMMENT ON TABLE gold.intelligence_events IS
    'Eventos deterministas para la capa de inteligencia (Fase 10). '
    'Data provided by Global Fishing Watch / Datos proporcionados por Global Fishing Watch '
    'cuando source es gfw o reconciliation.';
COMMENT ON COLUMN gold.intelligence_events.event_id IS
    'sha256(event_type|source_id|occurred_at|data_interval); idempotencia por upsert.';
COMMENT ON COLUMN gold.intelligence_events.metrics_json IS
    'Métricas exactas y trazables del evento (unidades incluidas en las claves o metadatos).';
COMMENT ON COLUMN gold.intelligence_events.attribution IS
    'Atribución obligatoria cuando el evento usa datos GFW: '
    'Data provided by Global Fishing Watch / Datos proporcionados por Global Fishing Watch.';

-- ---------- gold.briefings ----------
-- Briefings LLM validados o generados por fallback determinista.
CREATE TABLE IF NOT EXISTS gold.briefings (
    briefing_id       TEXT PRIMARY KEY,
    briefing_type     TEXT NOT NULL CHECK (
        briefing_type IN ('daily_ops', 'anomaly_explain', 'reconciliation_summary')
    ),
    data_interval     DATE NOT NULL,
    target_id         TEXT,
    title             TEXT NOT NULL,
    body_md           TEXT NOT NULL,
    structured_json   JSONB NOT NULL,
    model             TEXT NOT NULL,
    provider          TEXT NOT NULL,
    prompt_version    TEXT NOT NULL,
    source_metrics    JSONB NOT NULL,
    event_ids         JSONB NOT NULL DEFAULT '[]'::jsonb,
    status            TEXT NOT NULL CHECK (
        status IN ('validated', 'validated_fallback', 'needs_review', 'failed')
    ),
    validation_errors JSONB,
    attribution       TEXT,
    generated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_briefings_idempotency
    ON gold.briefings (data_interval, briefing_type, prompt_version, (COALESCE(target_id, '')));
CREATE INDEX IF NOT EXISTS idx_briefings_generated_status
    ON gold.briefings (generated_at DESC, status);
CREATE INDEX IF NOT EXISTS idx_briefings_type
    ON gold.briefings (briefing_type);

COMMENT ON TABLE gold.briefings IS
    'Briefings trazables de la capa de inteligencia (Fase 10). '
    'Si el briefing usa datos GFW (uses_gfw=true) debe incluir: '
    'Data provided by Global Fishing Watch / Datos proporcionados por Global Fishing Watch.';
COMMENT ON COLUMN gold.briefings.structured_json IS
    'Contrato JSON: title, summary_md, cited_metrics, event_ids, attribution.';
COMMENT ON COLUMN gold.briefings.source_metrics IS
    'Métricas exactas de origen entregadas al LLM/fallback (clave -> valor).';
COMMENT ON COLUMN gold.briefings.attribution IS
    'Atribución visible; obligatoria con datos GFW: '
    'Data provided by Global Fishing Watch / Datos proporcionados por Global Fishing Watch.';

-- ---------- metadata.llm_runs ----------
-- Auditoría de cada llamada a proveedor LLM (sin secretos ni prompts).
CREATE TABLE IF NOT EXISTS metadata.llm_runs (
    llm_run_id     TEXT PRIMARY KEY,
    briefing_type  TEXT,
    provider       TEXT,
    model          TEXT,
    prompt_version TEXT,
    input_tokens   INTEGER DEFAULT 0,
    output_tokens  INTEGER DEFAULT 0,
    cost_estimate  NUMERIC DEFAULT 0,
    latency_ms     INTEGER DEFAULT 0,
    status         TEXT NOT NULL,
    error_message  TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_llm_runs_created_at
    ON metadata.llm_runs (created_at DESC);

COMMENT ON TABLE metadata.llm_runs IS
    'Auditoría de llamadas LLM (tokens, coste estimado, latencia, estado). '
    'Nunca almacena API keys ni prompts completos.';

-- ---------- metadata.llm_cache ----------
-- Caché de briefings por hash de prompt_version + briefing_type + source_hash.
CREATE TABLE IF NOT EXISTS metadata.llm_cache (
    cache_key      TEXT PRIMARY KEY,
    prompt_version TEXT NOT NULL,
    briefing_type  TEXT NOT NULL,
    source_hash    TEXT NOT NULL,
    briefing_id    TEXT,
    created_at     TIMESTAMPTZ DEFAULT now(),
    expires_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_llm_cache_expires_at
    ON metadata.llm_cache (expires_at);

COMMENT ON TABLE metadata.llm_cache IS
    'Caché idempotente de briefings: cache_key = sha256(prompt_version|briefing_type|source_hash). '
    'Un hit validado reutiliza briefing_id sin invocar al LLM.';
