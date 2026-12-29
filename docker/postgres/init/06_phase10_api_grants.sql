-- ============================================================
-- Fase 10 — Grants de solo lectura para la API sobre la capa Gold.
-- Complementa 05_phase10_intelligence.sql: las tablas nuevas creadas
-- después del script de RBAC no quedan cubiertas por los grants iniciales.
-- Idempotente en la práctica: GRANT sobre los mismos privilegios es NO-OP.
-- NO se concede acceso a metadata.llm_runs / metadata.llm_cache.
-- ============================================================

GRANT USAGE ON SCHEMA gold TO api_user;
GRANT SELECT ON gold.briefings TO api_user;
GRANT SELECT ON gold.intelligence_events TO api_user;
