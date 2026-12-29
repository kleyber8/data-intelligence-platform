# 🧠 Fase 10 — Capa de Inteligencia (LLM)

**Estado:** cerrada el 2026-12-21 · **Tag:** `v0.10.0-intelligence-layer` · rama `feat/phase10-intelligence-layer`.

## 1. Principio rector

El LLM **no es fuente de verdad**. Solo sintetiza y explica métricas deterministas ya calculadas en Gold y Reconciliation. El pipeline permanece *Local-First* y la capa de inteligencia es **aditiva**: si falla el proveedor LLM o se agota la cuota, el DAG 08 degrada a un generador determinista y **no bloquea** los DAGs 01-07 (NOAA, GFW, Silver y Gold).

> **Datos proporcionados por Global Fishing Watch** — *Data provided by Global Fishing Watch*

## 2. Arquitectura y flujo

```
Gold / Reconciliation (métricas deterministas)
        │
        ▼
intelligence/events.py        detección determinista (top-K, umbrales)
        │  upsert idempotente
        ▼
gold.intelligence_events
        │
        ▼
intelligence/context_builder.py   JSON compacto + trazable (source_metrics, IDs, uses_gfw)
        │
        ▼
source_hash → metadata.llm_cache  (hit ⇒ reutilizar briefing, sin llamar al LLM)
        │ miss
        ▼
intelligence/prompts/*_v2.md      boilerplate determinista (fecha, tabla de métricas, atribución)
        │
        ▼
intelligence/llm_client.py        Gemini 3.5 Flash Lite → GLM-4.7-Flash (fallback)
        │ tokens / latencia / circuit breaker → metadata.llm_runs
        ▼
intelligence/validator.py         JSON Schema estricto + grounding B+C
        │  1 reintento con errores de validación
        ▼
intelligence/fallback.py          plantilla determinista (validated_fallback)
        │
        ▼
intelligence/service.py           UPSERT en gold.briefings (+ caché)
        │
        ├── Airflow DAG 08 (diario, 06:00 UTC)
        ├── FastAPI: GET /briefings, GET /briefings/{id}, GET /intelligence/events
        └── Streamlit: dashboards/intelligence_viewer.py (HTTP, solo GET)
```

## 3. Esquema de datos (DDL aditivo)

Archivo: `docker/postgres/init/05_phase10_intelligence.sql` · grants: `06_phase10_api_grants.sql`.

| Tabla | Clave | Contenido |
| :--- | :--- | :--- |
| `gold.intelligence_events` | `event_id` | `event_type`, `severity`, `port_id`, `vessel_id`, `mmsi`, `occurred_at`, `metrics_json`, `source`, `attribution`. Índices por `(occurred_at DESC, event_type)` y `source`. |
| `gold.briefings` | `briefing_id` | `briefing_type`, `data_interval`, `target_id`, `title`, `body_md`, `structured_json`, `model`, `provider`, `prompt_version`, `source_metrics`, `event_ids`, `status`, `validation_errors`, `attribution`, `generated_at`. Única `(data_interval, briefing_type, prompt_version, COALESCE(target_id,''))`. |
| `metadata.llm_runs` | `llm_run_id` | Proveedor, modelo, `prompt_version`, `input_tokens`, `output_tokens`, `cost_estimate`, `latency_ms`, `status`, `error_message` sanitizado. |
| `metadata.llm_cache` | `cache_key` | `sha256(prompt_version|briefing_type|source_hash)`, `briefing_id`, `created_at`, `expires_at` (TTL configurable). |

Estados de briefing: `validated` (LLM validado), `validated_fallback` (plantilla determinista), `needs_review`, `failed`. Por defecto la API expone solo `validated` y `validated_fallback`.

**Permisos:** `api_user` recibe `SELECT` únicamente sobre `gold.briefings` y `gold.intelligence_events`; **no** tiene acceso a `metadata.llm_runs` ni `metadata.llm_cache`.

## 4. Tipos de briefing y plantillas

| Tipo | Propósito | Prompt versionado |
| :--- | :--- | :--- |
| `daily_ops` | Briefing operativo diario global (congestión, anomalías, reconciliación). | `daily_ops_v1.md`, `daily_ops_v2.md` |
| `anomaly_explain` | Explicación individual de una anomalía (`target_id`). | `anomaly_explain_v1.md`, `anomaly_explain_v2.md` |
| `reconciliation_summary` | Resumen NOAA vs GFW (`both_agree`, `noaa_only`, `gfw_only`, `both_disagree`). | `reconciliation_summary_v1.md`, `reconciliation_summary_v2.md` |

**v2** añade la extensión objetivo decidida: `summary_md` de **150 a 300 palabras** en español, tono técnico-operativo. El resto del `body_md` (tabla de métricas, atribución y bloque JSON) se genera por código, no por el LLM.

Contrato estricto de salida del LLM (únicamente JSON, sin texto extra):

```json
{
  "title": "string",
  "summary_md": "string",
  "cited_metrics": [{"key": "string", "value": 0, "unit": "string o null"}],
  "event_ids": ["string"],
  "attribution": "string o null"
}
```

## 5. Validación B+C y fallback

`intelligence/validator.py` aplica:

1. **JSON Schema estricto** (`additionalProperties: false`, claves obligatorias y tipos).
2. **Grounding numérico:** cada `cited_metrics[i].key` debe existir en `source_metrics`; el `value` debe ser exacto (enteros) o estar dentro de `LLM_NUMERIC_TOLERANCE_PCT` (default 0,5 % en porcentajes).
3. **Grounding de entidades:** cada `event_id` debe pertenecer al contexto; `port_id`, `vessel_id` y `mmsi` citados deben aparecer en `source_metrics`/contexto.
4. **Atribución GFW obligatoria** cuando `uses_gfw=true`, con el literal `Data provided by Global Fishing Watch`.
5. **Anti-alucinación / anti-fuga:** se rechazan patrones `AIza…`, `eyJ…`, `Bearer …`, `api_key=`, `token=`, y de instrucciones tipo *ignore previous*.

Flujo: si la validación falla, se reenvía el prompt con los errores (1 reintento). Si vuelve a fallar —o ningún proveedor responde— `intelligence/fallback.py` genera el mismo esquema con métricas reales y persiste `validated_fallback`. **Nunca se deja al sistema sin briefing.**

## 6. Proveedores, caché y optimización

- **Primario:** Gemini (AI Studio), modelo `gemini-3.5-flash-lite`. La familia 2.5 devuelve 404 para cuentas nuevas (verificado 2026-12-21).
- **Fallback:** Z.ai GLM-4.7-Flash vía SDK OpenAI-compatible (`ZAI_API_BASE_URL`).
- **Reglas:** timeout 20 s, `temperature=0.1`, `max_output_tokens=900`, 1 reintento con `Retry-After`, circuit breaker (3 fallos / 120 s), presupuesto diario 200.000 tokens, coste estimado en `llm_runs`.
- **Caché:** `metadata.llm_cache` por `sha256(prompt_version|briefing_type|source_hash)`; si hay hit validado vigente, se reutiliza el `briefing_id` sin llamar al LLM. `generate_briefing(..., force_refresh=True)` fuerza regeneración (backward-compatible) sin borrar filas.
- **Boilerplate determinista:** fecha, tabla de métricas, atribución y JSON los construye el servicio; el LLM redacta solo `summary_md`. Contexto limitado a `top-K=5` eventos.

## 7. DAG 08 y endpoints

**DAG 08** (`dag_08_intelligence.py`): `schedule="0 6 * * *"`, `max_active_runs=1`, `retries=1`, `execution_timeout` por tarea, `pool="postgres_write"` en escrituras.

`wait_gold_ready → detect_events → generate_briefings → validate_outputs → publish_summary`

Parámetros de `dag_run.conf` documentados en `doc_md`: `data_interval`, `briefing_types`, `top_k`. No usa `ExternalTaskSensor` inverso: un fallo del LLM nunca bloquea los DAGs 01-07.

**FastAPI** (routers sin prefijo, headers globales `X-Data-Source` / `X-GFW-Attribution` intactos):

| Método | Ruta | Descripción |
| :--- | :--- | :--- |
| GET | `/briefings` | Filtros `briefing_type`, `status`, paginación `limit`/`offset`. Default: solo validados. |
| GET | `/briefings/{briefing_id}` | Detalle; 404 si no existe. |
| GET | `/intelligence/events` | Filtros `event_type`, `severity`, paginación. |
| POST | `/intelligence/briefings/generate` | Generación manual, protegida con JWT (parámetros cerrados). |

## 8. Visor visual

`dashboards/intelligence_viewer.py` — Streamlit + Tailwind, **solo GET por HTTP** a `INTELLIGENCE_API_URL` (default `http://localhost:8000`). Dos pestañas: *Briefings* (filtros por tipo/estado, detalle Markdown + JSON) y *Eventos de inteligencia* (dataframe filtrable y `metrics_json`). Incluye estados loading/empty/error, badges de estado y atribución GFW visible en hero, tabla, detalle y eventos. No construye el dashboard BI completo (diferido a la etapa Snowflake con Tableau/Power BI).

```bash
streamlit run dashboards/intelligence_viewer.py
```

## 9. Seguridad

- Ninguna credencial en código, commits, logs, BD, prompts ni UI. `.env` no versionado; `.env.example` sin valores.
- Errores y mensajes sanitizados (`***REDACTED***`, `eyJ...M_B`).
- Contexto sin SQL interno ni PII innecesaria; validación anti-prompt-injection.
- Atribución GFW en COMMENT de tablas, briefings, API y visor.
- Auditoría detallada: vector de seguridad (informe independiente).

## 10. Métricas de ejecución (datos reales, 2026-09-30)

| Métrica | Valor |
| :--- | :--- |
| Eventos detectados | 11 (5 `congestion_high`, 5 `speed_anomaly`, 1 `reconciliation_agreement_summary`) |
| Briefings generados | 6 (3 v1 `validated`, 1 v2 `validated`, 2 v2 `validated_fallback`) |
| Llamadas Gemini correctas | 21, latencia media 3.783 ms, 75.258 tokens entrada / 17.308 salida |
| Errores Gemini | 4 × HTTP 503 (alta demanda), 1 timeout, 2 × 404 con modelos 2.5 retirados |
| Errores GLM | 3 × HTTP 401 (`token expired or incorrect`) — credencial a renovar |
| Grounding de cifras | **58/58 (100 %)** de `cited_metrics` coinciden con `source_metrics` |
| Rechazo del validador | 2 respuestas largas con JSON mal formado → rechazo → reintento → `validated_fallback` |
| Entradas de caché | 6, todas con `briefing_id` asociado |
| Extensión `summary_md` (v2 real) | 192 palabras (objetivo 150-300) |
| Degradación | Fallback determinista activado ante 503/401 y ante JSON inválido del LLM |
| Verificación QA / seguridad | `pytest` 32/32 PASS · `ruff` limpio · `dbt test tag:gfw` PASS=11 · DagBag 0 errores · 0 secretos en repo/logs/BD/UI |

## 11. Criterios de cierre

- [x] 4 tablas nuevas + módulo `intelligence/` completo.
- [x] DAG 08 diario, independiente de NOAA/GFW y de los DAGs 01-07.
- [x] API `/briefings`, `/briefings/{id}`, `/intelligence/events` + POST protegido.
- [x] Visor Streamlit/Tailwind consumiendo la API por HTTP.
- [x] Briefing real validado con Gemini sobre datos 2026 (`reconciliation_summary`, v2).
- [x] Validación B+C y fallback determinista probados.
- [x] Seguridad auditada y atribución GFW verificada.
- [x] Documentación, commits y tag `v0.10.0-intelligence-layer`. Sin push.

## 12. Deuda técnica residual

1. **Credencial Z.ai/GLM expirada (401):** renovar `ZAI_API_KEY` por parte del usuario para activar el fallback LLM.
2. **JSON mal formado en respuestas largas:** al pedir 150-300 palabras, Gemini devolvió en dos ocasiones comillas sin escapar dentro de `summary_md`; el validador rechazó correctamente y activó `validated_fallback`. Mejora futura: reforzar la instrucción de escapado JSON o usar *structured output* con esquema nativo.
3. **503 transitorio de Gemini en tier gratuito:** mitigado por el fallback determinista y el circuit breaker; no bloquea los DAGs 01-07.
4. **Auditoría de subagentes por cuota:** las tareas de `security` y `qa-validation` se cortaron por límite de cuota del proveedor de modelos; ambas verificaciones se completaron de forma directa en esta sesión y sus resultados están reflejados aquí.

---

*Documento mantenido bajo el esquema: problema → alternativas → decisión → justificación → consecuencias.*
