# Briefing operativo diario — prompt_version {prompt_version}

Fecha de datos (UTC): {data_interval}

## Contexto estructurado obligatorio
El siguiente JSON es la única fuente de verdad permitida. Contiene la ventana temporal, las métricas exactas con sus unidades, los IDs autorizados y los eventos top-K:

```json
{context_json}
```

## Tabla determinista de métricas
{metrics_table}

## Reglas de redacción
- Usa EXCLUSIVAMENTE el campo `source_metrics` del contexto. No uses conocimiento externo ni supongas valores ausentes.
- No inventes cifras, puertos, buques, MMSI, fechas ni IDs. Cita solo claves existentes en `source_metrics` y solo `event_id` presentes en `top_k_events`.
- Cada entrada de `cited_metrics` debe copiar exactamente `key`, `value` y `unit` tomados de `source_metrics`/`metric_units`.
- Redacta `summary_md` en español, tono técnico-operativo, con una extensión objetivo de 150 a 300 palabras (mínimo 150, máximo 300). Desarrolla el análisis en varias frases o viñetas, sin tablas propias ni bloques de código.
- `event_ids` debe listar únicamente IDs citados del contexto; usa `[]` si no hay eventos.
- No incluyas secretos, tokens, API keys, SQL ni datos personales.
{attribution_instruction}
{feedback_block}

## Formato de salida (ÚNICAMENTE JSON válido, sin markdown extra)
{{"title": "string", "summary_md": "string", "cited_metrics": [{{"key": "string", "value": 0, "unit": "string o null"}}], "event_ids": ["string"], "attribution": "string o null"}}

Responde ÚNICAMENTE un objeto JSON con las claves `title`, `summary_md`, `cited_metrics`, `event_ids` y `attribution`. No añadas texto antes ni después del JSON.
