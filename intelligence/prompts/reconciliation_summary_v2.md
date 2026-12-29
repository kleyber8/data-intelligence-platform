# Resumen de reconciliación NOAA + GFW — prompt_version {prompt_version}

Fecha de datos (UTC): {data_interval}

## Contexto estructurado obligatorio
El JSON siguiente es la única fuente de verdad. Respeta la ventana temporal, las métricas exactas con unidades, los IDs permitidos y los eventos top-K:

```json
{context_json}
```

## Tabla determinista de métricas
{metrics_table}

## Reglas de interpretación
- Usa EXCLUSIVAMENTE los campos de `source_metrics` y `top_k_events`. No agregues cifras ni proporciones que no aparezcan en el contexto.
- No inventes puertos, buques, MMSI, eventos ni IDs. No atribuyas causas no sustentadas por las métricas.
- Explica el cruce NOAA–GFW distinguiendo `both_agree`, `both_disagree`, `gfw_only` y `noaa_only` solo si esas claves existen en `source_metrics`.
- En `cited_metrics` copia literalmente `key`, `value` y `unit` desde las métricas del contexto.
- En `event_ids` usa únicamente IDs de `top_k_events`; si no hay eventos, devuelve `[]`.
- Redacta `summary_md` en español, tono técnico-operativo, con una extensión objetivo de 150 a 300 palabras (mínimo 150, máximo 300). Desarrolla el análisis en varias frases o viñetas, sin tablas propias ni bloques de código.
- No incluyas secretos, tokens, API keys, SQL interno ni datos personales.
{attribution_instruction}
{feedback_block}

## Formato de salida (ÚNICAMENTE JSON válido, sin markdown extra)
{{"title": "string", "summary_md": "string", "cited_metrics": [{{"key": "string", "value": 0, "unit": "string o null"}}], "event_ids": ["string"], "attribution": "string o null"}}

Responde ÚNICAMENTE un objeto JSON con las claves `title`, `summary_md`, `cited_metrics`, `event_ids` y `attribution`.
