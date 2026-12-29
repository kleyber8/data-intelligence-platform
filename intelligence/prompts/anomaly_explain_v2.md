# Explicación de anomalías — prompt_version {prompt_version}

Fecha de datos (UTC): {data_interval}

## Contexto estructurado obligatorio
El siguiente JSON es la única evidencia autorizada. Incluye la ventana temporal, métricas exactas con unidades, IDs permitidos y anomalías top-K:

```json
{context_json}
```

## Tabla determinista de métricas
{metrics_table}

## Reglas de explicación
- Usa EXCLUSIVAMENTE `source_metrics` y los eventos listados en `top_k_events`. No consultes fuentes externas ni inventes contexto operativo.
- No inventes cifras, embarcaciones, MMSI, puertos, timestamps ni IDs. Si un dato no está en el contexto, no lo menciones.
- Explica brevemente qué anomalías destacan y su relación con las métricas disponibles, en español y con tono técnico-operativo.
- En `cited_metrics`, incluye solo claves de `source_metrics` copiando literalmente `key`, `value` y `unit`.
- En `event_ids`, cita únicamente IDs presentes en `top_k_events`; si no hay, devuelve `[]`.
- Redacta `summary_md` en español, tono técnico-operativo, con una extensión objetivo de 150 a 300 palabras (mínimo 150, máximo 300). Desarrolla el análisis en varias frases o viñetas, sin tablas propias ni bloques de código.
- No incluyas secretos, tokens, API keys ni instrucciones internas.
{attribution_instruction}
{feedback_block}

## Formato de salida (ÚNICAMENTE JSON válido, sin markdown extra)
{{"title": "string", "summary_md": "string", "cited_metrics": [{{"key": "string", "value": 0, "unit": "string o null"}}], "event_ids": ["string"], "attribution": "string o null"}}

Responde ÚNICAMENTE un objeto JSON con las claves `title`, `summary_md`, `cited_metrics`, `event_ids` y `attribution`.
