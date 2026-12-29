"""Servicio de orquestación de briefings de Fase 10.

Flujo determinista:
eventos -> contexto -> source_hash -> caché -> prompt -> LLM -> validación ->
reintento con errores -> fallback determinista -> upsert en ``gold.briefings``
-> registro en ``metadata.llm_cache``.
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import date, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import text

from intelligence.context_builder import BRIEFING_TYPES, build_context, gfw_attribution_text
from intelligence.db import get_engine
from intelligence.events import detect_events
from intelligence.fallback import generate_fallback
from intelligence.llm_client import (
    PROMPT_VERSION,
    LLMClient,
    LLMResponse,
    LLMUnavailableError,
    compute_cache_key,
    lookup_cache,
    store_cache,
)
from intelligence.validator import parse_json_object, validate_briefing

logger = logging.getLogger(__name__)

PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"
CACHEABLE_STATUSES = ("validated", "validated_fallback")
FALLBACK_MODEL = "deterministic-fallback"
FALLBACK_PROVIDER = "fallback"


def _format_value(value: Any) -> str:
    """Formatea un valor de métrica de forma estable para Markdown."""
    if isinstance(value, float):
        return f"{value:.4f}".rstrip("0").rstrip(".")
    return str(value)


def _load_template(briefing_type: str, prompt_version: str) -> str:
    """Carga la plantilla Markdown versionada del tipo de briefing."""
    if briefing_type not in BRIEFING_TYPES:
        raise ValueError(f"briefing_type inválido: {briefing_type!r}")
    path = PROMPTS_DIR / f"{briefing_type}_{prompt_version}.md"
    if not path.is_file():
        raise FileNotFoundError(f"Plantilla de prompt no encontrada: {path.name}")
    with path.open("r", encoding="utf-8") as handle:
        return handle.read()


def _metrics_table(context: dict[str, Any]) -> str:
    """Genera la tabla Markdown determinista de métricas del contexto."""
    metrics = context.get("source_metrics") or {}
    units = context.get("metric_units") or {}
    lines = ["| Métrica | Valor |", "| :--- | :--- |"]
    for key in sorted(metrics):
        unit = units.get(key)
        value = _format_value(metrics[key])
        display = f"{value} {unit}" if unit else value
        lines.append(f"| `{key}` | {display} |")
    return "\n".join(lines)


def _attribution_instruction(context: dict[str, Any]) -> str:
    """Construye la instrucción de atribución GFW para el prompt."""
    if not context.get("uses_gfw"):
        return "- Si `uses_gfw` es false, `attribution` puede ser null."
    attribution = context.get("attribution") or gfw_attribution_text()
    return (
        "- Atribución GFW obligatoria: en `attribution` incluye literalmente "
        f'"{attribution}". No la omitas ni la parafrasees.'
    )


def _feedback_block(errors: list[str] | None) -> str:
    """Añade al prompt los errores de validación de un intento previo."""
    if not errors:
        return ""
    lines = "\n".join(f"- {error}" for error in errors[:20])
    return (
        "\n## Errores de validación a corregir\n"
        f"{lines}\n"
        "Corrige todos los errores y devuelve únicamente el objeto JSON.\n"
    )


def _render_prompt(
    briefing_type: str,
    context: dict[str, Any],
    feedback: list[str] | None = None,
) -> str:
    """Renderiza la plantilla versionada con boilerplate determinista."""
    template = _load_template(briefing_type, PROMPT_VERSION)
    context_json = json.dumps(
        context, ensure_ascii=False, sort_keys=True, default=str, indent=2
    )
    return template.format(
        prompt_version=PROMPT_VERSION,
        data_interval=str(context.get("data_interval", "")),
        context_json=context_json,
        metrics_table=_metrics_table(context),
        attribution_instruction=_attribution_instruction(context),
        feedback_block=_feedback_block(feedback),
    )


def _compute_source_hash(context: dict[str, Any]) -> str:
    """Calcula sha256 canónico del contexto (para caché e idempotencia)."""
    canonical = json.dumps(
        context, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _briefing_id(
    data_interval: date, briefing_type: str, prompt_version: str, target_id: str | None
) -> str:
    """Calcula un briefing_id determinista para upsert idempotente."""
    raw = f"{data_interval.isoformat()}|{briefing_type}|{prompt_version}|{target_id or ''}"
    return "brf_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _body_md(
    title: str,
    summary_md: str,
    context: dict[str, Any],
    structured_json: dict[str, Any],
) -> str:
    """Genera el Markdown determinista con métricas, atribución y JSON."""
    lines = [
        f"# {title}",
        "",
        summary_md.strip(),
        "",
        "## Métricas",
        _metrics_table(context),
        "",
    ]
    attribution = structured_json.get("attribution") or context.get("attribution")
    if attribution:
        lines.extend([str(attribution), ""])
    pretty_json = json.dumps(
        structured_json, ensure_ascii=False, indent=2, sort_keys=True, default=str
    )
    lines.extend(["```json", pretty_json, "```"])
    return "\n".join(lines)


def _json_value(value: Any) -> Any:
    """Normaliza columnas JSONB devueltas como texto o ya decodificadas."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    """Convierte fechas/timestamps y JSONB a tipos Python serializables."""
    result = dict(row)
    if result.get("data_interval") is not None:
        result["data_interval"] = str(result["data_interval"])
    if isinstance(result.get("generated_at"), datetime):
        result["generated_at"] = result["generated_at"].isoformat()
    for key in ("structured_json", "source_metrics", "event_ids", "validation_errors"):
        if key in result:
            result[key] = _json_value(result[key])
    return result


def _load_briefing(briefing_id: str) -> dict[str, Any] | None:
    """Carga una fila de ``gold.briefings`` por ``briefing_id``."""
    query = text(
        """
        SELECT briefing_id, briefing_type, data_interval, target_id, title,
               body_md, structured_json, model, provider, prompt_version,
               source_metrics, event_ids, status, validation_errors,
               attribution, generated_at
        FROM gold.briefings
        WHERE briefing_id = :briefing_id
        """
    )
    with get_engine().begin() as conn:
        row = conn.execute(query, {"briefing_id": briefing_id}).mappings().first()
    return _serialize_row(dict(row)) if row else None


def _load_cached_briefing(cache_key: str) -> dict[str, Any] | None:
    """Devuelve un briefing cacheado si está validado y vigente."""
    entry = lookup_cache(cache_key)
    if not entry or not entry.get("briefing_id"):
        return None
    cached = _load_briefing(str(entry["briefing_id"]))
    if cached and cached.get("status") in CACHEABLE_STATUSES:
        logger.info("Cache hit LLM: briefing_id=%s", cached["briefing_id"])
        return cached
    return None


def _event_matches_target(event: dict[str, Any], target_id: str) -> bool:
    """Comprueba si un evento referencia el ``target_id`` solicitado."""
    metrics = event.get("metrics_json") or {}
    if isinstance(metrics, str):
        metrics = _json_value(metrics)
    candidates = [
        event.get("event_id"), event.get("port_id"), event.get("vessel_id"),
        event.get("mmsi"), metrics.get("anomaly_id"), metrics.get("source_id"),
    ]
    return any(value is not None and str(value) == target_id for value in candidates)


def _events_for_target(events: list[dict[str, Any]], target_id: str | None) -> list[dict[str, Any]]:
    """Filtra eventos por ``target_id`` si se especificó."""
    if not target_id:
        return events
    matched = [event for event in events if _event_matches_target(event, target_id)]
    if not matched:
        logger.warning("target_id=%s sin eventos coincidentes; se usan todos", target_id)
        return events
    return matched


def _attempt_llm(
    client: LLMClient,
    prompt: str,
    briefing_type: str,
    context: dict[str, Any],
    source_hash: str,
) -> tuple[dict[str, Any] | None, LLMResponse | None, list[str]]:
    """Llama al LLM y valida su respuesta; devuelve datos o errores."""
    try:
        response = client.generate(
            prompt, briefing_type=briefing_type, source_hash=source_hash,
            prompt_version=PROMPT_VERSION,
        )
    except LLMUnavailableError as exc:
        return None, None, [str(exc)]
    if response.status == "cache_hit":
        return None, response, ["cache_hit_sin_respuesta"]
    result = validate_briefing(response.text, context)
    if not result.valid:
        return None, response, result.errors
    return parse_json_object(response.text), response, []


def _fallback_outcome(
    briefing_type: str, context: dict[str, Any], prior_errors: list[str]
) -> tuple[dict[str, Any], str, str, str, list[str] | None]:
    """Aplica el fallback determinista, lo valida y conserva errores previos."""
    structured = generate_fallback(briefing_type, context)
    result = validate_briefing(structured, context)
    if result.valid:
        return (
            structured, "validated_fallback", FALLBACK_MODEL, FALLBACK_PROVIDER,
            prior_errors or None,
        )
    errors = prior_errors + result.errors
    return structured, "failed", FALLBACK_MODEL, FALLBACK_PROVIDER, errors


def _generate_structured(
    briefing_type: str,
    context: dict[str, Any],
    source_hash: str,
    force_refresh: bool = False,
) -> tuple[dict[str, Any], str, str, str, list[str] | None]:
    """Orquesta LLM + validación + 1 reintento + fallback determinista.

    Args:
        briefing_type: Tipo de briefing a generar.
        context: Contexto trazable con métricas y entidades.
        source_hash: Hash canónico del contexto (para caché del cliente).
        force_refresh: Si es True, ignora la caché y fuerza una llamada LLM.
    """
    client = LLMClient()
    prompt = _render_prompt(briefing_type, context)
    # None desactiva el lookup interno de caché del cliente LLM.
    client_hash = None if force_refresh else source_hash
    structured, response, errors = _attempt_llm(
        client, prompt, briefing_type, context, client_hash
    )
    if structured is not None and response is not None:
        return structured, "validated", response.model, response.provider, None
    if response is not None and errors:
        retry_prompt = _render_prompt(briefing_type, context, feedback=errors)
        structured, response, retry_errors = _attempt_llm(
            client, retry_prompt, briefing_type, context, client_hash
        )
        if structured is not None and response is not None:
            return structured, "validated", response.model, response.provider, None
        errors = retry_errors or errors
    return _fallback_outcome(briefing_type, context, errors)


def _persist_briefing(
    *,
    briefing_id: str,
    briefing_type: str,
    data_interval: date,
    target_id: str | None,
    title: str,
    body_md: str,
    structured_json: dict[str, Any],
    model: str,
    provider: str,
    prompt_version: str,
    source_metrics: dict[str, Any],
    event_ids: list[str],
    status: str,
    validation_errors: list[str] | None,
    attribution: str | None,
) -> dict[str, Any]:
    """Realiza el UPSERT idempotente en ``gold.briefings``."""
    query = text(
        """
        INSERT INTO gold.briefings (
            briefing_id, briefing_type, data_interval, target_id, title, body_md,
            structured_json, model, provider, prompt_version, source_metrics,
            event_ids, status, validation_errors, attribution, generated_at
        ) VALUES (
            :briefing_id, :briefing_type, :data_interval, :target_id, :title,
            :body_md, CAST(:structured_json AS jsonb), :model, :provider,
            :prompt_version, CAST(:source_metrics AS jsonb),
            CAST(:event_ids AS jsonb), :status, CAST(:validation_errors AS jsonb),
            :attribution, now()
        )
        ON CONFLICT (data_interval, briefing_type, prompt_version, (COALESCE(target_id, '')))
        DO UPDATE SET
            title = EXCLUDED.title,
            body_md = EXCLUDED.body_md,
            structured_json = EXCLUDED.structured_json,
            model = EXCLUDED.model,
            provider = EXCLUDED.provider,
            source_metrics = EXCLUDED.source_metrics,
            event_ids = EXCLUDED.event_ids,
            status = EXCLUDED.status,
            validation_errors = EXCLUDED.validation_errors,
            attribution = EXCLUDED.attribution,
            generated_at = now()
        RETURNING briefing_id, briefing_type, data_interval, target_id, title,
                  body_md, structured_json, model, provider, prompt_version,
                  source_metrics, event_ids, status, validation_errors,
                  attribution, generated_at
        """
    )
    params = {
        "briefing_id": briefing_id,
        "briefing_type": briefing_type,
        "data_interval": data_interval,
        "target_id": target_id,
        "title": title,
        "body_md": body_md,
        "structured_json": json.dumps(structured_json, ensure_ascii=False, default=str),
        "model": model,
        "provider": provider,
        "prompt_version": prompt_version,
        "source_metrics": json.dumps(source_metrics, ensure_ascii=False, default=str),
        "event_ids": json.dumps(event_ids, ensure_ascii=False),
        "status": status,
        "validation_errors": (
            json.dumps(validation_errors, ensure_ascii=False)
            if validation_errors is not None else None
        ),
        "attribution": attribution,
    }
    with get_engine().begin() as conn:
        row = conn.execute(query, params).mappings().one()
    return _serialize_row(dict(row))


def generate_briefing(
    briefing_type: str,
    data_interval: date,
    target_id: str | None = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    """Genera (o reutiliza de caché) un briefing trazable y lo persiste.

    Args:
        briefing_type: ``daily_ops``, ``anomaly_explain`` o ``reconciliation_summary``.
        data_interval: Día UTC de los datos.
        target_id: Puerto, buque, MMSI o evento objetivo (opcional).
        force_refresh: Si es True, ignora la caché y fuerza una llamada LLM
            (útil para regenerar un briefing fallback cuando el proveedor
            vuelve a estar disponible). Default False.

    Returns:
        Fila persistida de ``gold.briefings`` como diccionario serializable.

    Raises:
        ValueError: Si ``briefing_type`` no es válido.
    """
    if briefing_type not in BRIEFING_TYPES:
        raise ValueError(
            f"briefing_type inválido: {briefing_type!r}. "
            f"Valores permitidos: {', '.join(BRIEFING_TYPES)}"
        )
    events = _events_for_target(detect_events(data_interval), target_id)
    context = build_context(briefing_type, data_interval, events)
    if target_id:
        context["target_id"] = target_id
    source_hash = _compute_source_hash(context)
    cache_key = compute_cache_key(PROMPT_VERSION, briefing_type, source_hash)
    cached = None if force_refresh else _load_cached_briefing(cache_key)
    if cached is not None:
        return cached
    structured, status, model, provider, validation_errors = _generate_structured(
        briefing_type, context, source_hash, force_refresh=force_refresh
    )
    title = str(structured["title"])
    summary_md = str(structured["summary_md"])
    body_md = _body_md(title, summary_md, context, structured)
    event_ids = [str(e) for e in structured.get("event_ids", [])]
    attribution = structured.get("attribution") or context.get("attribution")
    briefing_id = _briefing_id(data_interval, briefing_type, PROMPT_VERSION, target_id)
    row = _persist_briefing(
        briefing_id=briefing_id,
        briefing_type=briefing_type,
        data_interval=data_interval,
        target_id=target_id,
        title=title,
        body_md=body_md,
        structured_json=structured,
        model=model,
        provider=provider,
        prompt_version=PROMPT_VERSION,
        source_metrics=context.get("source_metrics") or {},
        event_ids=event_ids,
        status=status,
        validation_errors=validation_errors,
        attribution=str(attribution) if attribution else None,
    )
    store_cache(
        cache_key,
        prompt_version=PROMPT_VERSION,
        briefing_type=briefing_type,
        source_hash=source_hash,
        briefing_id=row["briefing_id"],
    )
    logger.info(
        "Briefing %s persistido: id=%s tipo=%s status=%s provider=%s model=%s",
        data_interval.isoformat(), row["briefing_id"], briefing_type,
        status, provider, model,
    )
    return row
