"""Generador determinista de briefings sin LLM (fallback de Fase 10).

Produce exactamente el mismo esquema JSON que el LLM y se apoya solo en
``source_metrics`` + ``top_k_events`` del contexto. Garantiza trazabilidad y
atribución GFW idénticas cuando ``uses_gfw=true``.
"""
from __future__ import annotations

import logging
from typing import Any

from intelligence.context_builder import gfw_attribution_text

logger = logging.getLogger(__name__)

_TITLES = {
    "daily_ops": "Briefing operativo diario",
    "anomaly_explain": "Explicación de anomalías",
    "reconciliation_summary": "Resumen de reconciliación NOAA-GFW",
}


def _format_value(value: Any) -> str:
    """Formatea un valor numérico/string de forma estable para Markdown."""
    if isinstance(value, float):
        return f"{value:.4f}".rstrip("0").rstrip(".")
    return str(value)


def _fallback_title(briefing_type: str, context: dict[str, Any]) -> str:
    """Construye el título determinista del briefing."""
    base = _TITLES.get(briefing_type, f"Briefing {briefing_type}")
    data_interval = context.get("data_interval", "")
    target_id = context.get("target_id")
    suffix = f" — {target_id}" if target_id else ""
    return f"{base} — {data_interval}{suffix}"


def _cited_metrics(
    source_metrics: dict[str, Any], metric_units: dict[str, str]
) -> list[dict[str, Any]]:
    """Convierte todas las métricas fuente al contrato ``cited_metrics``."""
    cited: list[dict[str, Any]] = []
    for key in sorted(source_metrics):
        cited.append(
            {
                "key": key,
                "value": source_metrics[key],
                "unit": metric_units.get(key),
            }
        )
    return cited


def _summary_lines(
    briefing_type: str,
    context: dict[str, Any],
    source_metrics: dict[str, Any],
    metric_units: dict[str, str],
) -> list[str]:
    """Redacta viñetas deterministas usando solo métricas del contexto."""
    data_interval = context.get("data_interval", "")
    lines = [
        f"Periodo UTC: {data_interval}. Tipo de briefing: `{briefing_type}`.",
        "Resumen determinista generado sin LLM a partir de `source_metrics`.",
    ]
    for key in sorted(source_metrics)[:8]:
        unit = metric_units.get(key)
        unit_text = f" {unit}" if unit else ""
        lines.append(f"- `{key}`: {_format_value(source_metrics[key])}{unit_text}.")
    events = context.get("top_k_events") or []
    if events:
        lines.append(f"- Eventos top-K en contexto: {len(events)}.")
        for event in events[:3]:
            target = event.get("port_id") or event.get("vessel_id") or event.get("mmsi")
            target_text = f" sobre `{target}`" if target else ""
            lines.append(
                f"- Evento `{event.get('event_id')}` ({event.get('event_type')}, "
                f"severidad {event.get('severity')}){target_text}."
            )
    else:
        lines.append("- Sin eventos top-K en el contexto.")
    return lines


def generate_fallback(briefing_type: str, context: dict[str, Any]) -> dict[str, Any]:
    """Genera un briefing determinista con el contrato JSON exacto.

    Args:
        briefing_type: Tipo de briefing (``daily_ops``, ``anomaly_explain``
            o ``reconciliation_summary``).
        context: Contexto trazable generado por ``build_context``.

    Returns:
        Diccionario con las claves ``title``, ``summary_md``,
        ``cited_metrics``, ``event_ids`` y ``attribution``.
    """
    source_metrics = dict(context.get("source_metrics") or {})
    metric_units = dict(context.get("metric_units") or {})
    cited_metrics = _cited_metrics(source_metrics, metric_units)
    ids = context.get("ids") or {}
    event_ids = list(dict.fromkeys(str(e) for e in (ids.get("event_ids") or [])))
    if not event_ids:
        event_ids = list(
            dict.fromkeys(
                str(e["event_id"])
                for e in (context.get("top_k_events") or [])
                if e.get("event_id")
            )
        )
    attribution: str | None = None
    if bool(context.get("uses_gfw")):
        attribution = str(context.get("attribution") or gfw_attribution_text())
    summary = "\n".join(
        _summary_lines(briefing_type, context, source_metrics, metric_units)
    )
    result = {
        "title": _fallback_title(briefing_type, context),
        "summary_md": summary,
        "cited_metrics": cited_metrics,
        "event_ids": event_ids,
        "attribution": attribution,
    }
    logger.info(
        "Fallback determinista %s %s: metricas=%s eventos=%s",
        briefing_type, context.get("data_interval"), len(cited_metrics), len(event_ids),
    )
    return result
