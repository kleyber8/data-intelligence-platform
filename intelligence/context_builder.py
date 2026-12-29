"""Construcción de contexto compacto y trazable para briefings LLM.

El contexto es la única fuente de verdad que ve el LLM: métricas exactas con
unidades, IDs permitidos y top-K eventos. No incluye secretos, SQL interno ni
PII innecesaria. Los contextos que usan datos GFW activan ``uses_gfw`` y
adjuntan la atribución obligatoria.
"""
from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

from intelligence.db import get_engine
from src.config import settings

logger = logging.getLogger(__name__)

BRIEFING_TYPES = ("daily_ops", "anomaly_explain", "reconciliation_summary")
ANOMALY_TYPES = ("speed_anomaly", "gap_anomaly", "route_deviation")
GFW_ATTRIBUTION_ES = "Datos proporcionados por Global Fishing Watch"


def gfw_attribution_text() -> str:
    """Devuelve la atribución GFW bilingüe sin duplicar el texto español."""
    base = (settings.gfw_attribution or "Data provided by Global Fishing Watch").strip()
    if "Datos proporcionados por Global Fishing Watch" in base:
        return base
    return f"{base} / {GFW_ATTRIBUTION_ES}"


def _day_window(data_interval: date) -> tuple[datetime, datetime]:
    """Devuelve [inicio, fin) del día UTC para ``data_interval``."""
    start = datetime.combine(data_interval, time.min, tzinfo=UTC)
    return start, start + timedelta(days=1)


def _round(value: Any, digits: int = 4) -> float | None:
    """Redondea un valor numérico de forma segura."""
    if value is None:
        return None
    return round(float(value), digits)


def _query_congestion(conn: Connection, start: datetime, end: datetime) -> dict[str, Any]:
    """Métricas agregadas del día desde ``gold.agg_port_congestion``."""
    row = conn.execute(
        text(
            """
            SELECT COUNT(*) AS observations,
                   COUNT(DISTINCT port_id) AS ports_monitored,
                   MAX(congestion_score) AS max_score,
                   AVG(congestion_score) AS avg_score,
                   COUNT(*) FILTER (WHERE congestion_level = 'critical') AS critical_hours,
                   COUNT(*) FILTER (WHERE congestion_level = 'high') AS high_hours
            FROM gold.agg_port_congestion
            WHERE hour >= :start AND hour < :end
            """
        ),
        {"start": start, "end": end},
    ).mappings().one()
    return {
        "observations": int(row["observations"] or 0),
        "ports_monitored": int(row["ports_monitored"] or 0),
        "max_score": _round(row["max_score"]),
        "avg_score": _round(row["avg_score"]),
        "critical_hours": int(row["critical_hours"] or 0),
        "high_hours": int(row["high_hours"] or 0),
    }


def _query_anomalies(conn: Connection, start: datetime, end: datetime) -> dict[str, Any]:
    """Métricas agregadas del día desde ``gold.anomaly_mart``."""
    row = conn.execute(
        text(
            """
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE severity = 'high') AS high_count,
                   COUNT(*) FILTER (WHERE severity = 'medium') AS medium_count,
                   COUNT(*) FILTER (WHERE severity = 'low') AS low_count,
                   COUNT(DISTINCT vessel_id) AS vessels_affected,
                   MAX(score) AS max_score,
                   AVG(score) AS avg_score
            FROM gold.anomaly_mart
            WHERE timestamp >= :start AND timestamp < :end
            """
        ),
        {"start": start, "end": end},
    ).mappings().one()
    return {
        "total": int(row["total"] or 0),
        "high_count": int(row["high_count"] or 0),
        "medium_count": int(row["medium_count"] or 0),
        "low_count": int(row["low_count"] or 0),
        "vessels_affected": int(row["vessels_affected"] or 0),
        "max_score": _round(row["max_score"]),
        "avg_score": _round(row["avg_score"]),
    }


def _query_reconciliation(
    conn: Connection, start: datetime, end: datetime
) -> dict[str, Any]:
    """Métricas agregadas del día desde ``reconciliation.reconciliation_port_visits``."""
    row = conn.execute(
        text(
            """
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE match_status = 'both_agree') AS both_agree,
                   COUNT(*) FILTER (WHERE match_status = 'both_disagree') AS both_disagree,
                   COUNT(*) FILTER (WHERE match_status = 'gfw_only') AS gfw_only,
                   COUNT(*) FILTER (WHERE match_status = 'noaa_only') AS noaa_only,
                   MAX(ABS(delta_hours)) FILTER (WHERE match_status = 'both_agree')
                       AS max_agree_delta_hours
            FROM reconciliation.reconciliation_port_visits
            WHERE COALESCE(noaa_visit_ts, gfw_visit_ts) >= :start
              AND COALESCE(noaa_visit_ts, gfw_visit_ts) < :end
            """
        ),
        {"start": start, "end": end},
    ).mappings().one()
    total = int(row["total"] or 0)
    both_agree = int(row["both_agree"] or 0)
    both_disagree = int(row["both_disagree"] or 0)
    gfw_only = int(row["gfw_only"] or 0)
    noaa_only = int(row["noaa_only"] or 0)
    comparable = both_agree + both_disagree
    return {
        "total_visits": total,
        "both_agree": both_agree,
        "both_disagree": both_disagree,
        "gfw_only": gfw_only,
        "noaa_only": noaa_only,
        "agreement_rate_pct": _round(both_agree / comparable * 100, 4) if comparable else None,
        "both_agree_share_pct": _round(both_agree / total * 100, 4) if total else None,
        "gfw_only_share_pct": _round(gfw_only / total * 100, 4) if total else None,
        "noaa_only_share_pct": _round(noaa_only / total * 100, 4) if total else None,
        "max_agree_delta_hours": _round(row["max_agree_delta_hours"]),
    }


def _anomaly_metric_names() -> dict[str, tuple[str, str]]:
    """Mapea claves crudas de anomalías a (clave pública, unidad)."""
    return {
        "total": ("anomaly_events_total", "count"),
        "high_count": ("anomaly_high_severity", "count"),
        "medium_count": ("anomaly_medium_severity", "count"),
        "low_count": ("anomaly_low_severity", "count"),
        "vessels_affected": ("anomaly_vessels_affected", "vessels"),
        "max_score": ("anomaly_max_score_knots", "knots"),
        "avg_score": ("anomaly_avg_score_knots", "knots"),
    }


def _build_metrics(
    briefing_type: str,
    congestion: dict[str, Any],
    anomalies: dict[str, Any],
    reconciliation: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, str]]:
    """Selecciona las métricas y unidades según el tipo de briefing."""
    metrics: dict[str, Any] = {}
    units: dict[str, str] = {}
    if briefing_type in ("daily_ops", "anomaly_explain"):
        for raw_key, (metric_key, unit) in _anomaly_metric_names().items():
            value = anomalies.get(raw_key)
            if value is not None:
                metrics[metric_key] = value
                units[metric_key] = unit
    if briefing_type in ("daily_ops", "reconciliation_summary"):
        for key, value in reconciliation.items():
            if value is None:
                continue
            metric_key = f"reconciliation_{key}"
            metrics[metric_key] = value
            units[metric_key] = (
                "percent" if key.endswith("_pct")
                else ("hours" if key.endswith("_hours") else "visits")
            )
    if briefing_type == "daily_ops":
        metric_map = {
            "observations": ("congestion_observations", "count"),
            "ports_monitored": ("congestion_ports_monitored", "ports"),
            "max_score": ("congestion_max_score", "score_0_100"),
            "avg_score": ("congestion_avg_score", "score_0_100"),
            "critical_hours": ("congestion_critical_hours", "hours"),
            "high_hours": ("congestion_high_hours", "hours"),
        }
        for raw_key, (metric_key, unit) in metric_map.items():
            value = congestion.get(raw_key)
            if value is not None:
                metrics[metric_key] = value
                units[metric_key] = unit
    return metrics, units


def _normalize_event(event: dict[str, Any]) -> dict[str, Any]:
    """Normaliza un evento (metrics_json puede venir como dict o string JSON)."""
    metrics = event.get("metrics_json", {})
    if isinstance(metrics, str):
        try:
            metrics = json.loads(metrics)
        except json.JSONDecodeError:
            metrics = {}
    occurred = event.get("occurred_at")
    if isinstance(occurred, datetime):
        occurred = occurred.astimezone(UTC).isoformat()
    return {
        "event_id": str(event.get("event_id")),
        "event_type": str(event.get("event_type")),
        "severity": str(event.get("severity")),
        "port_id": event.get("port_id"),
        "vessel_id": event.get("vessel_id"),
        "mmsi": event.get("mmsi"),
        "occurred_at": occurred,
        "source": str(event.get("source")),
        "attribution": event.get("attribution"),
        "metrics": metrics,
    }


def _relevant_events(briefing_type: str, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Filtra los eventos pertinentes al tipo de briefing."""
    normalized = [_normalize_event(event) for event in events]
    if briefing_type == "anomaly_explain":
        return [e for e in normalized if e["event_type"] in ANOMALY_TYPES]
    if briefing_type == "reconciliation_summary":
        return [e for e in normalized if e["source"] in ("reconciliation", "gfw")]
    return normalized


def _select_top_events(
    events: list[dict[str, Any]], top_k: int
) -> list[dict[str, Any]]:
    """Ordena por severidad y recencia y devuelve los ``top_k`` más relevantes."""
    rank = {"critical": 0, "high": 1, "medium": 2, "warning": 3, "low": 4, "info": 5}

    def _sort_key(event: dict[str, Any]) -> tuple[int, float, str]:
        occurred = event["occurred_at"]
        ts = datetime.fromisoformat(str(occurred)).timestamp() if occurred else 0.0
        return (rank.get(event["severity"], 6), -ts, event["event_id"])

    return sorted(events, key=_sort_key)[:top_k]


def _extract_ids(events: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Extrae IDs permitidos (puertos, buques, MMSI y eventos) del contexto."""
    port_ids = sorted({str(e["port_id"]) for e in events if e.get("port_id")})
    vessel_ids = sorted({str(e["vessel_id"]) for e in events if e.get("vessel_id")})
    mmsis = sorted({str(e["mmsi"]) for e in events if e.get("mmsi")})
    event_ids = [e["event_id"] for e in events]
    return {
        "port_ids": port_ids,
        "vessel_ids": vessel_ids,
        "mmsis": mmsis,
        "event_ids": event_ids,
    }


def build_context(
    briefing_type: str,
    data_interval: date,
    events: list[dict[str, Any]],
) -> dict[str, Any]:
    """Construye el contexto JSON compacto y trazable de un briefing.

    Args:
        briefing_type: ``daily_ops``, ``anomaly_explain`` o ``reconciliation_summary``.
        data_interval: Día UTC de los datos.
        events: Eventos detectados para el día (diccionarios de ``events``).

    Returns:
        Diccionario con ``data_interval``, ventana temporal, ``source_metrics``,
        ``metric_units``, IDs, ``top_k_events``, ``uses_gfw`` y ``attribution``.

    Raises:
        ValueError: Si ``briefing_type`` no es uno de los tipos soportados.
    """
    if briefing_type not in BRIEFING_TYPES:
        raise ValueError(
            f"briefing_type inválido: {briefing_type!r}. "
            f"Valores permitidos: {', '.join(BRIEFING_TYPES)}"
        )
    start, end = _day_window(data_interval)
    with get_engine().begin() as conn:
        congestion = _query_congestion(conn, start, end)
        anomalies = _query_anomalies(conn, start, end)
        reconciliation = _query_reconciliation(conn, start, end)
    source_metrics, metric_units = _build_metrics(
        briefing_type, congestion, anomalies, reconciliation
    )
    relevant = _relevant_events(briefing_type, events)
    top_events = _select_top_events(relevant, settings.llm_top_k)
    uses_gfw = any(e["source"] in ("gfw", "reconciliation") for e in relevant)
    if briefing_type in ("daily_ops", "reconciliation_summary"):
        uses_gfw = uses_gfw or reconciliation["total_visits"] > 0
    context = {
        "briefing_type": briefing_type,
        "data_interval": data_interval.isoformat(),
        "temporal_window": {
            "start": start.isoformat(),
            "end": (end - timedelta(seconds=1)).isoformat(),
            "timezone": "UTC",
        },
        "source_metrics": source_metrics,
        "metric_units": metric_units,
        "ids": _extract_ids(top_events),
        "top_k_events": top_events,
        "uses_gfw": uses_gfw,
        "attribution": gfw_attribution_text() if uses_gfw else None,
        "sources": sorted({e["source"] for e in relevant}),
    }
    logger.info(
        "Contexto %s %s: metrics=%s events=%s uses_gfw=%s",
        briefing_type, data_interval.isoformat(), len(source_metrics),
        len(top_events), uses_gfw,
    )
    return context
