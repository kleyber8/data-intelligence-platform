"""Detección determinista de eventos sobre Gold y Reconciliation.

Origen de datos:
- ``gold.agg_port_congestion`` -> ``congestion_high`` / ``congestion_deviation``.
- ``gold.anomaly_mart`` -> ``speed_anomaly`` / ``gap_anomaly`` / ``route_deviation``.
- ``reconciliation.reconciliation_port_visits`` ->
  ``reconciliation_agreement_summary`` / ``reconciliation_discrepancy``.

Los eventos que usan datos GFW incluyen atribución obligatoria:
"Data provided by Global Fishing Watch" / "Datos proporcionados por Global Fishing Watch".
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection

from intelligence.db import get_engine
from src.config import settings

logger = logging.getLogger(__name__)

ANOMALY_EVENT_TYPES = ("speed_anomaly", "gap_anomaly", "route_deviation")


def _round(value: Any, digits: int = 4) -> float | None:
    """Redondea un valor numérico de forma segura (None -> None)."""
    if value is None:
        return None
    return round(float(value), digits)


def _iso(value: datetime | None) -> str | None:
    """Serializa un timestamp a ISO-8601 UTC de forma determinista."""
    if value is None:
        return None
    return value.astimezone(UTC).isoformat()


def _day_window(data_interval: date) -> tuple[datetime, datetime]:
    """Devuelve [inicio, fin) del día UTC para ``data_interval``."""
    start = datetime.combine(data_interval, time.min, tzinfo=UTC)
    return start, start + timedelta(days=1)


def make_event_id(
    event_type: str,
    source_id: str,
    occurred_at: datetime | str,
    data_interval: date,
) -> str:
    """Calcula un ``event_id`` determinista y estable entre re-ejecuciones.

    Args:
        event_type: Tipo de evento (p. ej. ``congestion_high``).
        source_id: Identificador estable de la fuente (puerto, anomalía, día).
        occurred_at: Timestamp del evento (datetime o ISO string).
        data_interval: Día de datos que originó el evento.

    Returns:
        SHA-256 hexadecimal de ``event_type|source_id|occurred_at|data_interval``.
    """
    occurred = _iso(occurred_at) if isinstance(occurred_at, datetime) else str(occurred_at)
    raw = f"{event_type}|{source_id}|{occurred}|{data_interval.isoformat()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _event(
    *,
    event_type: str,
    source_id: str,
    occurred_at: datetime,
    data_interval: date,
    severity: str,
    metrics: dict[str, Any],
    source: str,
    port_id: str | None = None,
    vessel_id: str | None = None,
    mmsi: str | None = None,
    attribution: str | None = None,
) -> dict[str, Any]:
    """Construye el diccionario homogéneo de un evento de inteligencia."""
    metrics_payload = {"data_interval": data_interval.isoformat(), **metrics}
    return {
        "event_id": make_event_id(event_type, source_id, occurred_at, data_interval),
        "event_type": event_type,
        "severity": severity,
        "port_id": port_id,
        "vessel_id": vessel_id,
        "mmsi": mmsi,
        "occurred_at": occurred_at,
        "metrics_json": metrics_payload,
        "source": source,
        "attribution": attribution,
    }


def _detect_congestion_high(
    conn: Connection, data_interval: date, top_k: int
) -> list[dict[str, Any]]:
    """Detecta puertos con score de congestión diario por encima del umbral."""
    start, end = _day_window(data_interval)
    query = text(
        """
        WITH hourly AS (
            SELECT port_id, port_name, hour, unique_vessels, avg_speed_knots,
                   congestion_score, congestion_level
            FROM gold.agg_port_congestion
            WHERE hour >= :start AND hour < :end
        ), agg AS (
            SELECT
                port_id,
                MAX(port_name) AS port_name,
                MAX(congestion_score) AS max_score,
                AVG(congestion_score) AS avg_score,
                MAX(unique_vessels) AS max_unique_vessels,
                AVG(avg_speed_knots) AS avg_speed_knots,
                COUNT(*) AS hours_observed,
                (ARRAY_AGG(congestion_level ORDER BY congestion_score DESC, hour ASC))[1]
                    AS peak_level,
                (ARRAY_AGG(hour ORDER BY congestion_score DESC, hour ASC))[1] AS peak_hour
            FROM hourly
            GROUP BY port_id
        )
        SELECT * FROM agg
        WHERE max_score >= :threshold
        ORDER BY max_score DESC, port_id ASC
        LIMIT :top_k
        """
    )
    rows = conn.execute(
        query,
        {"start": start, "end": end, "threshold": settings.event_congestion_high_score,
         "top_k": top_k},
    ).mappings().all()
    events: list[dict[str, Any]] = []
    for row in rows:
        peak_hour = row["peak_hour"]
        metrics = {
            "source_id": row["port_id"],
            "port_id": row["port_id"],
            "port_name": row["port_name"],
            "max_congestion_score": _round(row["max_score"]),
            "avg_congestion_score": _round(row["avg_score"]),
            "max_unique_vessels": int(row["max_unique_vessels"] or 0),
            "avg_speed_knots": _round(row["avg_speed_knots"]),
            "hours_observed": int(row["hours_observed"] or 0),
            "peak_level": row["peak_level"],
            "peak_hour": _iso(peak_hour),
            "threshold_score": settings.event_congestion_high_score,
        }
        events.append(
            _event(
                event_type="congestion_high",
                source_id=str(row["port_id"]),
                occurred_at=peak_hour,
                data_interval=data_interval,
                severity=str(row["peak_level"] or "high"),
                metrics=metrics,
                source="noaa",
                port_id=str(row["port_id"]),
            )
        )
    return events


def _detect_congestion_deviation(
    conn: Connection, data_interval: date, top_k: int
) -> list[dict[str, Any]]:
    """Detecta puertos cuya congestión diaria se desvía de la media de 7 días."""
    start, end = _day_window(data_interval)
    baseline_start = start - timedelta(days=7)
    query = text(
        """
        WITH current_day AS (
            SELECT port_id, MAX(port_name) AS port_name,
                   AVG(congestion_score) AS avg_score,
                   MAX(congestion_score) AS max_score,
                   MAX(hour) AS last_hour,
                   COUNT(*) AS hours_observed
            FROM gold.agg_port_congestion
            WHERE hour >= :start AND hour < :end
            GROUP BY port_id
        ), baseline AS (
            SELECT port_id, AVG(congestion_score) AS baseline_avg
            FROM gold.agg_port_congestion
            WHERE hour >= :baseline_start AND hour < :start
            GROUP BY port_id
        ), joined AS (
            SELECT c.*, b.baseline_avg,
                   ((c.avg_score - b.baseline_avg) / NULLIF(b.baseline_avg, 0) * 100.0)
                       AS deviation_pct
            FROM current_day c
            JOIN baseline b USING (port_id)
            WHERE b.baseline_avg > 0
        )
        SELECT * FROM joined
        WHERE ABS(deviation_pct) >= :threshold
        ORDER BY ABS(deviation_pct) DESC, port_id ASC
        LIMIT :top_k
        """
    )
    rows = conn.execute(
        query,
        {"start": start, "end": end, "baseline_start": baseline_start,
         "threshold": settings.event_congestion_deviation_pct, "top_k": top_k},
    ).mappings().all()
    events: list[dict[str, Any]] = []
    for row in rows:
        deviation = float(row["deviation_pct"])
        severity = "critical" if abs(deviation) >= 100 else ("high" if abs(deviation) >= 50 else "medium")
        metrics = {
            "source_id": row["port_id"],
            "port_id": row["port_id"],
            "port_name": row["port_name"],
            "avg_congestion_score": _round(row["avg_score"]),
            "max_congestion_score": _round(row["max_score"]),
            "baseline_avg_7d": _round(row["baseline_avg"]),
            "deviation_pct": _round(deviation, 2),
            "hours_observed": int(row["hours_observed"] or 0),
            "threshold_pct": settings.event_congestion_deviation_pct,
            "last_hour": _iso(row["last_hour"]),
        }
        events.append(
            _event(
                event_type="congestion_deviation",
                source_id=str(row["port_id"]),
                occurred_at=row["last_hour"],
                data_interval=data_interval,
                severity=severity,
                metrics=metrics,
                source="noaa",
                port_id=str(row["port_id"]),
            )
        )
    return events


def _detect_anomalies(
    conn: Connection, data_interval: date, top_k: int
) -> list[dict[str, Any]]:
    """Detecta anomalías de velocidad, gap y ruta desde ``gold.anomaly_mart``."""
    start, end = _day_window(data_interval)
    query = text(
        """
        WITH ranked AS (
            SELECT anomaly_id, vessel_id, timestamp, track_id, anomaly_type,
                   severity, score, baseline, observed_value, distance_km,
                   time_delta_seconds,
                   ROW_NUMBER() OVER (
                       PARTITION BY anomaly_type
                       ORDER BY score DESC, timestamp ASC, anomaly_id ASC
                   ) AS rn
            FROM gold.anomaly_mart
            WHERE timestamp >= :start AND timestamp < :end
              AND anomaly_type IN ('speed_anomaly', 'gap_anomaly', 'route_deviation')
              AND COALESCE(score, 0) >= :min_score
        )
        SELECT * FROM ranked
        WHERE rn <= :top_k
        ORDER BY score DESC, timestamp ASC, anomaly_id ASC
        """
    )
    rows = conn.execute(
        query,
        {"start": start, "end": end, "min_score": settings.event_anomaly_min_score,
         "top_k": top_k},
    ).mappings().all()
    events: list[dict[str, Any]] = []
    for row in rows:
        vessel = str(row["vessel_id"]) if row["vessel_id"] is not None else None
        metrics = {
            "source_id": str(row["anomaly_id"]),
            "anomaly_id": str(row["anomaly_id"]),
            "anomaly_type": row["anomaly_type"],
            "vessel_id": vessel,
            "mmsi": vessel,
            "track_id": row["track_id"],
            "score": _round(row["score"]),
            "baseline": _round(row["baseline"]),
            "observed_value": _round(row["observed_value"]),
            "distance_km": _round(row["distance_km"]),
            "time_delta_seconds": _round(row["time_delta_seconds"]),
            "min_score": settings.event_anomaly_min_score,
        }
        events.append(
            _event(
                event_type=str(row["anomaly_type"]),
                source_id=str(row["anomaly_id"]),
                occurred_at=row["timestamp"],
                data_interval=data_interval,
                severity=str(row["severity"] or "medium"),
                metrics=metrics,
                source="noaa",
                vessel_id=vessel,
                mmsi=vessel,
            )
        )
    return events


def _reconciliation_totals(
    conn: Connection, data_interval: date
) -> dict[str, Any] | None:
    """Agrega totales de reconciliación del día por ``match_status``."""
    start, end = _day_window(data_interval)
    query = text(
        """
        SELECT
            COUNT(*) AS total,
            COUNT(*) FILTER (WHERE match_status = 'both_agree') AS both_agree,
            COUNT(*) FILTER (WHERE match_status = 'both_disagree') AS both_disagree,
            COUNT(*) FILTER (WHERE match_status = 'gfw_only') AS gfw_only,
            COUNT(*) FILTER (WHERE match_status = 'noaa_only') AS noaa_only,
            MIN(COALESCE(noaa_visit_ts, gfw_visit_ts)) AS first_ts,
            MAX(COALESCE(noaa_visit_ts, gfw_visit_ts)) AS last_ts
        FROM reconciliation.reconciliation_port_visits
        WHERE COALESCE(noaa_visit_ts, gfw_visit_ts) >= :start
          AND COALESCE(noaa_visit_ts, gfw_visit_ts) < :end
        """
    )
    row = conn.execute(query, {"start": start, "end": end}).mappings().first()
    if row is None or int(row["total"] or 0) == 0:
        return None
    return dict(row)


def _detect_reconciliation_summary(
    conn: Connection, data_interval: date
) -> list[dict[str, Any]]:
    """Emite un resumen diario determinista del cruce NOAA + GFW."""
    totals = _reconciliation_totals(conn, data_interval)
    if totals is None:
        return []
    total = int(totals["total"])
    both_agree = int(totals["both_agree"])
    both_disagree = int(totals["both_disagree"])
    gfw_only = int(totals["gfw_only"])
    noaa_only = int(totals["noaa_only"])
    comparable = both_agree + both_disagree
    metrics = {
        "source_id": f"day:{data_interval.isoformat()}",
        "total_visits": total,
        "both_agree_visits": both_agree,
        "both_disagree_visits": both_disagree,
        "gfw_only_visits": gfw_only,
        "noaa_only_visits": noaa_only,
        "agreement_rate_pct": _round(both_agree / comparable * 100, 4) if comparable else None,
        "both_agree_share_pct": _round(both_agree / total * 100, 4) if total else None,
        "gfw_only_share_pct": _round(gfw_only / total * 100, 4) if total else None,
        "noaa_only_share_pct": _round(noaa_only / total * 100, 4) if total else None,
        "first_visit_ts": _iso(totals["first_ts"]),
        "last_visit_ts": _iso(totals["last_ts"]),
    }
    occurred_at = totals["last_ts"] or datetime.combine(
        data_interval, time(23, 59, 59), tzinfo=UTC
    )
    return [
        _event(
            event_type="reconciliation_agreement_summary",
            source_id=f"day:{data_interval.isoformat()}",
            occurred_at=occurred_at,
            data_interval=data_interval,
            severity="info" if both_disagree == 0 else "high",
            metrics=metrics,
            source="reconciliation",
            attribution=settings.gfw_attribution,
        )
    ]


def _detect_reconciliation_discrepancies(
    conn: Connection, data_interval: date, top_k: int
) -> list[dict[str, Any]]:
    """Detecta puertos con visitas clasificadas como ``both_disagree``."""
    start, end = _day_window(data_interval)
    query = text(
        """
        SELECT COALESCE(port_id_reconciled, 'unknown') AS port_id,
               COUNT(*) AS discrepancies,
               COALESCE(MAX(ABS(delta_hours)), 0) AS max_abs_delta_hours,
               MAX(COALESCE(noaa_visit_ts, gfw_visit_ts)) AS last_ts
        FROM reconciliation.reconciliation_port_visits
        WHERE match_status = 'both_disagree'
          AND COALESCE(noaa_visit_ts, gfw_visit_ts) >= :start
          AND COALESCE(noaa_visit_ts, gfw_visit_ts) < :end
        GROUP BY 1
        ORDER BY discrepancies DESC, port_id ASC
        LIMIT :top_k
        """
    )
    rows = conn.execute(query, {"start": start, "end": end, "top_k": top_k}).mappings().all()
    events: list[dict[str, Any]] = []
    for row in rows:
        port_id = str(row["port_id"])
        occurred_at = row["last_ts"] or datetime.combine(
            data_interval, time(23, 59, 59), tzinfo=UTC
        )
        metrics = {
            "source_id": port_id,
            "port_id": port_id,
            "discrepancy_count": int(row["discrepancies"] or 0),
            "max_abs_delta_hours": _round(row["max_abs_delta_hours"]),
            "last_visit_ts": _iso(row["last_ts"]),
        }
        events.append(
            _event(
                event_type="reconciliation_discrepancy",
                source_id=port_id,
                occurred_at=occurred_at,
                data_interval=data_interval,
                severity="high",
                metrics=metrics,
                source="reconciliation",
                port_id=None if port_id == "unknown" else port_id,
                attribution=settings.gfw_attribution,
            )
        )
    return events


def upsert_events(events: list[dict[str, Any]]) -> int:
    """Persiste eventos de forma idempotente en ``gold.intelligence_events``.

    Args:
        events: Lista de diccionarios generados por ``detect_events``.

    Returns:
        Número de eventos escritos/actualizados.
    """
    if not events:
        return 0
    query = text(
        """
        INSERT INTO gold.intelligence_events (
            event_id, event_type, severity, port_id, vessel_id, mmsi,
            occurred_at, metrics_json, source, attribution
        ) VALUES (
            :event_id, :event_type, :severity, :port_id, :vessel_id, :mmsi,
            :occurred_at, CAST(:metrics_json AS jsonb), :source, :attribution
        )
        ON CONFLICT (event_id) DO UPDATE SET
            event_type = EXCLUDED.event_type,
            severity = EXCLUDED.severity,
            port_id = EXCLUDED.port_id,
            vessel_id = EXCLUDED.vessel_id,
            mmsi = EXCLUDED.mmsi,
            occurred_at = EXCLUDED.occurred_at,
            metrics_json = EXCLUDED.metrics_json,
            source = EXCLUDED.source,
            attribution = EXCLUDED.attribution
        """
    )
    with get_engine().begin() as conn:
        for event in events:
            conn.execute(
                query,
                {
                    **event,
                    "metrics_json": json.dumps(event["metrics_json"], ensure_ascii=False),
                },
            )
    logger.info("Eventos de inteligencia upsert: %s", len(events))
    return len(events)


def detect_events(data_interval: date, top_k: int | None = None) -> list[dict[str, Any]]:
    """Detecta y persiste todos los eventos deterministas de un día.

    Args:
        data_interval: Día UTC sobre el que calcular los eventos.
        top_k: Límite de eventos por tipo. Si es ``None`` usa ``LLM_TOP_K``.

    Returns:
        Lista de eventos (diccionarios) detectados y persistidos.
    """
    limit = top_k if top_k is not None else settings.llm_top_k
    with get_engine().begin() as conn:
        events: list[dict[str, Any]] = []
        events.extend(_detect_congestion_high(conn, data_interval, limit))
        events.extend(_detect_congestion_deviation(conn, data_interval, limit))
        events.extend(_detect_anomalies(conn, data_interval, limit))
        events.extend(_detect_reconciliation_summary(conn, data_interval))
        events.extend(_detect_reconciliation_discrepancies(conn, data_interval, limit))
    upsert_events(events)
    counts: dict[str, int] = {}
    for event in events:
        counts[event["event_type"]] = counts.get(event["event_type"], 0) + 1
    logger.info("Eventos detectados %s: %s", data_interval.isoformat(), counts)
    return events
