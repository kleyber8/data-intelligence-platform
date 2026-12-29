"""Endpoints de la capa de inteligencia (Fase 10).

Eventos deterministas de ``gold.intelligence_events`` y generación de
briefings bajo demanda. La generación se ejecuta en un threadpool porque el
servicio realiza llamadas HTTP bloqueantes al proveedor LLM.
"""
from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi import status as http_status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from api.app.core.security import get_current_user
from api.app.db import get_db
from api.app.schemas.models import BriefingItem, EventList, GenerateBriefingRequest

logger = logging.getLogger(__name__)
router = APIRouter(tags=["Intelligence"])

EVENT_COLUMNS = (
    "event_id, event_type, severity, port_id, vessel_id, mmsi, occurred_at, "
    "metrics_json, source, attribution, created_at"
)


def _build_where(event_type: str | None, severity: str | None) -> tuple[str, dict[str, Any]]:
    """Construye un WHERE parametrizado para el listado de eventos.

    Args:
        event_type: Tipo de evento o ``None``.
        severity: Severidad o ``None``.

    Returns:
        Tupla ``(cláusula WHERE, parámetros)``.
    """
    clauses: list[str] = []
    params: dict[str, Any] = {}
    if event_type is not None:
        clauses.append("event_type = :event_type")
        params["event_type"] = event_type
    if severity is not None:
        clauses.append("severity = :severity")
        params["severity"] = severity
    return (" WHERE " + " AND ".join(clauses)) if clauses else "", params


@router.get("/intelligence/events", response_model=EventList)
async def list_events(
    event_type: str | None = None,
    severity: str | None = None,
    limit: int = Query(10, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> EventList:
    """Lista eventos de inteligencia ordenados por fecha de ocurrencia (más recientes primero)."""
    where, params = _build_where(event_type, severity)
    count_sql = text(f"SELECT COUNT(*) FROM gold.intelligence_events{where}")
    total = (await db.execute(count_sql, params)).scalar_one()
    select_sql = text(
        f"SELECT {EVENT_COLUMNS} FROM gold.intelligence_events{where} "
        "ORDER BY occurred_at DESC, event_id DESC LIMIT :limit OFFSET :offset"
    )
    rows = (await db.execute(select_sql, {**params, "limit": limit, "offset": offset})).mappings().all()
    return EventList(items=[dict(row) for row in rows], total=int(total), limit=limit, offset=offset)


def _load_generate_briefing() -> Callable[..., dict]:
    """Importa el servicio bajo demanda para no bloquear el arranque de la API.

    Returns:
        Función ``generate_briefing`` del módulo ``intelligence.service``.

    Raises:
        ImportError: Si la capa de inteligencia aún no está desplegada.
    """
    from intelligence.service import generate_briefing

    return generate_briefing


@router.post(
    "/intelligence/briefings/generate",
    response_model=BriefingItem,
    dependencies=[Depends(get_current_user)],
)
async def generate_briefing_endpoint(payload: GenerateBriefingRequest) -> BriefingItem:
    """Genera y persiste un briefing de forma idempotente.

    Raises:
        HTTPException: 400 si los parámetros son inválidos; 503 si el servicio
            de inteligencia no está disponible. Nunca devuelve stack traces.
    """
    try:
        service = _load_generate_briefing()
        result = await run_in_threadpool(
            service,
            briefing_type=payload.briefing_type,
            data_interval=payload.data_interval,
            target_id=payload.target_id,
        )
    except (ValueError, TypeError) as exc:
        raise HTTPException(
            http_status.HTTP_400_BAD_REQUEST, detail="Invalid briefing parameters"
        ) from exc
    except Exception as exc:
        # Solo el tipo de excepción: evitar filtrar claves del proveedor en logs.
        logger.error("Briefing service unavailable: %s", type(exc).__name__)
        raise HTTPException(
            http_status.HTTP_503_SERVICE_UNAVAILABLE, detail="Briefing service unavailable"
        ) from exc
    if not isinstance(result, dict):
        raise HTTPException(
            http_status.HTTP_503_SERVICE_UNAVAILABLE, detail="Briefing service unavailable"
        )
    return BriefingItem(**result)
