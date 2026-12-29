"""Endpoints de solo lectura sobre ``gold.briefings`` (Fase 10).

La atribución GFW se añade globalmente en ``api.app.main`` mediante los
headers ``X-Data-Source`` / ``X-GFW-Attribution``; no se duplica aquí.
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi import status as http_status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api.app.db import get_db
from api.app.schemas.models import BriefingItem, BriefingList

router = APIRouter(tags=["Intelligence"])

BRIEFING_TYPES = ("daily_ops", "anomaly_explain", "reconciliation_summary")
DEFAULT_STATUSES = ("validated", "validated_fallback")
ALLOWED_STATUSES = ("validated", "validated_fallback", "needs_review", "failed")
SELECT_COLUMNS = (
    "briefing_id, briefing_type, data_interval, title, body_md, "
    "structured_json, status, attribution, generated_at"
)


def _build_where(briefing_type: str | None, status_filter: str | None) -> tuple[str, dict[str, Any]]:
    """Construye un WHERE parametrizado; por defecto oculta needs_review/failed.

    Args:
        briefing_type: Tipo de briefing o ``None`` para todos.
        status_filter: Estado exacto (consulta interna/QA) o ``None`` para los
            estados publicados.

    Returns:
        Tupla ``(cláusula WHERE, parámetros)`` lista para ``sqlalchemy.text``.

    Raises:
        HTTPException: 400 si algún filtro no es un valor permitido.
    """
    clauses: list[str] = []
    params: dict[str, Any] = {}
    if briefing_type is not None:
        if briefing_type not in BRIEFING_TYPES:
            raise HTTPException(http_status.HTTP_400_BAD_REQUEST, detail="Invalid briefing_type")
        clauses.append("briefing_type = :briefing_type")
        params["briefing_type"] = briefing_type
    if status_filter is None:
        placeholders = ", ".join(f":status_{i}" for i in range(len(DEFAULT_STATUSES)))
        clauses.append(f"status IN ({placeholders})")
        params.update({f"status_{i}": value for i, value in enumerate(DEFAULT_STATUSES)})
    else:
        if status_filter not in ALLOWED_STATUSES:
            raise HTTPException(http_status.HTTP_400_BAD_REQUEST, detail="Invalid status")
        clauses.append("status = :status")
        params["status"] = status_filter
    return (" WHERE " + " AND ".join(clauses)), params


@router.get("/briefings", response_model=BriefingList)
async def list_briefings(
    briefing_type: str | None = None,
    status: str | None = None,
    limit: int = Query(10, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> BriefingList:
    """Lista briefings publicados, ordenados por fecha de generación."""
    where, params = _build_where(briefing_type, status)
    count_sql = text(f"SELECT COUNT(*) FROM gold.briefings{where}")
    total = (await db.execute(count_sql, params)).scalar_one()
    select_sql = text(
        f"SELECT {SELECT_COLUMNS} FROM gold.briefings{where} "
        "ORDER BY generated_at DESC, briefing_id DESC LIMIT :limit OFFSET :offset"
    )
    rows = (await db.execute(select_sql, {**params, "limit": limit, "offset": offset})).mappings().all()
    return BriefingList(
        items=[dict(row) for row in rows], total=int(total), limit=limit, offset=offset
    )


@router.get("/briefings/{briefing_id}", response_model=BriefingItem)
async def get_briefing(
    briefing_id: str, db: AsyncSession = Depends(get_db)
) -> BriefingItem:
    """Devuelve un briefing por identificador.

    Raises:
        HTTPException: 404 si el ``briefing_id`` no existe.
    """
    result = await db.execute(
        text(f"SELECT {SELECT_COLUMNS} FROM gold.briefings WHERE briefing_id = :bid"),
        {"bid": briefing_id},
    )
    row = result.mappings().first()
    if row is None:
        raise HTTPException(http_status.HTTP_404_NOT_FOUND, detail="Briefing not found")
    return BriefingItem(**dict(row))
