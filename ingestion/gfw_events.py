"""Ingesta de eventos GFW -> Bronze GFW (fuente complementaria de NOAA).

ATRIBUCIÓN: Data provided by Global Fishing Watch
No modifica tablas ni DAGs de NOAA.
"""
from __future__ import annotations

import hashlib
import io
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import polars as pl
import psycopg2
from psycopg2 import sql

from src.clients.gfw_client import EVENT_DATASETS, GFWClient, recent_window
from src.config import settings

logger = logging.getLogger("ingestion.gfw")

TABLES = {
    "port_visits": "bronze.bronze_gfw_port_visits",
    "fishing_events": "bronze.bronze_gfw_fishing_events",
    "encounters": "bronze.bronze_gfw_encounters",
    "loitering": "bronze.bronze_gfw_loitering",
    "gaps": "bronze.bronze_gfw_gaps",
}

COLUMNS = {
    "port_visits": ("gfw_run_id", "ingestion_row_id", "event_id", "vessel_id", "port_id",
                    "port_name", "country_iso3", "event_type", "start_ts", "end_ts",
                    "lat", "lon", "confidence", "distance_to_shore_km",
                    "distance_to_port_km", "regions", "raw_payload"),
    "fishing_events": ("gfw_run_id", "ingestion_row_id", "event_id", "vessel_id",
                       "event_type", "start_ts", "end_ts", "lat", "lon",
                       "fishing_hours", "total_distance_km", "avg_speed_knots",
                       "regions", "raw_payload"),
    "encounters": ("gfw_run_id", "ingestion_row_id", "event_id", "vessel_id",
                   "vessel_id_2", "event_type", "encounter_type", "start_ts", "end_ts",
                   "lat", "lon", "regions", "raw_payload"),
    "loitering": ("gfw_run_id", "ingestion_row_id", "event_id", "vessel_id",
                  "event_type", "start_ts", "end_ts", "lat", "lon", "regions", "raw_payload"),
    "gaps": ("gfw_run_id", "ingestion_row_id", "event_id", "vessel_id", "event_type",
             "start_ts", "end_ts", "lat_start", "lon_start", "lat_end", "lon_end",
             "intentional", "is_closed", "regions", "raw_payload"),
}


def _ts(value: Any) -> str | None:
    if not value:
        return None
    return str(value).replace("Z", "+00:00")


def _num(value: Any) -> float | None:
    try:
        return None if value in (None, "") else float(value)
    except (TypeError, ValueError):
        return None


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def normalize(endpoint: str, entry: dict[str, Any], run_id: str) -> dict[str, Any]:
    vessel = entry.get("vessel") or {}
    pos = entry.get("position") or {}
    distances = entry.get("distances") or {}
    regions = entry.get("regions") or {}
    row: dict[str, Any] = {
        "gfw_run_id": run_id,
        "ingestion_row_id": str(uuid.uuid4()),
        "event_id": entry.get("id"),
        "vessel_id": vessel.get("id"),
        "event_type": str(entry.get("type") or endpoint).upper(),
        "start_ts": _ts(entry.get("start")),
        "end_ts": _ts(entry.get("end")),
        "lat": _num(pos.get("lat")),
        "lon": _num(pos.get("lon")),
        "regions": _json(regions),
        "raw_payload": _json(entry),
    }
    if endpoint == "port_visits":
        pv = entry.get("port_visit") or {}
        anch = pv.get("startAnchorage") or {}
        row.update({
            "port_id": anch.get("anchorageId") or anch.get("id"),
            "port_name": anch.get("name"),
            "country_iso3": anch.get("flag"),
            "confidence": int(pv.get("confidence") or 0) or None,
            "distance_to_shore_km": _num(distances.get("startDistanceFromShoreKm")),
            "distance_to_port_km": _num(distances.get("startDistanceFromPortKm")),
        })
    elif endpoint == "fishing_events":
        fishing = entry.get("fishing") or {}
        row.update({
            "fishing_hours": _num(fishing.get("averageDurationHours")),
            "total_distance_km": _num(fishing.get("totalDistanceKm")),
            "avg_speed_knots": _num(fishing.get("averageSpeedKnots")),
        })
    elif endpoint == "encounters":
        enc = entry.get("encounter") or {}
        vessels = enc.get("vessels") or []
        second = vessels[1] if len(vessels) > 1 else (enc.get("vessel") or {})
        row.update({
            "vessel_id_2": second.get("id") if isinstance(second, dict) else None,
            "encounter_type": enc.get("type") or enc.get("encounterType"),
        })
    elif endpoint == "gaps":
        gap = entry.get("gap") or {}
        # GFW publica 1970-01-01 como centinela de GAP abierto y 0,0 como
        # posición "null island" cuando el punto final no existe.
        if row["end_ts"] and row["end_ts"].startswith("1970-01-01"):
            row["end_ts"] = None
        off = gap.get("offPosition") or {}
        on = gap.get("onPosition") or {}
        lat_start = _num(off.get("lat")) if _num(pos.get("lat")) in (None, 0.0) else _num(pos.get("lat"))
        lon_start = _num(off.get("lon")) if _num(pos.get("lon")) in (None, 0.0) else _num(pos.get("lon"))
        row.update({
            "lat_start": lat_start,
            "lon_start": lon_start,
            "lat_end": _num(on.get("lat")),
            "lon_end": _num(on.get("lon")),
            "intentional": gap.get("intentionalDisabling", gap.get("intentional")),
            "is_closed": row["end_ts"] is not None,
        })
    return row


def _connection():
    return psycopg2.connect(
        dbname=settings.postgres_db, user=settings.postgres_user,
        password=settings.postgres_password, host=settings.postgres_host,
        port=settings.postgres_port,
    )


def _stable_checksum(endpoint: str, start: str, end: str) -> str:
    """Hash determinista: la fuente cambia entre ejecuciones, la ventana no."""
    return hashlib.sha256(f"{endpoint}|{start}|{end}".encode()).hexdigest()


def _register_run(conn, run_id: str, endpoint: str, start: str, end: str,
                  rows: int, checksum: str, status: str, error: str | None = None,
                  content_sha: str | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO metadata.gfw_runs
                (gfw_run_id, endpoint, source_url, date_range_start, date_range_end,
                 rows_ingested, checksum_sha256, content_sha256, status, error_message)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (checksum_sha256) DO UPDATE SET
                rows_ingested=EXCLUDED.rows_ingested, status=EXCLUDED.status,
                error_message=EXCLUDED.error_message,
                content_sha256=COALESCE(EXCLUDED.content_sha256, metadata.gfw_runs.content_sha256)
        """, (run_id, endpoint, EVENT_DATASETS[endpoint], start, end,
              rows, checksum, content_sha, status, error))
    conn.commit()


def _already_processed(conn, checksum: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM metadata.gfw_runs WHERE checksum_sha256=%s LIMIT 1", (checksum,))
        return cur.fetchone() is not None


def _ensure_partitions(cur, table: str, start: str, end: str) -> None:
    months = {d[:7] + "-01" for d in (start, end)}
    for month in sorted(months):
        cur.execute("SELECT metadata.ensure_gfw_monthly_partition(%s::regclass, %s::date)",
                    (table, month))


def _copy_rows(cur, table: str, rows: Iterable[dict[str, Any]], columns: tuple[str, ...]) -> int:
    total = 0
    buffer: list[str] = []
    def flush() -> None:
        nonlocal total
        if not buffer:
            return
        stream = io.StringIO("\n".join(buffer) + "\n")
        copy_sql = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, NULL '\\N')").format(
            sql.Identifier(*table.split(".")),
            sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        )
        cur.copy_expert(copy_sql, stream)
        total += len(buffer)
        buffer.clear()

    for row in rows:
        vals = []
        for col in columns:
            v = row.get(col)
            if v is None:
                vals.append(r"\N")  # NULL para COPY CSV
            elif isinstance(v, bool):
                vals.append("true" if v else "false")
            else:
                vals.append(str(v).replace("\n", " ").replace("\r", " "))
        buffer.append(",".join(v if v in (r"\N", "true", "false") else '"' + v.replace('"', '""') + '"' for v in vals))
        if len(buffer) >= 50_000:
            flush()
    flush()
    return total


def ingest_endpoint(client: GFWClient, endpoint: str, start: str, end: str, limit: int = 1000) -> dict[str, Any]:
    run_id = str(uuid.uuid4())
    logger.info("GFW %s [%s..%s] — atribución: %s", endpoint, start, end, settings.gfw_attribution)
    raw_path = Path("/tmp") / f"gfw_{endpoint}_{run_id}.jsonl"
    parquet_path = raw_path.with_suffix(".parquet")

    conn = _connection()
    stable = _stable_checksum(endpoint, start, end)
    content_sha: str | None = None
    try:
        # Idempotencia ANTES de descargar: mismos endpoint+ventana ya completados.
        with conn.cursor() as cur:
            cur.execute("""
                SELECT status FROM metadata.gfw_runs
                WHERE checksum_sha256=%s AND status='completed' LIMIT 1
            """, (stable,))
            if cur.fetchone():
                logger.info("GFW %s: ventana ya completada, skip idempotente", endpoint)
                conn.commit()
                return {"endpoint": endpoint, "status": "already_processed", "rows": 0}

        lines = 0
        with raw_path.open("w", encoding="utf-8") as fh:
            for entry in client.iter_events(endpoint, start, end, limit=limit):
                fh.write(_json(entry) + "\n")
                lines += 1
        logger.info("GFW %s: %s eventos descargados", endpoint, lines)

        content_sha = hashlib.sha256(raw_path.read_bytes()).hexdigest()
        df = pl.read_ndjson(str(raw_path)) if lines else pl.DataFrame()
        if lines:
            df.write_parquet(str(parquet_path), compression="zstd")

        _register_run(conn, run_id, endpoint, start, end, lines, stable,
                      "landed", content_sha=content_sha)
        rows = [normalize(endpoint, json.loads(line), run_id)
                for line in raw_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        columns = COLUMNS[endpoint]
        table = TABLES[endpoint]
        with conn.cursor() as cur:
            cur.execute("SET LOCAL synchronous_commit = OFF")
            _ensure_partitions(cur, table, start, end)
            loaded = _copy_rows(cur, table, rows, columns)
        _register_run(conn, run_id, endpoint, start, end, loaded, stable,
                      "completed", content_sha=content_sha)
        logger.info("GFW %s: %s filas cargadas en %s", endpoint, loaded, table)
        return {"endpoint": endpoint, "status": "completed", "rows": loaded,
                "content_checksum": (content_sha or "")[:12] + "...",
                "parquet": str(parquet_path)}
    except Exception as exc:
        conn.rollback()
        _register_run(conn, run_id, endpoint, start, end, 0, stable,
                      "failed", str(exc)[:500], content_sha=content_sha)
        logger.exception("GFW %s falló", endpoint)
        raise
    finally:
        conn.close()
        raw_path.unlink(missing_ok=True)


def run(days: int = 7, endpoints: list[str] | None = None,
        start_date: str | None = None, end_date: str | None = None) -> dict[str, Any]:
    """Ingesta una ventana de eventos GFW con idempotencia por endpoint+ventana.

    Args:
        days: Días hacia atrás si no se dan fechas explícitas (default 7).
        endpoints: Endpoints a ingestarse (default todos).
        start_date: Fecha ISO 'YYYY-MM-DD' de inicio de la ventana.
        end_date: Fecha ISO 'YYYY-MM-DD' de fin de la ventana.

    Returns:
        Dict con ventana, atribución y resultado por endpoint.

    Raises:
        ValueError: si solo se proporciona una de las dos fechas.
    """
    if bool(start_date) != bool(end_date):
        raise ValueError("start_date y end_date deben indicarse juntos")
    start, end = (start_date, end_date) if start_date and end_date else recent_window(days)
    targets = endpoints or list(EVENT_DATASETS)
    results: dict[str, Any] = {}
    with GFWClient() as client:
        for endpoint in targets:
            for attempt in range(1, 4):
                try:
                    results[endpoint] = ingest_endpoint(client, endpoint, start, end)
                    break
                except Exception as exc:
                    logger.warning("GFW %s intento %s/3 falló: %s", endpoint, attempt, exc)
                    if attempt == 3:
                        results[endpoint] = {"endpoint": endpoint, "status": "failed", "error": str(exc)[:300]}
    return {"window": [start, end], "attribution": settings.gfw_attribution, "results": results}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run(), indent=2, default=str))
