"""Quality Gates para la fuente GFW (no escriben en tablas NOAA).

Data provided by Global Fishing Watch
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json

from src.config import settings

logger = logging.getLogger("validation.gfw")


def _conn():
    return psycopg2.connect(
        dbname=settings.postgres_db, user=settings.postgres_user,
        password=settings.postgres_password, host=settings.postgres_host,
        port=settings.postgres_port,
    )


def _result(name: str, rules: list[dict], total: int) -> dict:
    violations = sum(r["violations"] for r in rules)
    return {
        "gate": name,
        "all_passed": violations == 0,
        "total_rows": total,
        "total_violations": violations,
        "checks": rules,
        "attribution": settings.gfw_attribution,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def run_qg_gfw_1() -> dict:
    """Bronze: integridad estructural de eventos; inválidos -> cuarentena GFW."""
    checks: list[dict] = []
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*) FROM bronze.bronze_gfw_port_visits
            WHERE event_id IS NULL OR vessel_id IS NULL
               OR start_ts IS NULL OR end_ts IS NULL OR start_ts > end_ts
               OR lat IS NULL OR lon IS NULL
               OR lat NOT BETWEEN -90 AND 90 OR lon NOT BETWEEN -180 AND 180
               OR confidence IS NULL OR confidence NOT BETWEEN 2 AND 4
        """)
        pv_bad = cur.fetchone()[0]
        cur.execute("""
            SELECT event_id, raw_payload, 'invalid_port_visit'
            FROM bronze.bronze_gfw_port_visits
            WHERE event_id IS NULL OR vessel_id IS NULL OR start_ts > end_ts
               OR lat NOT BETWEEN -90 AND 90 OR lon NOT BETWEEN -180 AND 180
               OR confidence IS NULL OR confidence NOT BETWEEN 2 AND 4
        """)
        bad_rows = cur.fetchall()
        for event_id, payload, rule in bad_rows:
            cur.execute("""
                INSERT INTO quarantine.gfw_quarantine_records
                    (event_id, failure_reason, quality_rule, gfw_run_id, original_payload)
                VALUES (%s, 'Fallo de estructura GFW', %s, %s, %s)
            """, (event_id, rule, "00000000-0000-0000-0000-000000000000", Json(payload)))
        checks.append({"rule": "port_visit_structure", "violations": pv_bad})

        for table, label in (
            ("bronze_gfw_fishing_events", "fishing_structure"),
            ("bronze_gfw_encounters", "encounter_structure"),
            ("bronze_gfw_loitering", "loitering_structure"),
            ("bronze_gfw_gaps", "gap_structure"),
        ):
            if table == "bronze_gfw_gaps":
                # GFW usa 1970-01-01 como centinela de GAP abierto: no es corrupción.
                cur.execute("""
                    SELECT COUNT(*) FROM bronze.bronze_gfw_gaps
                    WHERE event_id IS NULL OR vessel_id IS NULL OR start_ts IS NULL
                       OR (end_ts IS NOT NULL AND end_ts > '1970-01-01'::timestamptz
                           AND start_ts > end_ts)
                """)
            else:
                cur.execute(f"""
                    SELECT COUNT(*) FROM bronze.{table}
                    WHERE event_id IS NULL OR vessel_id IS NULL
                       OR start_ts IS NULL OR end_ts IS NULL OR start_ts > end_ts
                """)
            checks.append({"rule": label, "violations": cur.fetchone()[0]})
        cur.execute("SELECT COUNT(*) FROM bronze.bronze_gfw_port_visits")
        total = cur.fetchone()[0]
    result = _result("QG-GFW-1", checks, total)
    logger.info("QG-GFW-1: %s", result)
    return result


def run_qg_gfw_2() -> dict:
    """Silver: integridad referencial y duplicados."""
    checks: list[dict] = []
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*) FROM silver_gfw.int_gfw_events e
            WHERE e.vessel_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM silver_gfw.stg_gfw_vessels v WHERE v.vessel_id=e.vessel_id)
        """)
        checks.append({"rule": "event_to_vessel", "violations": cur.fetchone()[0]})
        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT event_id FROM silver_gfw.int_gfw_events
                GROUP BY event_id HAVING COUNT(*) > 1
            ) d
        """)
        checks.append({"rule": "duplicate_event_id", "violations": cur.fetchone()[0]})
        cur.execute("""
            SELECT COUNT(*) FROM silver_gfw.stg_gfw_port_visits p
            WHERE p.port_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM silver_gfw.int_gfw_ports x WHERE x.gfw_port_id=p.port_id)
        """)
        checks.append({"rule": "port_visit_to_anchorage", "violations": cur.fetchone()[0]})
        cur.execute("SELECT COUNT(*) FROM silver_gfw.int_gfw_events")
        total = cur.fetchone()[0]
    result = _result("QG-GFW-2", checks, total)
    logger.info("QG-GFW-2: %s", result)
    return result


def run_qg_gfw_3() -> dict:
    """Gold: completitud, frescura y consistencia Silver vs Gold."""
    checks: list[dict] = []
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(*) FROM gold_gfw.fact_gfw_port_calls
            WHERE event_id IS NULL OR vessel_id IS NULL OR start_ts IS NULL
        """)
        checks.append({"rule": "gold_nulls", "violations": cur.fetchone()[0]})
        cur.execute("SELECT MAX(start_ts) FROM gold_gfw.fact_gfw_port_calls")
        latest = cur.fetchone()[0]
        fresh_hours = ((datetime.now(timezone.utc) - latest).total_seconds() / 3600) if latest else 9999
        max_hours = settings.gfw_freshness_hours
        checks.append({"rule": f"freshness_{max_hours}h",
                       "violations": 0 if fresh_hours <= max_hours else 1})
        cur.execute("SELECT COUNT(*) FROM silver_gfw.int_gfw_events WHERE event_type='PORT_VISIT'")
        silver = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM gold_gfw.fact_gfw_port_calls")
        gold = cur.fetchone()[0]
        checks.append({"rule": "silver_gold_consistency", "violations": 0 if silver == gold else abs(silver - gold)})
        cur.execute("SELECT COUNT(*) FROM gold_gfw.fact_gfw_port_calls")
        total = cur.fetchone()[0]
    result = _result("QG-GFW-3", checks, total)
    result["freshness_hours"] = round(fresh_hours, 1)
    logger.info("QG-GFW-3: %s", result)
    return result
