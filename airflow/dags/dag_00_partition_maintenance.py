"""Fase 9 (D2) — mantenimiento idempotente de particiones."""
from datetime import datetime, timedelta
import logging

from airflow.decorators import dag, task
from sqlalchemy import text

from src.storage.db import get_engine

logger = logging.getLogger(__name__)
BRONZE_PARENT = "bronze.bronze_ais_position"
GOLD_PARENT = "gold.fact_vessel_voyage"
APPLY_POLICIES = True  # D3: GRANT/RLS dentro de las funciones


@dag(
    dag_id="dag_00_partition_maintenance",
    start_date=datetime(2026, 1, 1),
    schedule="15 0 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 1,
                  "retry_delay": timedelta(minutes=5)},
    tags=["fase9", "partitions", "bronze", "gold"],
)
def partition_maintenance_dag():

    @task(task_id="ensure_bronze_partitions", pool="postgres_write",
          execution_timeout=timedelta(minutes=10))
    def ensure_bronze(**context) -> dict:
        base = (context.get("data_interval_start") or datetime.utcnow()).date()
        created = []
        with get_engine().begin() as conn:
            for offset in range(0, 15):  # hoy + próximos 14 días
                day = base + timedelta(days=offset)
                result = conn.execute(
                    text("SELECT metadata.ensure_daily_partition(:p, :d, :pol)"),
                    {"p": BRONZE_PARENT, "d": day, "pol": APPLY_POLICIES},
                ).scalar_one()
                if result == "created":
                    created.append(str(day))
        logger.info("Bronze — particiones creadas: %s", created)
        return {"created": created}

    @task(task_id="ensure_gold_partitions", pool="postgres_write",
          execution_timeout=timedelta(minutes=10))
    def ensure_gold(**context) -> dict:
        base = (context.get("data_interval_start") or datetime.utcnow()).date()
        first = base.replace(day=1)
        created = []
        with get_engine().begin() as conn:
            for offset in range(0, 4):  # mes actual + próximos 3
                month = (first + timedelta(days=31 * offset)).replace(day=1)
                result = conn.execute(
                    text("SELECT metadata.ensure_monthly_partition(:p, :m, :pol)"),
                    {"p": GOLD_PARENT, "m": month, "pol": APPLY_POLICIES},
                ).scalar_one()
                if result == "created":
                    created.append(str(month))
        logger.info("Gold — particiones creadas: %s", created)
        return {"created": created}

    @task(task_id="assert_default_partitions_empty")
    def assert_default_empty(bronze: dict, gold: dict) -> dict:
        with get_engine().begin() as conn:
            b = conn.execute(text(
                "SELECT count(*) FROM bronze.bronze_ais_position_default"
            )).scalar_one()
            g = conn.execute(text(
                "SELECT count(*) FROM gold.fact_vessel_voyage_default"
            )).scalar_one()
        if b or g:
            raise ValueError(f"Partición DEFAULT con filas: bronze={b}, gold={g}")
        return {"bronze": b, "gold": g, "ok": True}

    assert_default_empty(ensure_bronze(), ensure_gold())


partition_maintenance_dag()
