"""DAG 07 — Reconciliation NOAA <-> GFW. Independiente de DAG 01/03.

Data provided by Global Fishing Watch + NOAA
"""
from datetime import datetime, timedelta
import json
import logging

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from sqlalchemy import text

from src.config import settings
from src.storage.db import get_engine

logger = logging.getLogger(__name__)
DBT = "cd /opt/airflow/dbt/maritime && DBT_PROFILES_DIR=/home/airflow/.dbt /opt/dbt-venv/bin/dbt"
POOL = "postgres_write"


@dag(
    dag_id="dag_07_reconciliation",
    start_date=datetime(2026, 12, 1),
    schedule="0 5 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["gfw", "reconciliation"],
)
def reconciliation_dag():

    build = BashOperator(
        task_id="run_dbt_reconciliation",
        bash_command=f"{DBT} run --select tag:reconciliation --no-version-check",
        pool=POOL,
        append_env=True,
    )

    @task(task_id="run_quality_gate_reconciliation", pool=POOL)
    def qg() -> dict:
        with get_engine().begin() as conn:
            total = conn.execute(text("SELECT COUNT(*) FROM reconciliation.reconciliation_port_visits")).scalar_one()
            agree = conn.execute(text("""
                SELECT COUNT(*) FROM reconciliation.reconciliation_port_visits
                WHERE match_status='both_agree'
            """)).scalar_one()
            mapped = conn.execute(text("SELECT COUNT(*) FROM reconciliation.port_mapping")).scalar_one()
        return {
            "all_passed": total > 0 and mapped > 0,
            "total_rows": total,
            "both_agree": agree,
            "port_mappings": mapped,
            "attribution": settings.gfw_attribution,
        }

    @task(task_id="report_reconciliation")
    def report(gate: dict) -> str:
        msg = json.dumps(gate, default=str)
        logger.info("Reporte reconciliation: %s", msg)
        return f"{settings.gfw_attribution} | {msg}"

    qg_result = qg()
    build >> qg_result >> report(qg_result)


reconciliation_dag()
