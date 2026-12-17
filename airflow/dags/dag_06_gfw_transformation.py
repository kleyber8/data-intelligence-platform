"""DAG 06 — transformación GFW (Silver/Gold). Independiente de NOAA.

Data provided by Global Fishing Watch
"""
from datetime import datetime, timedelta
import logging

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from src.config import settings
from src.validation.quality_gate_gfw import run_qg_gfw_2, run_qg_gfw_3

logger = logging.getLogger(__name__)
DBT = "cd /opt/airflow/dbt/maritime && DBT_PROFILES_DIR=/home/airflow/.dbt /opt/dbt-venv/bin/dbt"
POOL = "postgres_write"


@dag(
    dag_id="dag_06_gfw_transformation",
    start_date=datetime(2026, 12, 1),
    schedule="0 4 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["gfw", "dbt"],
)
def gfw_transformation_dag():

    silver = BashOperator(
        task_id="run_dbt_silver_gfw",
        bash_command=f"{DBT} run --select tag:gfw_silver --no-version-check",
        pool=POOL,
        append_env=True,
    )
    test_silver = BashOperator(
        task_id="test_dbt_silver_gfw",
        bash_command=f"{DBT} test --select tag:gfw_silver --no-version-check",
        pool=POOL,
        append_env=True,
    )
    gold = BashOperator(
        task_id="run_dbt_gold_gfw",
        bash_command=f"{DBT} run --select tag:gfw_gold --no-version-check",
        pool=POOL,
        append_env=True,
    )

    @task(task_id="run_qg_gfw_2", pool=POOL)
    def qg2() -> dict:
        return run_qg_gfw_2()

    @task(task_id="run_qg_gfw_3", pool=POOL)
    def qg3() -> dict:
        logger.info(settings.gfw_attribution)
        return run_qg_gfw_3()

    silver >> test_silver >> qg2() >> gold >> qg3()


gfw_transformation_dag()
