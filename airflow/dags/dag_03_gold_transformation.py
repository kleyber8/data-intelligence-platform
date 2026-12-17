from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from sqlalchemy import create_engine, text
import os
from src.storage.db import get_engine
from src.validation.quality_gate_3 import run_quality_gate_3
import logging

logger = logging.getLogger(__name__)
DBT_PROJECT_DIR = "/opt/airflow/dbt/maritime"
DBT_PROFILES_DIR = "/home/airflow/.dbt"

@dag(
    dag_id="dag_03_gold_transformation", start_date=datetime(2026, 1, 1), schedule="@daily", catchup=False,
    max_active_runs=1,  # D7: un solo build de Gold a la vez
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)}, tags=["dbt", "gold", "maritime"]
)
def gold_transformation_dag():
    @task(task_id="check_silver_qg2")
    def check_silver_qg2() -> dict:
        """Verificación directa del último QG2 exitoso (evita sensor timeout).

        Decisión: sustituye ExternalTaskSensor porque las corridas manuales
        tienen logical_date distinta y el sensor esperaba medianoche.
        """
        engine = create_engine(os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])
        with engine.connect() as conn:
            n = conn.execute(text("""
                SELECT COUNT(*) FROM task_instance ti
                JOIN dag_run dr
                  ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id
                WHERE ti.dag_id = 'dag_02_silver_transformation'
                  AND ti.task_id = 'run_quality_gate_2'
                  AND ti.state = 'success'
                  AND dr.execution_date >= now() - interval '2 days'
            """)).scalar_one()
        if n == 0:
            raise ValueError("No hay QG2 exitoso en las últimas 48 h; no se construye Gold")
        logger.info("QG2 verificado en BD de Airflow (%s corridas)", n)
        return {"qg2_success_runs": n}

    @task(task_id="check_silver_ready")
    def check_silver_ready():
        with get_engine().begin() as conn:
            has_rows = conn.execute(text("SELECT EXISTS(SELECT 1 FROM silver.int_vessel_tracks LIMIT 1)")).scalar()
            has_ports = conn.execute(text("SELECT EXISTS(SELECT 1 FROM silver.stg_ports LIMIT 1)")).scalar()
        if not (has_rows and has_ports):
            raise ValueError("Silver incompleto.")
        logger.info("Silver listo con datos reales.")

    run_dbt_gold = BashOperator(
        task_id="run_dbt_gold", bash_command=f"cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} dbt run --select tag:gold --no-version-check",
        pool="postgres_write",  # D7: backpressure de escritura
        append_env=True, execution_timeout=timedelta(hours=3)
    )

    test_dbt_gold = BashOperator(
        task_id="test_dbt_gold", bash_command=f"cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} dbt test --select tag:gold --no-version-check",
        pool="postgres_write",  # dbt test crea objetos temporales en la BD
        append_env=True, execution_timeout=timedelta(hours=1)
    )

    @task(task_id="run_quality_gate_3", pool="postgres_write")
    def run_qg3():
        res = run_quality_gate_3()
        if not res["all_passed"]:
            raise ValueError(f"QG3 falló: {res}")
        return res

    check_silver_qg2() >> check_silver_ready() >> run_dbt_gold >> test_dbt_gold >> run_qg3()

gold_transformation_dag()
