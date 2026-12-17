from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from sqlalchemy import text
from src.storage.db import get_engine
from src.validation.quality_gate_2 import run_quality_gate_2
import logging

logger = logging.getLogger(__name__)
DBT_PROJECT_DIR = "/opt/airflow/dbt/maritime"
DBT_PROFILES_DIR = "/home/airflow/.dbt"
POSTGRES_POOL = "postgres_write"

# dbt acepta JSON en línea; el filtro tojson de Jinja produce comillas dobles válidas.
DBT_VARS = "--vars '{{ ti.xcom_pull(task_ids=\"get_ingestion_context\") | tojson }}'"

@dag(
    dag_id="dag_02_silver_transformation",
    start_date=datetime(2026, 1, 1),
    schedule="@daily", # Se ejecutará todos los días automáticamente
    catchup=False,
    max_active_runs=1,  # D7: un solo build de Silver a la vez
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["dbt", "silver", "maritime"],
)
def silver_transformation_dag():

    @task(task_id="get_ingestion_context")
    def get_ingestion_context() -> dict:
        """Resuelve el último run NOAA completado y su ventana de datos."""
        with get_engine().begin() as conn:
            row = conn.execute(text("""
                SELECT ingestion_run_id::text AS ingestion_run_id,
                       COALESCE(data_period_start,
                                '1970-01-01 00:00:00+00'::timestamptz) AS window_start
                FROM metadata.ingestion_runs
                WHERE status = 'completed' AND source_system = 'noaa'
                ORDER BY download_timestamp DESC
                LIMIT 1
            """)).mappings().first()
        if not row:
            raise ValueError("No hay run NOAA en status='completed'. Ejecutar DAG 01 antes.")
        return {
            "ingestion_run_id": row["ingestion_run_id"],
            "window_start": row["window_start"].isoformat(),
        }

    @task(task_id="check_bronze_ready")
    def check_bronze_ready(ctx: dict) -> None:
        with get_engine().begin() as conn:
            n = int(conn.execute(text("""
                SELECT COUNT(*) FROM bronze.bronze_ais_position
                WHERE quality_status = 'validated'
                  AND ingestion_run_id = CAST(:run AS uuid)
                  AND position_ts >= CAST(:ws AS timestamptz)
            """), {"run": ctx["ingestion_run_id"], "ws": ctx["window_start"]}).scalar_one())
        if n == 0:
            raise ValueError(f"Bronze sin registros validados para el run {ctx['ingestion_run_id']}")
        logger.info("Bronze listo: %s registros validados", n)

    run_dbt_silver = BashOperator(
        task_id="run_dbt_silver",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} "
            f"dbt run --select tag:silver {DBT_VARS} --no-version-check"
        ),
        pool=POSTGRES_POOL,  # D7: backpressure de escritura
        append_env=True,
    )

    test_dbt_silver = BashOperator(
        task_id="test_dbt_silver",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && DBT_PROFILES_DIR={DBT_PROFILES_DIR} "
            f"dbt test --select tag:silver {DBT_VARS} --no-version-check"
        ),
        pool=POSTGRES_POOL,  # dbt test crea objetos temporales en la BD
        append_env=True,
    )

    @task(task_id="run_quality_gate_2", pool=POSTGRES_POOL)
    def run_qg2() -> dict:
        res = run_quality_gate_2()
        if not res["all_passed"]:
            raise ValueError(f"QG2 falló: {res}")
        return res

    ctx = get_ingestion_context()
    check_bronze_ready(ctx) >> run_dbt_silver >> test_dbt_silver >> run_qg2()

silver_transformation_dag()
