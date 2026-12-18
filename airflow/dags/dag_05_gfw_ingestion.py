"""DAG 05 — ingesta GFW (fuente complementaria). No bloquea NOAA.

Data provided by Global Fishing Watch
"""
from datetime import datetime, timedelta
import logging

from airflow.decorators import dag, task

from src.clients.gfw_client import GFWClient
from src.config import settings
from src.validation.quality_gate_gfw import run_qg_gfw_1

logger = logging.getLogger(__name__)
ENDPOINTS = ["port_visits", "fishing_events", "encounters", "loitering", "gaps"]
POOL = "postgres_write"


@dag(
    dag_id="dag_05_gfw_ingestion",
    start_date=datetime(2026, 12, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["gfw", "ingestion"],
    doc_md="""
    DAG 05 — ingesta GFW (Data provided by Global Fishing Watch).

    Parámetros (dag_run.conf):
      - gfw_start / gfw_end (YYYY-MM-DD): ventana explícita a ingestarse.
        Si faltan, se usan los últimos 7 días (`recent_window`).
    """,
)
def gfw_ingestion_dag():

    @task(task_id="check_gfw_token")
    def check_token() -> dict:
        token = settings.require_gfw_token()
        with GFWClient(token=token) as client:
            client.get_events("port_visits", "2026-12-09", "2026-12-10", limit=1, offset=0)
        logger.info("GFW token válido. %s", settings.gfw_attribution)
        return {"token": "eyJ...M_B", "attribution": settings.gfw_attribution}

    @task(task_id="ingest_gfw_events", pool=POOL, execution_timeout=timedelta(hours=2))
    def ingest(endpoint: str, **context) -> dict:
        dr = context.get("dag_run")
        conf = (dr.conf or {}) if dr else {}
        start, end = conf.get("gfw_start"), conf.get("gfw_end")
        from ingestion.gfw_events import run
        result = run(days=7, endpoints=[endpoint], start_date=start, end_date=end)
        logger.info("GFW %s [%s..%s] completado. %s", endpoint,
                    result["window"][0], result["window"][1], settings.gfw_attribution)
        return result

    @task(task_id="run_qg_gfw_1", pool=POOL)
    def qg1() -> dict:
        return run_qg_gfw_1()

    token = check_token()
    results = ingest.expand(endpoint=ENDPOINTS)
    token >> results >> qg1()


gfw_ingestion_dag()
