from datetime import date, datetime, timedelta
from airflow.decorators import dag, task
from sqlalchemy import text
import httpx
import logging

from ingestion.ports.world_port_index import run as run_wpi
from ingestion.maritime.noaa_ais import run_ingestion, mark_run_completed
from src.storage.bronze_writer import write_bronze_from_landing
from src.storage.db import get_engine
from src.validation.quality_gate_1 import run_quality_gate_1
from src.config import settings

logger = logging.getLogger(__name__)
BRONZE_PARENT = "bronze.bronze_ais_position"
POSTGRES_POOL = "postgres_write"

@dag(
    dag_id="dag_01_discovery_ingestion",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,                      # D7: nunca dos cargas diarias solapadas
    default_args={"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ingestion", "bronze", "fase9"],
    doc_md="""
    DAG 01 — ingesta NOAA idempotente.

    Parámetros (dag_run.conf):
      - noaa_date (YYYY-MM-DD): fuerza una fecha concreta en lugar de buscar
        el último archivo publicado.

    Configuración (src/config.py):
      - noaa_lookback_days (1460): histórico máximo a inspeccionar.
      - noaa_scan_years (5): años hacia atrás que se sondean con HEAD.
      - noaa_csvzst_base_url: blob OCM con CSV.ZST diario (vigente desde 2024).
      - noaa_csvzst_cutover_date (2024-01-01): antes se usa el ZIP legacy.
      - noaa_download_timeout_seconds (300): descarga de ~265 MB comprimidos.
    """
)
def discovery_ingestion_dag():

    @task(task_id="ensure_partition", pool=POSTGRES_POOL, execution_timeout=timedelta(minutes=5))
    def ensure_partition(**context) -> dict:
        """Auto-reparación (D7): si DAG 00 falló, garantiza la partición
        del día lógico antes de descargar o escribir nada."""
        logical = context.get("data_interval_start") or datetime.utcnow()
        day = logical.date()
        with get_engine().begin() as conn:
            status = conn.execute(
                text("SELECT metadata.ensure_daily_partition(:p, :d, true)"),
                {"p": BRONZE_PARENT, "d": day},
            ).scalar_one()
        logger.info("Partición Bronze %s: %s", day, status)
        return {"day": str(day), "status": status}

    @task(task_id="ingest_wpi_ports", pool=POSTGRES_POOL, execution_timeout=timedelta(minutes=15))
    def ingest_ports() -> dict:
        logger.info("Iniciando ingesta de Puertos (WPI via Hugging Face)...")
        return run_wpi()

    @task(task_id="ingest_noaa_ais", execution_timeout=timedelta(hours=2))
    def ingest_ais(**context) -> dict:
        """Busca el último archivo NOAA publicado y lo ingesta de forma idempotente."""
        logical_date = context.get("data_interval_start") or datetime.utcnow()
        forced = (context.get("dag_run").conf or {}).get("noaa_date") if context.get("dag_run") else None

        def url_for(value: date) -> str:
            """URL según formato vigente: CSV.ZST del blob desde el cutover, ZIP legacy antes."""
            if value >= settings.noaa_csvzst_cutover_date:
                return (
                    f"{settings.noaa_csvzst_base_url}/csv{value.year}/"
                    f"ais-{value.isoformat()}.csv.zst"
                )
            return (
                "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/"
                f"{value.year}/AIS_{value.year}_{value.month:02d}_{value.day:02d}.zip"
            )

        with httpx.Client(timeout=30.0, follow_redirects=True) as client:
            def available(value: date) -> bool:
                try:
                    return client.head(url_for(value)).status_code == 200
                except httpx.HTTPError:
                    return False

            if forced:
                candidates = [datetime.strptime(forced, "%Y-%m-%d").date()]
                logger.info("Override manual de NOAA: %s", forced)
            else:
                end = logical_date.date()
                candidates = []
                if available(end):
                    candidates = [end]
                else:
                    for year in range(end.year, end.year - settings.noaa_scan_years, -1):
                        probe = date(year, 1, 1)
                        if available(probe):
                            lo, hi = probe, min(date(year, 12, 31), end)
                            while lo < hi:
                                mid = lo + (hi - lo) // 2
                                if available(mid):
                                    lo = mid + timedelta(days=1)
                                else:
                                    hi = mid
                            for back in range(8):
                                day = (lo - timedelta(days=1)) - timedelta(days=back)
                                if available(day):
                                    candidates = [day]
                                    break
                            break
                    if not candidates:
                        raise ValueError(
                            f"NOAA no tiene archivos en los últimos {settings.noaa_lookback_days} días"
                        )

            day = candidates[0]
            url = url_for(day)
            formato = "csv.zst" if url.endswith(".zst") else "zip"
            logger.info("Último archivo NOAA disponible: %s (%s)", url.rsplit("/", 1)[-1], formato)
            try:
                meta = run_ingestion(source="noaa", url=url)
                meta["data_date"] = str(day)
                return meta
            except Exception as exc:
                raise ValueError(
                    f"No se pudo descargar el archivo diario de NOAA ({url}): {exc}"
                ) from exc

    @task(task_id="load_to_bronze", pool=POSTGRES_POOL, execution_timeout=timedelta(hours=2))
    def load_to_bronze(meta: dict) -> dict:
        if meta.get("status") == "already_processed":
            return {"ingestion_run_id": meta["ingestion_run_id"], "rows": 0, "status": "already_processed"}
        ing_id = meta["ingestion_run_id"]
        rows = write_bronze_from_landing(ing_id)
        mark_run_completed(ing_id, rows)
        return {"ingestion_run_id": ing_id, "rows": rows, "status": "created"}

    @task(task_id="run_quality_gate_1", pool=POSTGRES_POOL, execution_timeout=timedelta(minutes=30))
    def run_qg1(bronze_meta: dict) -> dict:
        if bronze_meta.get("status") == "already_processed":
            return {"status": "skipped", "reason": "already_processed"}
        run_id = bronze_meta["ingestion_run_id"]
        with get_engine().begin() as conn:
            # 1) Preferir el período declarado por la ingesta en metadata.
            row = conn.execute(
                text("SELECT data_period_start, data_period_end "
                     "FROM metadata.ingestion_runs WHERE ingestion_run_id = :r"),
                {"r": run_id},
            ).mappings().first()
            window_start = row["data_period_start"] if row else None
            window_end = row["data_period_end"] if row else None

            # 2) Si falta, derivarlo de los datos REALES del run (nunca del logical date).
            if window_start is None or window_end is None:
                data = conn.execute(
                    text("SELECT MIN(position_ts) AS lo, "
                         "MAX(position_ts) + interval '1 microsecond' AS hi "
                         "FROM bronze.bronze_ais_position "
                         "WHERE ingestion_run_id = :r"),
                    {"r": run_id},
                ).mappings().first()
                if data:
                    window_start = window_start or data["lo"]
                    window_end = window_end or data["hi"]

        if window_start is None or window_end is None:
            raise ValueError("No se pudo derivar la ventana de fechas del run " + run_id)

        logger.info("QG1 ventana (datos reales): %s .. %s", window_start, window_end)
        return run_quality_gate_1(run_id, window_start, window_end)

    particion = ensure_partition()
    puertos = ingest_ports()
    ais = ingest_ais()

    # La auto-reparación corre ANTES de cualquier descarga/escritura.
    particion >> puertos
    particion >> ais

    bronze = load_to_bronze(ais)
    qg1 = run_qg1(bronze)
    puertos >> qg1

discovery_ingestion_dag()
