"""DAG 08 — Capa de inteligencia LLM (Fase 10).

Independiente de DAG 01-07: solo consume Gold/Reconciliation y nunca se
encadena inversamente. Si el proveedor LLM falla, este DAG falla pero los
DAGs 01-07 continúan. La lógica de detección/generación vive en
``intelligence.events`` e ``intelligence.service``.

Data provided by Global Fishing Watch
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from airflow.decorators import dag, task
from sqlalchemy import text

from src.config import settings
from src.storage.db import get_engine

# Nota: el repo se monta en PYTHONPATH (igual que en DAG 01-07), por lo que
# `src` e `intelligence` se importan directamente sin manipular sys.path.
logger = logging.getLogger(__name__)

POOL = "postgres_write"
DEFAULT_BRIEFING_TYPES = ("daily_ops", "anomaly_explain", "reconciliation_summary")
VALID_BRIEFING_TYPES = frozenset(DEFAULT_BRIEFING_TYPES)
VALID_STATUSES = frozenset({"validated", "validated_fallback", "needs_review"})


def _resolve_config(context: dict[str, Any]) -> dict[str, Any]:
    """Resuelve los parámetros de la corrida desde ``dag_run.conf``.

    Args:
        context: Contexto de ejecución de Airflow.

    Returns:
        Dict con ``data_interval`` (ISO), ``briefing_types`` y ``top_k``.

    Raises:
        ValueError: Si algún parámetro tiene formato o valor inválido.
    """
    dr = context.get("dag_run")
    conf = dict(dr.conf or {}) if dr else {}
    logical = (
        context.get("execution_date")
        or context.get("logical_date")
        or context.get("data_interval_start")
    )
    if logical is None:
        raise ValueError("Falta execution_date en el contexto de Airflow")
    raw_day = conf.get("data_interval", (logical - timedelta(days=1)).date().isoformat())
    try:
        day = date.fromisoformat(str(raw_day))
    except (TypeError, ValueError) as exc:
        raise ValueError("dag_run.conf.data_interval debe ser YYYY-MM-DD") from exc

    raw_types = conf.get("briefing_types", list(DEFAULT_BRIEFING_TYPES))
    if isinstance(raw_types, str):
        raw_types = [raw_types]
    if not isinstance(raw_types, (list, tuple)) or not raw_types:
        raise ValueError("dag_run.conf.briefing_types debe ser una lista no vacía")
    types = list(dict.fromkeys(str(item) for item in raw_types))
    invalid = [item for item in types if item not in VALID_BRIEFING_TYPES]
    if invalid:
        raise ValueError(f"briefing_types no soportados: {', '.join(invalid)}")

    try:
        top_k = int(conf.get("top_k", settings.llm_top_k))
    except (TypeError, ValueError) as exc:
        raise ValueError("dag_run.conf.top_k debe ser un entero") from exc
    if not 1 <= top_k <= 50:
        raise ValueError("dag_run.conf.top_k debe estar entre 1 y 50")
    return {"data_interval": day.isoformat(), "briefing_types": types, "top_k": top_k}


def _jsonable(value: Any) -> Any:
    """Convierte fechas y Decimal a tipos serializables por XCom JSON."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


@dag(
    dag_id="dag_08_intelligence",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",  # posterior a DAG 07 (05:00)
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["intelligence", "llm"],
    doc_md="""
    DAG 08 — capa de inteligencia (Fase 10). Corre a las 06:00, tras DAG 07.

    Parámetros (dag_run.conf):
      - data_interval (YYYY-MM-DD): día a analizar. Por defecto, el día
        anterior al execution_date.
      - briefing_types (lista): subconjunto de
        ["daily_ops", "anomaly_explain", "reconciliation_summary"].
        Por defecto los tres.
      - top_k (int): máximo de eventos por tipo (1-50). Por defecto
        settings.llm_top_k.

    Aislamiento: sin ExternalTaskSensor y sin dependencias inversas. Un fallo
    del LLM no bloquea DAG 01-07. Fallback determinista en intelligence.service.

    Data provided by Global Fishing Watch
    """,
)
def intelligence_dag() -> None:
    """Define el flujo wait -> detect -> generate -> validate -> publish."""

    @task(task_id="wait_gold_ready", execution_timeout=timedelta(minutes=2))
    def wait_gold_ready(**context: Any) -> dict:
        """Comprueba que Gold tenga datos; resuelve la configuración."""
        with get_engine().connect() as conn:
            gold_rows = conn.execute(
                text("SELECT COUNT(*) FROM gold.fact_vessel_voyage")
            ).scalar_one()
            recon_rows = conn.execute(
                text("SELECT COUNT(*) FROM reconciliation.reconciliation_port_visits")
            ).scalar_one()
        logger.info("Gold listo: voyages=%s; reconciliation=%s", gold_rows, recon_rows)
        if int(gold_rows) == 0:
            raise ValueError(
                "Gold sin datos: gold.fact_vessel_voyage está vacío; no se genera inteligencia"
            )
        return _resolve_config(context)

    @task(
        task_id="detect_events",
        pool=POOL,
        execution_timeout=timedelta(minutes=10),
    )
    def detect_events(cfg: dict) -> dict:
        """Detecta y persiste los eventos deterministas del día."""
        from intelligence.events import detect_events as run_detection

        events = run_detection(date.fromisoformat(cfg["data_interval"]), top_k=cfg["top_k"])
        logger.info("Eventos detectados: %s | %s", len(events), settings.gfw_attribution)
        return {"events": len(events)}

    @task(
        task_id="generate_briefings",
        pool=POOL,
        execution_timeout=timedelta(minutes=30),
    )
    def generate_briefings(cfg: dict, detection: dict) -> dict:
        """Genera los briefings; un error por tipo no bloquea los demás."""
        from intelligence.service import generate_briefing

        day = date.fromisoformat(cfg["data_interval"])
        briefings: list[dict] = []
        failures: list[dict] = []
        for briefing_type in cfg["briefing_types"]:
            try:
                result = generate_briefing(
                    briefing_type=briefing_type, data_interval=day, target_id=None
                )
            except Exception as exc:
                logger.error("Briefing %s falló: %s", briefing_type, type(exc).__name__)
                failures.append({"briefing_type": briefing_type, "error": type(exc).__name__})
                continue
            briefings.append(_jsonable(result))
        logger.info("Briefings generados: %s; fallidos: %s", len(briefings), len(failures))
        return {"briefings": briefings, "failures": failures, "events": detection["events"]}

    @task(task_id="validate_outputs", execution_timeout=timedelta(minutes=2))
    def validate_outputs(generated: dict) -> dict:
        """Verifica estado y ``structured_json`` de cada briefing."""
        briefings = generated["briefings"]
        if not briefings:
            raise ValueError("No se generó ningún briefing")
        issues: list[str] = []
        for briefing in briefings:
            label = briefing.get("briefing_type", "?")
            if briefing.get("status") not in VALID_STATUSES:
                issues.append(f"{label}: status inválido")
            if not isinstance(briefing.get("structured_json"), dict) or not briefing["structured_json"]:
                issues.append(f"{label}: structured_json vacío")
        if issues:
            raise ValueError("Briefings inválidos: " + "; ".join(issues))
        return {"checked": len(briefings), "statuses": [b["status"] for b in briefings]}

    @task(task_id="publish_summary", execution_timeout=timedelta(minutes=1))
    def publish_summary(
        validation: dict, generated: dict, detection: dict, cfg: dict
    ) -> str:
        """Publica conteos, proveedor/modelo y atribución. Nunca registra claves."""
        providers = sorted({b.get("provider", "unknown") for b in generated["briefings"]})
        models = sorted({b.get("model", "unknown") for b in generated["briefings"]})
        summary = {
            "data_interval": cfg["data_interval"],
            "events_detected": detection["events"],
            "briefings_validated": validation["checked"],
            "briefings_failed": len(generated["failures"]),
            "providers": providers,
            "models": models,
            "attribution": settings.gfw_attribution,
        }
        payload = json.dumps(summary, ensure_ascii=False)
        logger.info("Resumen inteligencia: %s", payload)
        return payload

    cfg = wait_gold_ready()
    detection = detect_events(cfg)
    generated = generate_briefings(cfg, detection)
    validated = validate_outputs(generated)
    publish_summary(validated, generated, detection, cfg)


intelligence_dag()
