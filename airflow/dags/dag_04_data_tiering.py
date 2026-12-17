"""Fase 9 (D8) — exportación semestral de particiones antiguas a Cloudflare R2.

REGLA DE ORO: nunca DROP PARTITION. Flujo:
  EXPORT (COPY CSV -> Polars Parquet -> R2) -> VERIFY (SHA-256) -> DETACH CONCURRENTLY.
El DETACH convierte la partición en tabla independiente; NO libera espacio por sí
solo. No se elimina nada: la tabla desacoplada se conserva como rollback.
"""
from datetime import datetime, timedelta
import hashlib
import logging
import os
import re
import shutil
import tempfile
from pathlib import Path

import boto3
import polars as pl
from airflow.decorators import dag, task
from sqlalchemy import text

from src.storage.db import get_engine

logger = logging.getLogger(__name__)

# Se leen con getenv para que la importación del DAG no falle si aún no se
# configuraron las credenciales R2 en .env.
R2_ACCOUNT_ID = os.getenv("R2_ACCOUNT_ID", "")
R2_ACCESS_KEY_ID = os.getenv("R2_ACCESS_KEY_ID", "")
R2_SECRET_ACCESS_KEY = os.getenv("R2_SECRET_ACCESS_KEY", "")
R2_BUCKET = os.getenv("R2_BUCKET", "")
PART_RE = re.compile(r"^bronze_ais_position_(\d{4}_\d{2}_\d{2})$")


def r2_client():
    if not all([R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET]):
        raise RuntimeError("Faltan variables R2_* en .env (R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET)")
    return boto3.client(
        "s3",
        endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
        aws_access_key_id=R2_ACCESS_KEY_ID,
        aws_secret_access_key=R2_SECRET_ACCESS_KEY,
        region_name="auto",
    )


def safe_part(name: str) -> str:
    if not PART_RE.fullmatch(name):
        raise ValueError(f"Nombre de partición inválido: {name}")
    return name


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


@dag(
    dag_id="dag_04_data_tiering",
    start_date=datetime(2026, 1, 1),
    schedule="0 0 1 1,7 *",  # 1 enero y 1 julio
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 2,
                  "retry_delay": timedelta(minutes=10)},
    tags=["fase9", "tiering", "r2"],
)
def data_tiering_dag():

    @task(task_id="ensure_export_registry", pool="postgres_write")
    def ensure_registry() -> None:
        with get_engine().begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS metadata.partition_exports (
                    partition_name TEXT PRIMARY KEY,
                    range_start    DATE NOT NULL,
                    range_end      DATE NOT NULL,
                    row_count      BIGINT NOT NULL,
                    object_key     TEXT NOT NULL,
                    sha256         CHAR(64) NOT NULL,
                    exported_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
                    verified_at    TIMESTAMPTZ,
                    detached_at    TIMESTAMPTZ
                )
            """))

    @task(task_id="list_old_partitions")
    def list_old_partitions(**context) -> list:
        cutoff = context["data_interval_start"].date() - timedelta(days=365)
        with get_engine().begin() as conn:
            rows = conn.execute(text("""
                SELECT c.relname
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_inherits i ON i.inhrelid = c.oid
                JOIN pg_class p ON p.oid = i.inhparent
                WHERE n.nspname = 'bronze'
                  AND p.relname = 'bronze_ais_position'
                  AND c.relname ~ 'bronze_ais_position_[0-9]{4}_[0-9]{2}_[0-9]{2}$'
                  AND to_date(right(c.relname, 10), 'YYYY_MM_DD') < :cutoff
                  AND c.relname NOT IN (
                      SELECT partition_name FROM metadata.partition_exports
                      WHERE detached_at IS NOT NULL)
                ORDER BY c.relname
            """), {"cutoff": cutoff}).scalars().all()
        return [safe_part(r) for r in rows]

    @task(task_id="export_partition")
    def export_partition(part_name: str) -> dict:
        part_name = safe_part(part_name)
        day = datetime.strptime(part_name[-10:], "%Y_%m_%d").date()
        lo, hi = day, day + timedelta(days=1)
        key = (f"bronze/ais/year={day.year:04d}/month={day.month:02d}/"
               f"day={day.day:02d}/{part_name}.parquet")

        tmpdir = Path(tempfile.mkdtemp(prefix="tiering_"))
        try:
            csv_path = tmpdir / f"{part_name}.csv"
            parquet_path = tmpdir / f"{part_name}.parquet"

            # PostgreSQL 16 no sabe COPY a Parquet: CSV por stream + Polars Lazy API
            raw = get_engine().raw_connection()
            try:
                with raw.cursor() as cur:
                    with csv_path.open("wb") as fh:
                        cur.copy_expert(
                            f"COPY (SELECT * FROM bronze.{part_name}) "
                            "TO STDOUT WITH (FORMAT csv, HEADER true)",
                            fh,
                        )
            finally:
                raw.close()

            lazy = pl.scan_csv(str(csv_path))
            n_rows = lazy.select(pl.len()).collect().item()
            lazy.sink_parquet(str(parquet_path), compression="zstd")
            digest = sha256_file(parquet_path)

            r2_client().upload_file(str(parquet_path), R2_BUCKET, key)
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

        with get_engine().begin() as conn:
            conn.execute(text("""
                INSERT INTO metadata.partition_exports
                    (partition_name, range_start, range_end, row_count, object_key, sha256)
                VALUES (:p, :lo, :hi, :n, :key, :sha)
                ON CONFLICT (partition_name) DO NOTHING
            """), {"p": part_name, "lo": lo, "hi": hi, "n": n_rows,
                   "key": key, "sha": digest})
        return {"partition": part_name, "object_key": key,
                "rows": n_rows, "sha256": digest}

    @task(task_id="verify_export")
    def verify_export(info: dict) -> dict:
        head = r2_client().head_object(Bucket=R2_BUCKET, Key=info["object_key"])
        if head["ContentLength"] <= 0:
            raise ValueError("Objeto vacío en R2")
        with get_engine().begin() as conn:
            sha = conn.execute(text("""
                SELECT sha256 FROM metadata.partition_exports
                WHERE partition_name = :p
            """), {"p": info["partition"]}).scalar_one()
        if sha != info["sha256"]:
            raise ValueError("Checksum no coincide con el registro")
        with get_engine().begin() as conn:
            conn.execute(text("""
                UPDATE metadata.partition_exports SET verified_at = now()
                WHERE partition_name = :p
            """), {"p": info["partition"]})
        return info

    @task(task_id="detach_partition", pool="postgres_write")
    def detach_partition(info: dict) -> dict:
        part_name = safe_part(info["partition"])
        with get_engine().begin() as conn:
            ok = conn.execute(text("""
                SELECT verified_at IS NOT NULL
                FROM metadata.partition_exports WHERE partition_name = :p
            """), {"p": part_name}).scalar_one()
        if not ok:
            raise ValueError(f"Partición {part_name} no verificada: no se desacopla")

        # DETACH CONCURRENTLY NO puede ejecutarse dentro de una transacción.
        with get_engine().connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            conn.execute(text("SET lock_timeout = '5s'"))
            conn.execute(text(
                f"ALTER TABLE bronze.bronze_ais_position "
                f"DETACH PARTITION bronze.{part_name} CONCURRENTLY"
            ))
        with get_engine().begin() as conn:
            conn.execute(text("""
                UPDATE metadata.partition_exports SET detached_at = now()
                WHERE partition_name = :p
            """), {"p": part_name})
        return info

    @task(task_id="reconcile")
    def reconcile(detached: list) -> dict:
        with get_engine().begin() as conn:
            exportadas = conn.execute(text("""
                SELECT COALESCE(sum(row_count), 0) FROM metadata.partition_exports
                WHERE verified_at IS NOT NULL
            """)).scalar_one()
            adjuntas = conn.execute(text(
                "SELECT count(*) FROM bronze.bronze_ais_position"
            )).scalar_one()
            default_rows = conn.execute(text(
                "SELECT count(*) FROM bronze.bronze_ais_position_default"
            )).scalar_one()
        if default_rows:
            raise ValueError("La partición DEFAULT contiene filas tras el tiering")
        return {"exportadas": exportadas, "adjuntas": adjuntas,
                "default_rows": default_rows}

    registry = ensure_registry()
    viejas = list_old_partitions()
    registry >> viejas
    exportadas = export_partition.expand(part_name=viejas)
    verificadas = verify_export(exportadas)
    detachadas = detach_partition.expand(info=verificadas)
    reconcile(detachadas)


data_tiering_dag()
