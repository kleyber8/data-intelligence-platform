"""Ingesta NOAA AIS -> Data Lake (Parquet en MinIO) con IDEMPOTENCIA por checksum.

Soporta dos formatos reales publicados por NOAA:
  * ZIP anual legacy (coast.noaa.gov), vigente hasta 2023.
  * CSV.ZST diario (blob noaaocm), vigente desde 2024.
Ambos se normalizan al mismo contrato de columnas de bronze.bronze_ais_position.
"""
import hashlib
import logging
import uuid
import zipfile
from pathlib import Path
from datetime import datetime, timezone

import httpx
import polars as pl
from sqlalchemy import text

from src.config import settings
from src.storage.db import get_engine
from src.storage.s3_lake import upload_file

logger = logging.getLogger(__name__)
RAW_DIR = Path(settings.data_lake_raw_dir) / "maritime"

# Columnas de origen -> contrato canónico de Bronze. Se seleccionan por
# nombre real del cabecero, no por posición, para tolerar ambos formatos.
LEGACY_COLUMNS = {
    "MMSI": "mmsi", "BaseDateTime": "position_ts", "LAT": "latitude",
    "LON": "longitude", "SOG": "speed_over_ground", "COG": "course_over_ground",
    "Heading": "heading", "VesselName": "vessel_name",
    "VesselType": "vessel_type", "Status": "nav_status",
}
CSVZST_COLUMNS = {
    "mmsi": "mmsi", "base_date_time": "position_ts", "latitude": "latitude",
    "longitude": "longitude", "sog": "speed_over_ground", "cog": "course_over_ground",
    "heading": "heading", "vessel_name": "vessel_name",
    "vessel_type": "vessel_type", "status": "nav_status",
}

SQL_SELECT_PROCESSED = text("""
    SELECT ingestion_run_id, source_url, checksum_sha256, download_timestamp, rows_ingested
    FROM metadata.ingestion_runs
    WHERE status IN ('completed', 'validated')
      AND rows_ingested > 0
      AND ( source_system = :source_system
            AND ( source_url = :source_url OR checksum_sha256 = :checksum_sha256 ) )
    LIMIT 1
""")


def compute_sha256(path: Path) -> str:
    """Calcula SHA-256 del fichero descargado en chunks de 1 MiB.

    Args:
        path: Ruta local del fichero ZIP o CSV.ZST.

    Returns:
        Hex digest SHA-256 usado como llave de idempotencia.
    """
    sha256 = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def _select_processed_run(source_url: str | None = None, checksum_sha256: str | None = None,
                          source_system: str = "noaa") -> dict | None:
    """Busca un run ya completado por URL o checksum."""
    params = {
        "source_system": source_system,
        "source_url": source_url or "--unused--",
        "checksum_sha256": checksum_sha256 or "--unused--",
    }
    try:
        with get_engine().begin() as conn:
            row = conn.execute(SQL_SELECT_PROCESSED, params).mappings().first()
    except Exception as exc:
        # Justificado: la ausencia de metadata no debe impedir la ingesta;
        # se degrada a "sin run previo" y se registra el motivo.
        logger.warning("No se pudo consultar metadata.ingestion_runs: %s", exc)
        return None
    return dict(row) if row else None


def _download(url: str, dest: Path) -> None:
    """Descarga un fichero NOAA con timeout configurable y streaming."""
    logger.info("Descargando NOAA (%s): %s", _format_of(url), url)
    try:
        with httpx.stream(
            "GET", url, timeout=settings.noaa_download_timeout_seconds, follow_redirects=True
        ) as response:
            response.raise_for_status()
            with open(dest, "wb") as f:
                for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                    f.write(chunk)
    except httpx.HTTPError:
        dest.unlink(missing_ok=True)
        raise


def _format_of(url: str) -> str:
    """Devuelve 'zst' o 'zip' según la extensión de la URL."""
    return "zst" if url.endswith(".zst") else "zip"


def _extract_csv(compressed: Path, run_id: str) -> Path:
    """Extrae el CSV del ZIP legacy; para CSV.ZST devuelve el fichero tal cual."""
    if compressed.suffix == ".zst":
        return compressed
    with zipfile.ZipFile(compressed) as z:
        csv_name = z.namelist()[0]
        csv_path = Path("/tmp") / f"noaa_{run_id}.csv"
        z.extract(csv_name, path="/tmp")
        Path("/tmp", csv_name).rename(csv_path)
    compressed.unlink(missing_ok=True)
    return csv_path


def _canonical_scan(csv_path: Path) -> pl.LazyFrame:
    """Mapea el cabecero real (legacy o CSV.ZST) al contrato de Bronze."""
    header = pl.read_csv(csv_path, n_rows=0).columns
    mapping = CSVZST_COLUMNS if "mmsi" in header else LEGACY_COLUMNS
    missing = set(mapping) - set(header)
    if missing:
        raise ValueError(f"Esquema NOAA inesperado; faltan columnas {sorted(missing)}")
    mmsi_col = next(c for c in mapping if mapping[c] == "mmsi")
    lf = pl.scan_csv(csv_path, try_parse_dates=True, schema_overrides={mmsi_col: pl.Utf8})
    return lf.select([pl.col(src).alias(dst) for src, dst in mapping.items()])


def run_ingestion(source: str = "noaa", url: str | None = None) -> dict:
    """Descarga, normaliza y registra un fichero diario de NOAA.

    Args:
        source: Sistema de origen (por defecto 'noaa').
        url: URL del ZIP legacy o del CSV.ZST. Si falta se usa el último
            fichero legacy conocido por compatibilidad hacia atrás.

    Returns:
        Dict con ingestion_run_id, ruta local, estado y checksum, o
        `status=already_processed` si el checksum/URL ya fue ingestado.

    Raises:
        httpx.HTTPError: fallo de red o HTTP en la descarga.
        ValueError: el esquema del fichero no coincide con ningún formato.
    """
    run_id = str(uuid.uuid4())
    start_time = datetime.now(timezone.utc)
    target_url = url or "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2023/AIS_2023_01_01.zip"

    prev = _select_processed_run(source_url=target_url, source_system=source)
    if prev:
        logger.info("SKIP (pre-descarga): %s ya procesado como run=%s", target_url, prev["ingestion_run_id"])
        return {"ingestion_run_id": str(prev["ingestion_run_id"]), "local_path": None,
                "rows_ingested": 0, "status": "already_processed"}

    compressed = Path("/tmp") / f"noaa_{run_id}.{_format_of(target_url)}"
    _download(target_url, compressed)
    checksum = compute_sha256(compressed)
    prev = _select_processed_run(checksum_sha256=checksum, source_system=source)
    if prev:
        compressed.unlink(missing_ok=True)
        logger.info("SKIP (post-descarga): checksum ya procesado en run=%s", prev["ingestion_run_id"])
        return {"ingestion_run_id": str(prev["ingestion_run_id"]), "local_path": None,
                "rows_ingested": 0, "status": "already_processed"}

    csv_path = _extract_csv(compressed, run_id)
    partition_dir = RAW_DIR / f"year={start_time.year}" / f"month={start_time.month:02d}" / f"day={start_time.day:02d}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    local_parquet = partition_dir / f"ais_{run_id}.parquet"
    _canonical_scan(csv_path).sink_parquet(local_parquet, compression="zstd")
    if csv_path != compressed:
        csv_path.unlink(missing_ok=True)

    file_size = local_parquet.stat().st_size
    s3_key = f"raw/maritime/year={start_time.year}/month={start_time.month:02d}/day={start_time.day:02d}/{local_parquet.name}"
    upload_file(local_parquet, settings.s3_bucket_raw, s3_key)

    with get_engine().begin() as conn:
        conn.execute(text("""
            INSERT INTO metadata.ingestion_runs
            (ingestion_run_id, source_system, source_url, source_file, download_timestamp,
             file_size_bytes, checksum_sha256, rows_ingested, status)
            VALUES (:run_id, :source, :url, :local_path, :start_time,
                    :file_size, :checksum, 0, 'landed')
        """), {"run_id": run_id, "source": source, "url": target_url,
               "local_path": str(local_parquet), "start_time": start_time,
               "file_size": file_size, "checksum": checksum})

    logger.info("Run %s registrado (status=landed).", run_id)
    return {"ingestion_run_id": run_id, "local_path": str(local_parquet),
            "rows_ingested": 0, "status": "created", "checksum_sha256": checksum}


def mark_run_completed(ingestion_run_id: str, rows_ingested: int) -> None:
    """Marca un run como completado con el número de filas cargadas."""
    with get_engine().begin() as conn:
        conn.execute(text(
            "UPDATE metadata.ingestion_runs SET rows_ingested = :rows, status = 'completed', "
            "error_message = NULL WHERE ingestion_run_id = :run_id AND status IN ('landed', 'completed')"
        ), {"run_id": ingestion_run_id, "rows": int(rows_ingested)})
    logger.info("Run %s marcado como COMPLETED (%d filas).", ingestion_run_id, rows_ingested)


def mark_run_failed(ingestion_run_id: str, error_message: str) -> None:
    """Marca un run como fallido guardando el motivo (recortado a 1000 chars)."""
    with get_engine().begin() as conn:
        conn.execute(text(
            "UPDATE metadata.ingestion_runs SET status = 'failed', error_message = :error_message "
            "WHERE ingestion_run_id = :run_id AND status = 'landed'"
        ), {"run_id": ingestion_run_id, "error_message": error_message[:1000]})


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_ingestion(source="noaa")
