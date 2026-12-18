"""Configuración tipada del proyecto. Carga variables desde .env."""
from __future__ import annotations

from datetime import date
from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Aplicación
    app_name: str = "data-intelligence-platform"
    app_env: str = "development"
    app_debug: bool = True
    log_level: str = "INFO"
    timezone: str = "UTC"

    # Data Lake
    data_lake_root: Path = Field(default=Path("./data"))
    data_lake_raw_dir: Path = Field(default=Path("./data/raw"))
    data_lake_bronze_dir: Path = Field(default=Path("./data/bronze"))
    data_lake_silver_dir: Path = Field(default=Path("./data/silver"))
    data_lake_gold_dir: Path = Field(default=Path("./data/gold"))
    data_lake_quarantine_dir: Path = Field(default=Path("./data/quarantine"))
    data_lake_metadata_dir: Path = Field(default=Path("./data/metadata"))

    # S3 / MinIO
    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key_id: str = "minioadmin"
    s3_secret_access_key: str = "minioadmin"
    s3_bucket_raw: str = "maritime-raw"
    s3_bucket_bronze: str = "maritime-bronze"
    s3_region: str = "us-east-1"

    # PostgreSQL
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "maritime"
    postgres_user: str = "maritime_user"
    postgres_password: str = "change_me_dev_only"

    # Global Fishing Watch (fuente complementaria, nunca reemplaza a NOAA)
    gfw_api_token: str = ""
    gfw_api_access_token: str = ""
    gfw_api_base_url: str = "https://gateway.api.globalfishingwatch.org/v3"
    gfw_attribution: str = "Data provided by Global Fishing Watch"
    # Semántica del gate: now() - MAX(start_ts) de gold_gfw.fact_gfw_port_calls.
    # Latencia real observada GFW: ~114 h (medida 2026-12-17).
    # 120 h = observado + margen de seguridad. Sobrescribible por entorno.
    gfw_freshness_hours: int = 120

    # NOAA migró en 2024 del ZIP anual (coast.noaa.gov, 404 desde 2024) al
    # CSV.ZST diario en el blob de OCM. URL verificada con HEAD 200 el 2026-12-17.
    # Formato: {base}/csv{YEAR}/ais-{YYYY-MM-DD}.csv.zst
    noaa_csvzst_base_url: str = "https://noaaocm.blob.core.windows.net/ais/csv2"
    # Fecha de corte: desde aquí se usa el blob; antes se mantiene el ZIP legacy.
    noaa_csvzst_cutover_date: date = date(2024, 1, 1)
    # Fichero diario del blob ~265 MB comprimidos; 300 s evitan timeouts HTTP.
    noaa_download_timeout_seconds: int = 300
    # NOAA publica datos históricos con años de retraso. 1460 días (4 años)
    # permite encontrar el último archivo publicado (2023-12-31 en el ZIP legacy).
    noaa_lookback_days: int = 1460
    noaa_scan_years: int = 5

    def require_gfw_token(self) -> str:
        """Fail-fast: ninguna llamada a GFW sin token personal válido."""
        token = (self.gfw_api_token or self.gfw_api_access_token or "").strip()
        if not token:
            raise RuntimeError(
                "GFW_API_TOKEN/GFW_API_ACCESS_TOKEN no configurado. Regístrate en "
                "https://globalfishingwatch.org/our-apis/tokens/signup, crea un token "
                "y añádelo a .env antes de ejecutar los DAGs de GFW."
            )
        return token

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
