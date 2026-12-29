"""Configuración tipada del proyecto. Carga variables desde .env."""
from __future__ import annotations

from datetime import date
from functools import lru_cache
from pathlib import Path

from pydantic import AliasChoices, Field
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

    # ============================================================
    # Fase 10 — Capa de Inteligencia LLM
    # Parámetros sobrescribibles por entorno (.env). Los secretos
    # (GEMINI_API_KEY / ZAI_API_KEY) se declaran sin valor por defecto,
    # se leen del entorno y NUNCA se loguean ni incluyen en prompts.
    # ============================================================

    # Credenciales (nombres de variable, nunca valores hardcodeados).
    gemini_api_key: str = ""
    zai_api_key: str = ""

    # Modelo Gemini primario. String libre; default "gemini-3.5-flash-lite".
    # Verificado 2026-12-21: la familia 2.5 devuelve 404 para cuentas nuevas;
    # 3.5-flash-lite responde 200 con latencia ~1.9 s en tier gratuito.
    gemini_model: str = "gemini-3.5-flash-lite"
    # Modelo GLM de fallback (compatible OpenAI). Default "glm-4.7-flash".
    zai_model: str = "glm-4.7-flash"
    # Base URL de la API compatible OpenAI de Z.AI.
    # Default "https://api.z.ai/api/paas/v4". Se acepta también ZAI_BASE_URL
    # por compatibilidad con entornos previos.
    zai_api_base_url: str = Field(
        default="https://api.z.ai/api/paas/v4",
        validation_alias=AliasChoices(
            "ZAI_API_BASE_URL", "zai_api_base_url", "ZAI_BASE_URL", "zai_base_url"
        ),
    )

    # Timeout estricto por llamada LLM, en segundos. Rango 1-120, default 20.
    llm_timeout_seconds: int = Field(default=20, ge=1, le=120)
    # Tope de tokens de salida por respuesta. Rango 100-8192, default 2048.
    # Medición 2026-12-29: con 900 tokens, Gemini alcanzaba 883-884 tokens y
    # truncaba el JSON antes de cerrar las llaves; 2048 deja margen para
    # summary_md de 150-300 palabras + razonamiento del fallback GLM.
    llm_max_tokens: int = Field(default=2048, ge=100, le=8192)
    # Temperatura de muestreo. Rango 0.0-1.0, default 0.1 (baja creatividad
    # para priorizar fidelidad a las métricas inyectadas).
    llm_temperature: float = Field(default=0.1, ge=0.0, le=1.0)
    # Top-K de muestreo del LLM y, además, número máximo de eventos/IDs que
    # se inyectan en el contexto. Rango 1-50, default 5.
    llm_top_k: int = Field(default=5, ge=1, le=50)
    # Tolerancia relativa (%) al validar cifras decimales/porcentajes citadas
    # por el LLM frente a source_metrics. Rango 0-100, default 0.5 (%).
    # Los enteros se validan con igualdad exacta.
    llm_numeric_tolerance_pct: float = Field(default=0.5, ge=0.0, le=100.0)
    # TTL de la caché de briefings en metadata.llm_cache. Rango 1-720 h,
    # default 72 h. Evita llamadas repetidas con el mismo source_hash.
    llm_cache_ttl_hours: int = Field(default=72, ge=1, le=720)
    # Reintentos ante error transitorio (429/timeout/5xx) por proveedor.
    # Rango 0-5, default 1 (un reintento respetando Retry-After).
    llm_max_retries: int = Field(default=1, ge=0, le=5)
    # Presupuesto diario máximo de tokens (entrada+salida) agregado en
    # metadata.llm_runs. Rango >=0, default 200.000 tokens/día. Al excederse
    # se corta la llamada LLM y el servicio usa el fallback determinista.
    llm_daily_token_budget: int = Field(default=200_000, ge=0)
    # Circuit breaker por proveedor: fallos consecutivos que lo abren.
    # Rango 1-20, default 3.
    llm_circuit_breaker_threshold: int = Field(default=3, ge=1, le=20)
    # Cooldown del circuit breaker abierto, en segundos. Rango 1-3600,
    # default 120 s.
    llm_circuit_breaker_cooldown_seconds: int = Field(default=120, ge=1, le=3600)
    # Orden de proveedores a intentar. Valores permitidos: "gemini", "glm".
    # Default ["gemini", "glm"] (primario Gemini, fallback GLM).
    provider_priority: list[str] = Field(default_factory=lambda: ["gemini", "glm"])
    # Tarifas opcionales para estimar coste en metadata.llm_runs (USD por
    # 1M de tokens). Default 0.0 para no inventar tarifas; sobrescribir si
    # el proveedor factura.
    llm_input_cost_per_1m_usd: float = Field(default=0.0, ge=0.0)
    llm_output_cost_per_1m_usd: float = Field(default=0.0, ge=0.0)

    # Umbrales de detección determinista de eventos (Fase 10).
    # Score de congestión 0-100 a partir del cual se emite congestion_high.
    # Rango 0-100, default 75.0 (alineado con nivel "critical" de Gold).
    event_congestion_high_score: float = Field(default=75.0, ge=0.0, le=100.0)
    # Desviación porcentual del score diario frente a la media de 7 días
    # previos para emitir congestion_deviation. Rango >=0, default 25.0 %.
    event_congestion_deviation_pct: float = Field(default=25.0, ge=0.0)
    # Score mínimo (nudos de delta) para considerar una anomalía relevante.
    # Rango >=0, default 5.0.
    event_anomaly_min_score: float = Field(default=5.0, ge=0.0)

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
