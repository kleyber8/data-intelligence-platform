"""Engine SQLAlchemy de la capa de inteligencia.

Usa el driver ``psycopg2`` si está instalado (compatibilidad Airflow) y
cae al driver ``psycopg`` (v3) cuando solo está disponible ese paquete.
"""
from __future__ import annotations

from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from src.config import settings


def _database_dsn() -> str:
    """Devuelve el DSN con el driver PostgreSQL disponible en el entorno."""
    try:
        import psycopg2  # noqa: F401
    except ModuleNotFoundError:
        return settings.postgres_dsn.replace(
            "postgresql+psycopg2://", "postgresql+psycopg://", 1
        )
    return settings.postgres_dsn


@lru_cache(maxsize=1)
def get_engine() -> Engine:
    """Devuelve un Engine de SQLAlchemy cacheado para la capa de inteligencia."""
    return create_engine(
        _database_dsn(),
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
        future=True,
    )
