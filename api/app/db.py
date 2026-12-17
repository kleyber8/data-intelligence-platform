from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from api.app.core.config import settings

# Motor asíncrono usando psycopg v3 (compatible con Python 3.14)
engine = create_async_engine(
    settings.database_url,
    echo=False,
    pool_pre_ping=True,
    # D7: la API comparte PostgreSQL con el batch. Se alinea con api_pool
    # (3 slots de Airflow) y con ALTER ROLE api_user CONNECTION LIMIT 3.
    pool_size=3,
    max_overflow=0,
    pool_timeout=10,
    pool_recycle=1800,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autocommit=False,
    autoflush=False,
)

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Dependencia que provee una sesión de BD por petición."""
    async with AsyncSessionLocal() as session:
        yield session
