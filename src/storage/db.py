"""Async database engine and session management.

TimescaleDB (pg18) via SQLAlchemy Core + asyncpg. Connection settings come
from environment variables; `models.py` defines the schema against the shared
`metadata` instance re-exported here.

The engine is created lazily so importing this module never opens a
connection; call `init_db()` at app startup (or `test_connection()` for a
one-off check).
"""
from __future__ import annotations

import os

from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

load_dotenv()

DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_HOST = os.environ["DB_HOST"]
DB_PORT = os.environ["DB_PORT"]
DB_NAME = os.environ["DB_NAME"]

DB_URL = f"postgresql+asyncpg://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker | None = None


def get_engine() -> AsyncEngine:
    """Return the lazily-initialized global async engine."""
    global _engine
    if _engine is None:
        _engine = create_async_engine(DB_URL, echo=False, pool_pre_ping=True)
    return _engine


def get_session_factory() -> async_sessionmaker:
    """Return a cached async sessionmaker bound to the global engine."""
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            get_engine(), expire_on_commit=False
        )
    return _session_factory


async def init_db() -> AsyncEngine:
    """Initialize the engine and create tables defined on `metadata`.

    This is the app-startup hook. It does NOT apply Timescale hypertable /
    compression / retention policies — those are raw-SQL/Alembic migrations,
    not native SQLAlchemy constructs (see Database_Spec.md).
    """
    from .models import metadata

    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)
    return engine


# async def test_connection() -> None:
#     """One-off connectivity check used by `python -m src.storage.db`."""
#     from sqlalchemy import text

#     engine = get_engine()
#     try:
#         async with engine.connect() as conn:
#             result = await conn.execute(text("SELECT 1"))
#             print("Database connection successful:", result.scalar())
#     except Exception as e:
#         print("Database connection failed:", e)
#     finally:
#         await engine.dispose()
async def test_connection() -> int:
    """One-off connectivity check used by `python -m src.storage.db`."""
    from sqlalchemy import text

    engine = get_engine()
    return_value = 0  # Default to 0 if it fails
    
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            scalar_res = result.scalar()
            print("Database connection successful:", scalar_res)
            return_value = 1 if scalar_res == 1 else 0
    except Exception as e:
        print("Database connection failed:", e)
        return_value = 0
    finally:
        # This will ALWAYS run before the function exits
        await engine.dispose()
        
    return return_value

if __name__ == "__main__":
    import asyncio

    if asyncio.run(test_connection()):
        asyncio.run(init_db())

