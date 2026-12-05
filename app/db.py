"""Async PostgreSQL connection pool and idempotent SQL migration runner."""

from __future__ import annotations

import logging
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.config import Settings

logger = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
MIGRATION_FILES = (
    "001_raw_layer.sql",
    "002_staging_layer.sql",
    "003_analytics_marts.sql",
)


class Database:
    """Manages the psycopg3 async connection pool and schema bootstrap."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self.pool = AsyncConnectionPool(
            conninfo=settings.database_url,
            min_size=settings.db_pool_min_size,
            max_size=settings.db_pool_max_size,
            kwargs={"row_factory": dict_row, "autocommit": False},
            open=False,
        )

    async def open(self) -> None:
        """Open pool connections and ensure all 3 ETL SQL layers exist."""
        await self.pool.open(wait=True, timeout=30.0)
        await self.run_migrations()
        logger.info("database_pool_ready", extra={"pool_max_size": self._settings.db_pool_max_size})

    async def close(self) -> None:
        """Gracefully close the connection pool."""
        await self.pool.close()
        logger.info("database_pool_closed")

    async def run_migrations(self) -> None:
        """Execute ordered idempotent DDL scripts for raw, staging, and mart layers."""
        async with self.pool.connection() as conn:
            for filename in MIGRATION_FILES:
                sql_path = SQL_DIR / filename
                ddl = sql_path.read_text(encoding="utf-8")
                await conn.execute(ddl)
            await conn.commit()
        logger.info("sql_migrations_applied", extra={"files": list(MIGRATION_FILES)})

    async def healthcheck(self) -> bool:
        """Verify PostgreSQL connectivity."""
        async with self.pool.connection() as conn, conn.cursor() as cur:
            await cur.execute("SELECT 1 AS ok")
            row = await cur.fetchone()
            return bool(row and row["ok"] == 1)
