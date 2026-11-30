import asyncio
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import Any, Self

from asyncpg import Record, create_pool
from asyncpg.pool import Pool

from everbase._internal.acquire import AcquireContext
from everbase.connection import Connection


class Database:
    def __init__(
        self,
        dsn: str,
        *,
        min_size: int = 5,
        max_size: int = 5,
        max_queries: int = 50000,
        max_inactive_connection_lifetime: float = 120,
        command_timeout: float = 60,
        record_class: type[Record] = Record,
        **connect_kwargs: Any,
    ) -> None:
        self._dsn: str = dsn
        self._pool_kwargs: dict[str, Any] = {
            "min_size": min_size,
            "max_size": max_size,
            "max_queries": max_queries,
            "max_inactive_connection_lifetime": max_inactive_connection_lifetime,
            "command_timeout": command_timeout,
            "record_class": record_class,
            **connect_kwargs,
        }

        self._pool: Pool | None = None
        self._pool_lock: asyncio.Lock = asyncio.Lock()

    @property
    def pool(self) -> Pool:
        """The underlying asyncpg pool. Only available while the database is connected."""
        if self._pool is None:
            raise RuntimeError("Database is not connected: use 'async with Database(...)' or await database.connect()")

        return self._pool

    def acquire(self, *, timeout: float | None = None) -> AbstractAsyncContextManager[Connection]:
        return AcquireContext(self.pool.acquire(timeout=timeout))

    async def connect(self) -> None:
        if self._pool is not None:
            return

        async with self._pool_lock:
            if self._pool is not None:
                return

            self._pool = await create_pool(self._dsn, **self._pool_kwargs)

    async def close(self) -> None:
        async with self._pool_lock:
            pool, self._pool = self._pool, None

        self._pool_lock = asyncio.Lock()

        if pool is not None:
            await pool.close()

    async def __aenter__(self) -> Self:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()
