from collections.abc import Callable
from types import TracebackType
from typing import Any, cast

import pytest
from asyncpg.pool import Pool, PoolConnectionProxy

from everbase import Connection, Database

_DSN = "postgres://localhost/test"


class FakeConnection:
    pass


class FakeAcquireContext:
    async def __aenter__(self) -> PoolConnectionProxy:
        return cast(Any, FakeConnection())

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class FakePool:
    def __init__(self) -> None:
        self.closed: bool = False
        self.acquire_called: bool = False

    def acquire(self, *, timeout: float | None = None) -> FakeAcquireContext:
        del timeout
        self.acquire_called = True
        return FakeAcquireContext()

    async def close(self) -> None:
        self.closed = True


def make_pool_factory(created: list[FakePool]) -> Callable[..., Any]:
    async def create_pool(_dsn: str, **_kwargs: Any) -> Pool:
        pool = FakePool()
        created.append(pool)
        return cast(Any, pool)

    return create_pool


@pytest.fixture
def created_pools(monkeypatch: pytest.MonkeyPatch) -> list[FakePool]:
    created: list[FakePool] = []
    monkeypatch.setattr("everbase.database.create_pool", make_pool_factory(created))
    return created


def test_acquire_requires_connection() -> None:
    database = Database(_DSN)

    with pytest.raises(RuntimeError, match="not connected"):
        database.acquire()


def test_pool_requires_connection() -> None:
    database = Database(_DSN)

    with pytest.raises(RuntimeError, match="not connected"):
        database.pool  # noqa: B018


async def test_async_context_manager_connects_and_closes(created_pools: list[FakePool]) -> None:
    database = Database(_DSN)

    async with database:
        assert database.pool is created_pools[0]

    assert database._pool is None  # pyright: ignore[reportPrivateUsage]
    assert created_pools[0].closed

    with pytest.raises(RuntimeError, match="not connected"):
        database.pool  # noqa: B018


async def test_connect_after_close_creates_new_pool(created_pools: list[FakePool]) -> None:
    database = Database(_DSN)

    await database.connect()
    await database.close()
    await database.connect()

    assert len(created_pools) == 2
    assert created_pools[0].closed is True
    assert created_pools[1].closed is False

    await database.close()

    assert created_pools[1].closed is True


async def test_acquire_yields_connection(created_pools: list[FakePool]) -> None:
    database = Database(_DSN)

    async with database:  # noqa: SIM117
        async with database.acquire() as connection:
            assert isinstance(connection, Connection)

    assert created_pools[0].acquire_called is True


async def test_close_is_idempotent(created_pools: list[FakePool]) -> None:
    database = Database(_DSN)

    await database.close()
    await database.connect()
    await database.close()
    await database.close()

    assert created_pools[0].closed is True
