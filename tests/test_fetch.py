from collections.abc import Iterable, Sequence
from typing import Any, cast

import pytest
from asyncpg import Record
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Text, bindparam, select

from everbase import Connection, PreparedStatement

_METADATA = MetaData()
_USERS = Table(
    "users",
    _METADATA,
    Column("id", Integer),
    Column("name", Text),
)
_QUERY = select(_USERS.c.id, _USERS.c.name).where(_USERS.c.id == 1)
_ROWS = [cast(Any, {"id": 1, "name": "alice"}), cast(Any, {"id": 2, "name": "bob"})]


class UserModel(BaseModel):
    id: int
    name: str


# Fake asyncpg objects: fetchval/fetchmany intentionally use asyncpg's API names,
# while everbase exposes the same operations as fetch_val/fetch_many.
class FakeConnection:
    def __init__(self) -> None:
        self.rows: list[Record] = list(_ROWS)
        self.value: Any = 42
        self.queries: list[tuple[str, tuple[Any, ...], float | None]] = []

    async def fetch(self, query: str, *args: Any, timeout: float | None = None) -> list[Record]:
        self.queries.append((query, args, timeout))
        return self.rows

    async def fetchval(self, query: str, *args: Any, column: int = 0, timeout: float | None = None) -> Any:
        del column
        self.queries.append((query, args, timeout))
        return self.value

    async def fetchrow(self, query: str, *args: Any, timeout: float | None = None) -> Record | None:
        self.queries.append((query, args, timeout))
        return self.rows[0]

    async def fetchmany(
        self,
        query: str,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> list[Record]:
        self.queries.append((query, tuple(tuple(row) for row in args), timeout))
        return self.rows

    async def prepare(
        self,
        query: str,
        *,
        name: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        del name, timeout
        self.queries.append((query, (), None))
        return FakePreparedStatement()


class FakePreparedStatement:
    def __init__(self) -> None:
        self.rows: list[Record] = list(_ROWS)
        self.calls: list[tuple[str, tuple[Any, ...], float | None]] = []

    async def fetch(self, *args: Any, timeout: float | None = None) -> list[Record]:
        self.calls.append(("fetch", args, timeout))
        return self.rows

    async def fetchval(self, *args: Any, column: int = 0, timeout: float | None = None) -> Any:
        del column
        self.calls.append(("fetchval", args, timeout))
        return 42

    async def fetchrow(self, *args: Any, timeout: float | None = None) -> Record | None:
        self.calls.append(("fetchrow", args, timeout))
        return self.rows[0]

    async def fetchmany(
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> list[Record]:
        self.calls.append(("fetchmany", tuple(tuple(row) for row in args), timeout))
        return self.rows

    async def executemany(
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> None:
        self.calls.append(("executemany", tuple(tuple(row) for row in args), timeout))

    async def explain(self, *args: Any, analyze: bool = False) -> list[Record]:
        del analyze
        self.calls.append(("explain", args, None))
        return self.rows


@pytest.fixture
def fake_connection() -> FakeConnection:
    return FakeConnection()


@pytest.fixture
def connection(fake_connection: FakeConnection) -> Connection:
    return Connection(cast(Any, fake_connection))


@pytest.fixture
def fake_statement() -> FakePreparedStatement:
    return FakePreparedStatement()


@pytest.fixture
def statement(fake_statement: FakePreparedStatement) -> PreparedStatement:
    return PreparedStatement(cast(Any, fake_statement))


async def test_fetch_with_model(fake_connection: FakeConnection, connection: Connection) -> None:
    result = await connection.fetch(_QUERY, model=UserModel)

    assert result == [UserModel(id=1, name="alice"), UserModel(id=2, name="bob")]
    sql, params, timeout = fake_connection.queries[0]
    assert "users.id = $1::INTEGER" in sql
    assert params == (1,)
    assert timeout is None


async def test_fetch_with_callable(connection: Connection) -> None:
    result = await connection.fetch(_QUERY, model=lambda row: row["id"])

    assert result == [1, 2]


async def test_fetch_without_model(fake_connection: FakeConnection, connection: Connection) -> None:
    result = await connection.fetch(_QUERY)

    assert result == fake_connection.rows


async def test_fetch_val_with_model(fake_connection: FakeConnection, connection: Connection) -> None:
    result = await connection.fetch_val(_QUERY, model=lambda value: value * 2)

    assert result == 84
    assert fake_connection.queries[0][1] == (1,)


async def test_fetch_val_without_model(fake_connection: FakeConnection, connection: Connection) -> None:
    result = await connection.fetch_val(_QUERY)

    assert result == fake_connection.value


async def test_fetch_val_none_skips_model(fake_connection: FakeConnection, connection: Connection) -> None:
    fake_connection.value = None

    result = await connection.fetch_val(_QUERY, model=lambda value: value * 2)

    assert result is None


async def test_fetch_row_with_model(connection: Connection) -> None:
    result = await connection.fetch_row(_QUERY, model=UserModel)

    assert result == UserModel(id=1, name="alice")


async def test_fetch_many_with_model(fake_connection: FakeConnection, connection: Connection) -> None:
    result = await connection.fetch_many(_QUERY, [(1,), (2,)], model=UserModel)

    assert result == [UserModel(id=1, name="alice"), UserModel(id=2, name="bob")]
    assert fake_connection.queries[0][1] == ((1,), (2,))


async def test_prepare_collects_parameter_names(fake_connection: FakeConnection, connection: Connection) -> None:
    statement = await connection.prepare(select(_USERS).where(_USERS.c.id == bindparam("id", type_=Integer)))

    assert statement.parameter_names == ("id",)
    assert statement.bind_args({"id": 1}) == (1,)
    assert fake_connection.queries[0][0].endswith("WHERE users.id = $1::INTEGER")


def test_prepared_statement_parameter_names() -> None:
    statement = PreparedStatement(cast(Any, FakePreparedStatement()), ("id", "name"))

    assert statement.parameter_names == ("id", "name")
    assert statement.bind_args({"name": "alice", "id": 1}) == (1, "alice")
    assert statement.bind_many_args(
        [
            {"id": 1, "name": "alice"},
            {"id": 2, "name": "bob"},
        ]
    ) == [(1, "alice"), (2, "bob")]

    with pytest.raises(KeyError, match="name"):
        statement.bind_args({"id": 1})


async def test_prepared_statement_methods(fake_statement: FakePreparedStatement, statement: PreparedStatement) -> None:
    assert await statement.fetch((1,), model=UserModel) == [UserModel(id=1, name="alice"), UserModel(id=2, name="bob")]
    assert await statement.fetch_val((1,), model=lambda value: value + 1) == 43
    assert await statement.fetch_row((1,), model=UserModel) == UserModel(id=1, name="alice")
    assert await statement.fetch_many(((1,), (2,)), model=UserModel) == [
        UserModel(id=1, name="alice"),
        UserModel(id=2, name="bob"),
    ]
    assert await statement.execute_many(((1,), (2,))) is None
    assert await statement.explain((1,), analyze=True) == fake_statement.rows
