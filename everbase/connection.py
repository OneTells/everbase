from collections.abc import Callable, Iterable, Sequence
from typing import Any, Literal, overload

from asyncpg import Record
from asyncpg.pool import PoolConnectionProxy
from asyncpg.transaction import Transaction
from pydantic import BaseModel
from sqlalchemy.sql.elements import DQLDMLClauseElement as Query

from everbase._internal.compile import compile_query, compile_sql, compile_sql_with_names
from everbase._internal.deserialize import deserialize_records, deserialize_row, deserialize_value
from everbase.prepared import PreparedStatement

type IsolationLevel = Literal["read_committed", "read_uncommitted", "serializable", "repeatable_read"]


class Connection:
    def __init__(self, connection: PoolConnectionProxy) -> None:
        self._connection: PoolConnectionProxy = connection

    @property
    def raw(self) -> PoolConnectionProxy:
        return self._connection

    def transaction(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
        deferrable: bool = False,
    ) -> Transaction:
        return self._connection.transaction(isolation=isolation, readonly=readonly, deferrable=deferrable)

    async def execute(
        self,
        query: Query,
        *,
        timeout: float | None = None,
    ) -> str:
        query_str, params = compile_query(query)
        return await self._connection.execute(query_str, *params, timeout=timeout)

    async def execute_many(
        self,
        query: Query,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> None:
        query_str = compile_sql(query)
        await self._connection.executemany(query_str, args, timeout=timeout)

    async def prepare(
        self,
        query: Query,
        *,
        name: str | None = None,
        timeout: float | None = None,
    ) -> PreparedStatement:
        query_str, parameter_names = compile_sql_with_names(query)
        prepared_statement = await self._connection.prepare(query_str, name=name, timeout=timeout)
        return PreparedStatement(prepared_statement, parameter_names)

    @overload
    async def fetch(
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> list[Record]: ...

    @overload
    async def fetch[T: BaseModel](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> list[T]: ...

    @overload
    async def fetch[Result](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> list[Result]: ...

    async def fetch[T: BaseModel, Result](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> list[Record] | list[T] | list[Result]:
        query_str, params = compile_query(query)
        records = await self._connection.fetch(query_str, *params, timeout=timeout)
        return deserialize_records(records, model)

    @overload
    async def fetch_val(
        self,
        query: Query,
        *,
        column: int = 0,
        timeout: float | None = None,
        model: None = None,
    ) -> Any: ...

    @overload
    async def fetch_val[Result](
        self,
        query: Query,
        *,
        column: int = 0,
        timeout: float | None = None,
        model: Callable[[Any], Result],
    ) -> Result: ...

    async def fetch_val(
        self,
        query: Query,
        *,
        column: int = 0,
        timeout: float | None = None,
        model: Any = None,
    ) -> Any:
        query_str, params = compile_query(query)
        value = await self._connection.fetchval(query_str, *params, column=column, timeout=timeout)
        return deserialize_value(value, model)

    @overload
    async def fetch_row(
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> Record | None: ...

    @overload
    async def fetch_row[T: BaseModel](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> T | None: ...

    @overload
    async def fetch_row[Result](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> Result | None: ...

    async def fetch_row[T: BaseModel, Result](
        self,
        query: Query,
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> Record | T | Result | None:
        query_str, params = compile_query(query)
        record = await self._connection.fetchrow(query_str, *params, timeout=timeout)
        return deserialize_row(record, model)

    @overload
    async def fetch_many(
        self,
        query: Query,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> list[Record]: ...

    @overload
    async def fetch_many[T: BaseModel](
        self,
        query: Query,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> list[T]: ...

    @overload
    async def fetch_many[Result](
        self,
        query: Query,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> list[Result]: ...

    async def fetch_many[T: BaseModel, Result](
        self,
        query: Query,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> list[Record] | list[T] | list[Result]:
        query_str = compile_sql(query)
        records = await self._connection.fetchmany(query_str, args, timeout=timeout)
        return deserialize_records(records, model)
