from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, overload

from asyncpg import Record
from asyncpg.prepared_stmt import PreparedStatement as AsyncpgPreparedStatement
from pydantic import BaseModel

from everbase._internal.deserialize import deserialize_records, deserialize_row, deserialize_value


class PreparedStatement:
    def __init__(
        self,
        prepared_statement: AsyncpgPreparedStatement,
        parameter_names: tuple[str, ...] = (),
    ) -> None:
        self._prepared_statement: AsyncpgPreparedStatement = prepared_statement
        self._parameter_names: tuple[str, ...] = parameter_names

    @property
    def raw(self) -> AsyncpgPreparedStatement:
        return self._prepared_statement

    @property
    def parameter_names(self) -> tuple[str, ...]:
        """Bind parameter names in the order of the $1..$N placeholders."""
        return self._parameter_names

    def bind_args(self, values: Mapping[str, Any]) -> tuple[Any, ...]:
        """Convert named values to positional arguments in placeholder order."""
        missing = [name for name in self._parameter_names if name not in values]

        if missing:
            raise KeyError(f"Missing bind parameters: {', '.join(missing)}")

        return tuple(values[name] for name in self._parameter_names)

    def bind_many_args(self, rows: Iterable[Mapping[str, Any]]) -> list[tuple[Any, ...]]:
        """Convert named batches to positional arguments in placeholder order."""
        return [self.bind_args(row) for row in rows]

    async def explain(
        self,
        args: Sequence[Any],
        *,
        analyze: bool = False,
    ) -> list[Record]:
        return await self._prepared_statement.explain(*args, analyze=analyze)

    @overload
    async def fetch(
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> list[Record]: ...

    @overload
    async def fetch[T: BaseModel](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> list[T]: ...

    @overload
    async def fetch[Result](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> list[Result]: ...

    async def fetch[T: BaseModel, Result](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> list[Record] | list[T] | list[Result]:
        records = await self._prepared_statement.fetch(*args, timeout=timeout)
        return deserialize_records(records, model)

    @overload
    async def fetch_val(
        self,
        args: Sequence[Any],
        *,
        column: int = 0,
        timeout: float | None = None,
        model: None = None,
    ) -> Any: ...

    @overload
    async def fetch_val[Result](
        self,
        args: Sequence[Any],
        *,
        column: int = 0,
        timeout: float | None = None,
        model: Callable[[Any], Result],
    ) -> Result: ...

    async def fetch_val(
        self,
        args: Sequence[Any],
        *,
        column: int = 0,
        timeout: float | None = None,
        model: Any = None,
    ) -> Any:
        value = await self._prepared_statement.fetchval(*args, column=column, timeout=timeout)
        return deserialize_value(value, model)

    @overload
    async def fetch_row(
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> Record | None: ...

    @overload
    async def fetch_row[T: BaseModel](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> T | None: ...

    @overload
    async def fetch_row[Result](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> Result | None: ...

    async def fetch_row[T: BaseModel, Result](
        self,
        args: Sequence[Any],
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> Record | T | Result | None:
        record = await self._prepared_statement.fetchrow(*args, timeout=timeout)
        return deserialize_row(record, model)

    @overload
    async def fetch_many(
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: None = None,
    ) -> list[Record]: ...

    @overload
    async def fetch_many[T: BaseModel](
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: type[T],
    ) -> list[T]: ...

    @overload
    async def fetch_many[Result](
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: Callable[[Record], Result],
    ) -> list[Result]: ...

    async def fetch_many[T: BaseModel, Result](
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
        model: Any = None,
    ) -> list[Record] | list[T] | list[Result]:
        records = await self._prepared_statement.fetchmany(args, timeout=timeout)
        return deserialize_records(records, model)

    async def execute_many(
        self,
        args: Iterable[Sequence[Any]],
        *,
        timeout: float | None = None,
    ) -> None:
        await self._prepared_statement.executemany(args, timeout=timeout)
