from typing import TYPE_CHECKING, Any, assert_type

from asyncpg import Record
from asyncpg.pool import Pool, PoolConnectionProxy
from asyncpg.prepared_stmt import PreparedStatement as AsyncpgPreparedStatement
from asyncpg.transaction import Transaction
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Text, select

from everbase import Connection, Database, PreparedStatement, compile_query, compile_sql

if TYPE_CHECKING:

    class UserModel(BaseModel):
        id: int
        name: str

    table = Table("t", MetaData(), Column("id", Integer), Column("name", Text))
    query = select(table)
    args = [(1,), (2,)]

    def name_of(record: Record) -> str:
        return str(record["name"])

    def double(value: Any) -> int:
        return int(value) * 2

    async def check_connection(connection: Connection) -> None:
        assert_type(await connection.fetch(query), list[Record])
        assert_type(await connection.fetch(query, model=UserModel), list[UserModel])
        assert_type(await connection.fetch(query, model=name_of), list[str])

        assert_type(await connection.fetch_val(query), Any)
        assert_type(await connection.fetch_val(query, model=double), int)

        assert_type(await connection.fetch_row(query), Record | None)
        assert_type(await connection.fetch_row(query, model=UserModel), UserModel | None)
        assert_type(await connection.fetch_row(query, model=name_of), str | None)

        assert_type(await connection.fetch_many(query, args), list[Record])
        assert_type(await connection.fetch_many(query, args, model=UserModel), list[UserModel])
        assert_type(await connection.fetch_many(query, args, model=name_of), list[str])

        assert_type(await connection.execute(query), str)
        assert_type(await connection.execute_many(query, args), None)

        statement = await connection.prepare(query)
        assert_type(statement, PreparedStatement)
        assert_type(statement.parameter_names, tuple[str, ...])
        assert_type(statement.bind_args({"id": 1}), tuple[Any, ...])
        assert_type(statement.bind_many_args([{"id": 1}]), list[tuple[Any, ...]])
        assert_type(await statement.fetch((1,)), list[Record])
        assert_type(await statement.fetch((1,), model=UserModel), list[UserModel])
        assert_type(await statement.fetch_val((1,)), Any)
        assert_type(await statement.fetch_val((1,), model=double), int)
        assert_type(await statement.fetch_row((1,), model=UserModel), UserModel | None)
        assert_type(await statement.fetch_many(args, model=UserModel), list[UserModel])
        assert_type(await statement.execute_many(args), None)
        assert_type(await statement.explain((1,)), list[Record])

        assert_type(connection.raw, PoolConnectionProxy[Record])
        assert_type(statement.raw, AsyncpgPreparedStatement[Record])
        assert_type(connection.transaction(), Transaction)

    async def check_database(database: Database) -> None:
        async with database.acquire() as connection:
            assert_type(connection, Connection)

        async with database:
            assert_type(database.pool, Pool[Record])

        await database.connect()
        assert_type(database.pool, Pool[Record])
        await database.close()

    assert_type(compile_query(query), tuple[str, tuple[Any, ...]])
    assert_type(compile_sql(query), str)
