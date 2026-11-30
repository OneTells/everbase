import os
import uuid

import asyncpg
import pytest
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Text, bindparam, func, insert, select, text
from sqlalchemy.engine import make_url

from everbase import Database, compile_query, compile_sql

DATABASE_URL = os.getenv("DATABASE_URL")

pytestmark = pytest.mark.skipif(
    DATABASE_URL is None,
    reason="DATABASE_URL is not set",
)


class UserModel(BaseModel):
    id: int
    name: str


async def _run_full_api(database_url: str) -> None:
    table_name = "users"
    metadata = MetaData()
    users = Table(
        table_name,
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", Text, nullable=False),
    )

    async with Database(database_url) as database:  # noqa: SIM117
        async with database.acquire() as connection:
            try:
                status = await connection.execute(text(f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"))
                assert "CREATE" in status

                status = await connection.execute(insert(users).values(id=1, name="alice"))
                assert "INSERT" in status
                assert await connection.execute_many(insert(users), [(2, "bob"), (3, "carol")]) is None

                users_list = await connection.fetch(select(users).order_by(users.c.id), model=UserModel)
                assert users_list == [
                    UserModel(id=1, name="alice"),
                    UserModel(id=2, name="bob"),
                    UserModel(id=3, name="carol"),
                ]

                records = await connection.fetch(select(users.c.id).order_by(users.c.id))
                assert [record["id"] for record in records] == [1, 2, 3]

                names = await connection.fetch(
                    select(users.c.name).order_by(users.c.id),
                    model=lambda row: row["name"],
                )
                assert names == ["alice", "bob", "carol"]

                count = await connection.fetch_val(select(func.count()).select_from(users))
                assert count == 3

                name = await connection.fetch_val(
                    select(users.c.name).where(users.c.id == 1),
                    column=0,
                    model=lambda value: str(value).upper(),
                )
                assert name == "ALICE"

                row = await connection.fetch_row(select(users).where(users.c.id == 1), model=UserModel)
                assert row == UserModel(id=1, name="alice")
                assert await connection.fetch_row(select(users).where(users.c.id == 999)) is None

                many = await connection.fetch_many(
                    select(users).where(users.c.id == bindparam("id", type_=Integer)),
                    [(1,), (3,)],
                    model=UserModel,
                )
                assert many == [UserModel(id=1, name="alice"), UserModel(id=3, name="carol")]

                prepared = await connection.prepare(select(users).where(users.c.id == bindparam("id", type_=Integer)))
                assert prepared.parameter_names == ("id",)
                assert await prepared.fetch(prepared.bind_args({"id": 1}), model=UserModel) == [UserModel(id=1, name="alice")]
                assert await prepared.fetch_val(prepared.bind_args({"id": 1}), column=1) == "alice"
                assert await prepared.fetch_row(prepared.bind_args({"id": 2}), model=UserModel) == UserModel(id=2, name="bob")
                assert await prepared.fetch_row(prepared.bind_args({"id": 999}), model=UserModel) is None
                assert await prepared.fetch_many(
                    prepared.bind_many_args([{"id": 1}, {"id": 2}]),
                    model=UserModel,
                ) == [
                    UserModel(id=1, name="alice"),
                    UserModel(id=2, name="bob"),
                ]
                assert await prepared.explain(prepared.bind_args({"id": 1}), analyze=True)

                insert_statement = await connection.prepare(insert(users))
                assert insert_statement.parameter_names == ("id", "name")
                await insert_statement.execute_many(
                    insert_statement.bind_many_args(
                        [
                            {"id": 4, "name": "dave"},
                            {"id": 5, "name": "eve"},
                        ]
                    )
                )
                assert await connection.fetch_val(select(func.count()).select_from(users)) == 5

                async with connection.transaction():
                    await connection.execute(insert(users).values(id=6, name="frank"))

                with pytest.raises(RuntimeError, match="rollback"):
                    async with connection.transaction():
                        await connection.execute(insert(users).values(id=7, name="grace"))
                        raise RuntimeError("rollback")

                assert await connection.fetch_val(select(func.count()).select_from(users)) == 6
                assert await connection.raw.fetchval("SELECT 1") == 1
                assert await prepared.raw.fetchval(1) == 1
                assert insert_statement.raw is not None

                query = select(users).where(users.c.id == 1)
                sql, params = compile_query(query)
                assert "SELECT" in sql
                assert params == (1,)
                assert "SELECT" in compile_sql(query)
            finally:
                await connection.execute(text(f"DROP TABLE IF EXISTS {table_name}"))


async def test_full_api() -> None:
    assert DATABASE_URL is not None

    database_name = f"everbase_test_{uuid.uuid4().hex}"
    admin = await asyncpg.connect(DATABASE_URL)

    try:
        try:
            await admin.execute(f'CREATE DATABASE "{database_name}"')
        except asyncpg.exceptions.InsufficientPrivilegeError as error:
            pytest.skip(f"DATABASE_URL user cannot create databases: {error}")

        test_url = make_url(DATABASE_URL).set(database=database_name).render_as_string(hide_password=False)
        await _run_full_api(test_url)
    finally:
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{database_name}"')
        finally:
            await admin.close()
