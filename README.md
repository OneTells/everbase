# everbase

A thin bridge between SQLAlchemy query construction and [asyncpg](https://github.com/MagicStack/asyncpg).

It builds SQL with SQLAlchemy, executes it through an asyncpg pool, and can map rows to Pydantic models or
callables. Declarative mappings are used only to define tables and queries; there is no ORM session or SQLAlchemy
async engine involved.

## Requirements

- Python 3.12+
- PostgreSQL
- `asyncpg`, `SQLAlchemy` 2.x, `pydantic` 2.x

## Usage

The connection lifecycle is explicit:

```python
import os

from pydantic import BaseModel
from sqlalchemy import Integer, String, insert, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from everbase import Database


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)


class UserModel(BaseModel):
    id: int
    name: str


async def main() -> None:
    async with Database(os.environ["DATABASE_URL"]) as database:
        async with database.acquire() as connection:
            async with connection.transaction():
                await connection.execute(insert(User).values(name="alice"))

                user = await connection.fetch_row(
                    select(User).where(User.id == 1),
                    model=UserModel,
                )
                print(user)
```

`Database` only manages the pool. Queries are always executed through an acquired `Connection`, so transactions and
multi-statement operations share the same physical connection.

## Models

The `model` argument accepts:

- a Pydantic model class: `model=UserModel`
- a callable that receives an asyncpg `Record`: `model=lambda row: row["id"]`

`fetch`, `fetch_row`, `fetch_many`, and `fetch_val` support this. The same API is available on prepared statements.

## Prepared statements

```python
from sqlalchemy import bindparam, select


async def find_user(database: Database, user_id: int) -> UserModel | None:
    async with database.acquire() as connection:
        statement = await connection.prepare(
            select(User).where(User.id == bindparam("id"))
        )
        return await statement.fetch_row(
            statement.bind_args({"id": user_id}),
            model=UserModel,
        )
```

Prepared statements are bound to the connection that created them.

`statement.parameter_names` returns bind names in `$1...$N` order. Use `bind_args()` for one row and
`bind_many_args()` for batches to convert mappings into the positional arguments expected by asyncpg.
For a variable-length `IN` list, use `= ANY($1)` with an array parameter instead of an expanding bind parameter.

## Low-level access

Use `database.pool` to get the underlying asyncpg pool while the database is connected. Prefer `Database.close()`
rather than closing the pool directly.

Use `connection.raw` to get the underlying asyncpg connection, and `statement.raw` for the underlying prepared
statement. This is useful for operations that everbase does not wrap.

## Development

```bash
ruff check everbase tests
ruff format --check everbase tests
basedpyright
ty check everbase tests
pytest
```

`tests/test_integration.py` creates a temporary database, runs the full API and drops it. It requires `DATABASE_URL` and a user with `CREATEDB`; otherwise it is skipped.
`tests/typecheck.py` contains `assert_type` checks for the public API and is verified by `basedpyright` and `ty`.
