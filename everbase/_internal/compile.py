from typing import Any

from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.sql.elements import DQLDMLClauseElement

_DIALECT = asyncpg.dialect()


def compile_query(query: DQLDMLClauseElement) -> tuple[str, tuple[Any, ...]]:
    query_compiled = query.compile(dialect=_DIALECT, compile_kwargs={"render_postcompile": True})
    params = tuple(query_compiled.params[name] for name in query_compiled.positiontup or ())
    return query_compiled.string, params


def compile_sql(query: DQLDMLClauseElement) -> str:
    return query.compile(dialect=_DIALECT, compile_kwargs={"render_postcompile": True}).string
