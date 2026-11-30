from typing import Any

from sqlalchemy.dialects.postgresql import asyncpg
from sqlalchemy.sql.elements import DQLDMLClauseElement

_DIALECT = asyncpg.dialect()


def _compile(query: DQLDMLClauseElement):
    return query.compile(dialect=_DIALECT, compile_kwargs={"render_postcompile": True})


def compile_query(query: DQLDMLClauseElement) -> tuple[str, tuple[Any, ...]]:
    query_compiled = _compile(query)
    params = tuple(query_compiled.params[name] for name in query_compiled.positiontup or ())
    return query_compiled.string, params


def compile_sql(query: DQLDMLClauseElement) -> str:
    return _compile(query).string


def compile_sql_with_names(query: DQLDMLClauseElement) -> tuple[str, tuple[str, ...]]:
    query_compiled = _compile(query)
    return query_compiled.string, tuple(query_compiled.positiontup or ())
