from sqlalchemy import Column, Integer, MetaData, Table, Text, select, update

from everbase import compile_query, compile_sql


def make_table() -> Table:
    metadata = MetaData()

    return Table(
        "users",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", Text, nullable=False),
    )


def test_select_expands_in_parameters() -> None:
    table = make_table()

    sql, params = compile_query(select(table.c.id).where(table.c.id.in_((1, 2, 3))))

    assert "IN ($1::INTEGER, $2::INTEGER, $3::INTEGER)" in sql
    assert params == (1, 2, 3)


def test_update_preserves_parameter_order() -> None:
    table = make_table()

    sql, params = compile_query(update(table).where(table.c.id == 7).values(name="x"))

    assert "UPDATE users SET name=$1::VARCHAR WHERE users.id = $2::INTEGER" in sql
    assert params == ("x", 7)


def test_query_without_parameters() -> None:
    table = make_table()

    sql, params = compile_query(select(table.c.id))

    assert "$" not in sql
    assert params == ()


def test_compile_sql_keeps_placeholders() -> None:
    table = make_table()

    sql = compile_sql(select(table.c.id).where(table.c.id == 1))

    assert "users.id = $1::INTEGER" in sql
