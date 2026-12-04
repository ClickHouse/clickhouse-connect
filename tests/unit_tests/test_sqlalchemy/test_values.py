from datetime import datetime

import pytest
import sqlalchemy as db
from sqlalchemy import DateTime as SqlaDateTime
from sqlalchemy.sql.selectable import Values

from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import DateTime
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect

SA_2 = db.__version__ >= "2"
HAS_VALUES_CTE = hasattr(Values, "cte")

dialect = ClickHouseDialect()


def compile_query(stmt):
    return str(stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))


def test_values_renders_clickhouse_table_function_syntax():
    values_clause = db.values(
        db.column("id", db.Integer),
        db.column("name", db.String),
        name="v",
    ).data([(13, "user_1"), (29, "user_2")])

    sql = compile_query(db.select(values_clause))

    assert "FROM VALUES('id Int32, name String', (13, 'user_1'), (29, 'user_2')) AS `v`" in sql
    assert "FROM (VALUES" not in sql
    assert "AS `v` (`id`, `name`)" not in sql


def test_values_escapes_structure_literal_for_clickhouse_type_names():
    values_clause = db.values(
        db.column("ts", DateTime("UTC")),
        name="v",
    ).data([("2024-01-02 03:04:05",)])

    sql = compile_query(db.select(values_clause))

    assert "VALUES('ts DateTime(''UTC'')', ('2024-01-02 03:04:05')) AS `v`" in sql


@pytest.mark.skipif(not SA_2, reason="SA 1.4 lacks literal datetime rendering for this type")
def test_values_maps_generic_sqla_datetime_type():
    values_clause = db.values(
        db.column("ts", SqlaDateTime()),
        name="v",
    ).data([(datetime(2024, 1, 2, 3, 4, 5),)])

    sql = compile_query(db.select(values_clause))

    assert "VALUES('ts DateTime', ('2024-01-02 03:04:05')) AS `v`" in sql


@pytest.mark.skipif(not HAS_VALUES_CTE, reason="SQLAlchemy Values.cte() is unavailable")
def test_values_cte_wraps_table_function_in_select():
    values_clause = (
        db.values(
            db.column("id", db.Integer),
            name="v",
        )
        .data([(17,), (29,)])
        .cte("input_rows")
    )

    sql = compile_query(db.select(values_clause.c.id).select_from(values_clause))

    assert "WITH `input_rows`(`id`) AS" in sql
    assert "(SELECT * FROM VALUES('id Int32', (17), (29)))" in sql


@pytest.mark.parametrize(
    "column_name, structure",
    [
        ("test id", "`test id` Int32"),
        ("a,b", "`a,b` Int32"),
        ("f(x)", "`f(x)` Int32"),
        ("\u00e9", "`\u00e9` Int32"),
        ("a`b", "`a\\\\`b` Int32"),
        ("1st", "`1st` Int32"),
        ("id", "id Int32"),
        ("_id2", "_id2 Int32"),
    ],
)
def test_values_back_quotes_column_names_that_need_it(column_name, structure):
    values_clause = db.values(db.column(column_name, db.Integer), name="v").data([(42,)])

    sql = compile_query(db.select(values_clause))

    assert f"FROM VALUES('{structure}', (42)) AS `v`" in sql
