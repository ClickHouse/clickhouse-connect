import uuid
from contextlib import ExitStack

import pytest
import sqlalchemy as sa

from clickhouse_connect.cc_sqlalchemy import ClickHouseProjection
from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import UInt32
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import MergeTree
from tests.integration_tests.test_sqlalchemy.test_skip_indexes import _diff, _metadata, run_sqlalchemy  # noqa: F401

pytestmark = pytest.mark.local_only


@pytest.fixture
def run_with_query_limit(run_sqlalchemy):  # noqa: F811
    def run(check):
        def workflow(connection):
            check(connection)
            assert connection.exec_driver_sql("SELECT number FROM numbers(3)").scalars().all() == [0, 1]

        run_sqlalchemy(workflow, connect_args={"query_limit": 2})

    return run


@pytest.fixture
def catalog_prefix():
    return f"cc_reflection_limit_{uuid.uuid4().hex}"


def test_insert_from_select_preserves_rows_with_query_limit(run_sqlalchemy):  # noqa: F811
    table_name = f"cc_insert_select_limit_{uuid.uuid4().hex}"
    table = sa.table(table_name, sa.column("value", UInt32()))

    def check(connection):
        connection.exec_driver_sql(f"CREATE TABLE {table_name} (value UInt32) ENGINE Memory")
        try:
            source = sa.select(sa.column("number")).select_from(sa.text("numbers(5)"))
            connection.execute(table.insert().from_select(["value"], source))
            assert connection.exec_driver_sql(f"SELECT count() FROM {table_name}").scalar() == 5
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {table_name}")

    run_sqlalchemy(check, connect_args={"query_limit": 1})


@pytest.mark.parametrize(
    ("kind", "definition", "method"),
    [
        pytest.param("VIEW", "AS SELECT 13 AS value", "get_view_names", id="views"),
        pytest.param(
            "MATERIALIZED VIEW",
            "ENGINE Memory AS SELECT 13 AS value",
            "get_materialized_view_names",
            id="materialized_views",
        ),
        pytest.param("FUNCTION", "AS value -> value + 13", "get_clickhouse_function_names", id="functions"),
    ],
)
def test_catalog_name_reflection_ignores_query_limit(run_with_query_limit, catalog_prefix, kind, definition, method):
    names = [f"{catalog_prefix}_{index}" for index in range(3)]

    def check(connection):
        with ExitStack() as cleanup:
            for name in names:
                connection.exec_driver_sql(f"CREATE {kind} {name} {definition}")
                cleanup.callback(connection.exec_driver_sql, f"DROP {kind.removeprefix('MATERIALIZED ')} IF EXISTS {name}")
            assert set(names) <= set(getattr(sa.inspect(connection), method)())

    run_with_query_limit(check)


@pytest.mark.parametrize(
    ("clause", "method"),
    [
        pytest.param("INDEX {name} value TYPE minmax GRANULARITY 1", "get_clickhouse_indexes", id="indexes"),
        pytest.param("PROJECTION {name} (SELECT value ORDER BY value)", "get_clickhouse_projections", id="projections"),
    ],
)
def test_catalog_table_objects_ignore_query_limit(run_with_query_limit, catalog_prefix, clause, method):
    names = [f"{catalog_prefix}_{index}" for index in range(3)]
    definitions = ", ".join(clause.format(name=name) for name in names)

    def check(connection):
        connection.exec_driver_sql(f"CREATE TABLE {catalog_prefix} (value UInt32, {definitions}) ENGINE MergeTree ORDER BY value")
        try:
            assert {item.name for item in getattr(sa.inspect(connection), method)(catalog_prefix)} == set(names)
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {catalog_prefix}")

    run_with_query_limit(check)


def test_autogenerate_function_metadata_ignores_query_limit(run_with_query_limit, catalog_prefix, test_db):
    def check(connection):
        connection.exec_driver_sql(
            f"CREATE TABLE {catalog_prefix} (value UInt32, label String, ts DateTime, PROJECTION p "
            "(SELECT toYear(ts) AS year, substring(label, 1, 2) AS prefix, pow(value, 2) AS squared ORDER BY year)) "
            "ENGINE MergeTree ORDER BY value"
        )
        try:
            projection = ClickHouseProjection(
                "p", "SELECT YEAR(ts) AS year, SUBSTR(label, 1, 2) AS prefix, POWER(value, 2) AS squared ORDER BY year"
            )
            metadata = _metadata(catalog_prefix, test_db, projection)
            assert _diff(connection, metadata, catalog_prefix).upgrade_ops.is_empty()
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {catalog_prefix}")

    run_with_query_limit(check)


def test_autogenerate_merge_tree_defaults_ignore_query_limit(run_with_query_limit, catalog_prefix, test_db):
    def check(connection):
        connection.exec_driver_sql(f"CREATE TABLE {catalog_prefix} (value UInt32) ENGINE MergeTree ORDER BY value")
        try:
            rows = connection.exec_driver_sql(
                "SELECT name, value FROM system.merge_tree_settings "
                "WHERE name IN ('index_granularity', 'merge_with_ttl_timeout', 'merge_with_recompression_ttl_timeout') LIMIT 3"
            )
            settings = {row.name: int(row.value) for row in rows}
            assert len(settings) == 3
            metadata = sa.MetaData(schema=test_db)
            sa.Table(catalog_prefix, metadata, sa.Column("value", UInt32), MergeTree(order_by="value", settings=settings))
            assert _diff(connection, metadata, catalog_prefix).upgrade_ops.is_empty()
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {catalog_prefix}")

    run_with_query_limit(check)
