import uuid

import pytest
import sqlalchemy as sa

from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import UInt32
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import MergeTree
from tests.integration_tests.test_sqlalchemy.test_skip_indexes import _diff, run_sqlalchemy  # noqa: F401

pytestmark = pytest.mark.local_only


def test_get_view_definition_server_side_params(run_sqlalchemy):  # noqa: F811
    name = f"cc_view_definition_{uuid.uuid4().hex}"

    def check(connection):
        connection.exec_driver_sql(f"CREATE VIEW {name} AS SELECT 13 AS value")
        try:
            assert sa.inspect(connection).get_view_definition(name) == "SELECT 13 AS value"
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name}")

    run_sqlalchemy(check, server_side_params=True)


def test_autogenerate_merge_tree_settings_server_side_params(run_sqlalchemy, test_db):  # noqa: F811
    name = f"cc_merge_tree_settings_{uuid.uuid4().hex}"

    def check(connection):
        default_timeout = connection.exec_driver_sql(
            "SELECT value FROM system.merge_tree_settings WHERE name = 'merge_with_ttl_timeout'"
        ).scalar()
        connection.exec_driver_sql(f"CREATE TABLE {name} (value UInt32) ENGINE MergeTree ORDER BY value")
        try:
            metadata = sa.MetaData(schema=test_db)
            sa.Table(
                name,
                metadata,
                sa.Column("value", UInt32),
                MergeTree(order_by="value", settings={"merge_with_ttl_timeout": int(default_timeout)}),
            )
            assert _diff(connection, metadata, name).upgrade_ops.is_empty()
        finally:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {name}")

    run_sqlalchemy(check, server_side_params=True)
