from __future__ import annotations

from collections.abc import AsyncGenerator, Generator, Iterator, Mapping, Sequence
from typing import Any

import numpy
import pandas
from alembic.operations import MigrateOperation
from sqlalchemy.engine import CursorResult
from sqlalchemy.engine.interfaces import DBAPIConnection, DBAPIModule
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from typing_extensions import assert_type

import clickhouse_connect
from clickhouse_connect.cc_sqlalchemy import alembic as ch_alembic
from clickhouse_connect.cc_sqlalchemy.alembic.operations import AddClickHouseIndexOp
from clickhouse_connect.cc_sqlalchemy.asyncio import ClickHouseAsyncDialect
from clickhouse_connect.dbapi.cursor import Cursor
from clickhouse_connect.driver import AsyncClient, Client, create_async_client, create_client
from clickhouse_connect.driver.query import QueryResult
from clickhouse_connect.driver.sqltokens import SqlToken, SqlTokenKind, scan_sql
from clickhouse_connect.driver.summary import QuerySummary


def entry_points() -> None:
    # Every name in clickhouse_connect.__all__ must stay importable and typed.
    assert_type(clickhouse_connect.__version__, str)
    assert_type(clickhouse_connect.driver_name, str)
    assert_type(clickhouse_connect.get_client(host="localhost"), Client)
    assert_type(create_client(host="localhost"), Client)
    assert_type(scan_sql("SELECT 13"), Iterator[SqlToken])
    assert_type(next(scan_sql("SELECT 13")).kind, SqlTokenKind)


def sync_query() -> None:
    client = clickhouse_connect.get_client(host="localhost", username="default", password="")
    result = client.query("SELECT number FROM system.numbers LIMIT 13")
    assert_type(result, QueryResult)
    assert_type(result.result_rows, Sequence[Sequence[Any]])
    assert_type(result.result_set, Sequence[Sequence[Any]])
    assert_type(result.named_results(), Generator[dict[Any, Any], None, None])

    assert_type(client.query_df("SELECT 13"), pandas.DataFrame)
    assert_type(client.query_np("SELECT 13"), numpy.ndarray)
    assert_type(client.ping(), bool)

    summary = client.insert("target", [[13], [79]], column_names=["value"])
    assert_type(summary, QuerySummary)
    client.close()


def context_manager() -> None:
    with clickhouse_connect.get_client(host="localhost") as client:
        assert_type(client, Client)
        client.command("SELECT 1")


def dbapi_cursor_client(cursor: Cursor) -> None:
    assert_type(cursor.client, Client)
    assert_type(cursor.client.command("SELECT 13"), str | int | Sequence[str] | QuerySummary)


async def async_query() -> None:
    client = await clickhouse_connect.get_async_client(host="localhost")
    assert_type(client, AsyncClient)
    assert_type(
        AsyncClient(
            interface="http",
            host="localhost",
            port=8123,
            connect_timeout=1.25,
            send_receive_timeout=2.5,
        ),
        AsyncClient,
    )
    assert_type(await create_async_client(host="localhost"), AsyncClient)
    assert_type(
        await create_async_client(host="localhost", connector_limit=None, connector_limit_per_host=None, keepalive_timeout=None),
        AsyncClient,
    )
    async with client:
        assert_type(await client.query("SELECT 13"), QueryResult)

        async def insert_blocks() -> AsyncGenerator[bytes, None]:
            yield b"13\n"

        assert_type(await client.raw_insert("t", ["v"], insert_blocks(), fmt="TSV"), QuerySummary)


def async_sqlalchemy_dialect(connection: DBAPIConnection) -> None:
    dialect = ClickHouseAsyncDialect()
    assert_type(dialect.import_dbapi(), DBAPIModule)
    assert_type(dialect.get_driver_connection(connection), AsyncClient)


async def async_sqlalchemy_connection() -> None:
    engine = create_async_engine("clickhousedb+async://user:password@localhost:8123/default")
    assert_type(engine, AsyncEngine)
    async with engine.connect() as connection:
        assert_type(connection, AsyncConnection)
        assert_type(await connection.exec_driver_sql("SELECT 13"), CursorResult[Any])
        raw_connection = await connection.get_raw_connection()
        client = ClickHouseAsyncDialect().get_driver_connection(raw_connection)
        assert_type(client, AsyncClient)
        assert_type(await client.command("SELECT 13"), str | int | Sequence[str] | QuerySummary)
        assert_type(await client.insert("events", [[13]], column_names=["value"]), QuerySummary)


def alembic_operation_inspection() -> None:
    operation: MigrateOperation = AddClickHouseIndexOp("events", "value_idx", "value", "minmax", granularity=1)
    if isinstance(operation, ch_alembic.AddClickHouseIndexOp):
        assert_type(operation.table_name, str)
        assert_type(operation.schema, str | None)
        assert_type(operation.expression, str)
        assert_type(operation.type_, str)
        assert_type(operation.granularity, int | None)
        assert_type(operation.clickhouse_settings, Mapping[str, Any] | None)
    grouped = ch_alembic.AddClickHouseIndexesOp("events", [ch_alembic.ClickHouseIndex("value_idx", "value", "minmax")])
    assert_type(grouped.indexes, tuple[ch_alembic.ClickHouseIndex, ...])
    projection = ch_alembic.DropClickHouseProjectionOp("events", "value_projection")
    assert_type(projection.existing_projection, ch_alembic.ClickHouseProjection | None)
    settings = ch_alembic.ModifyClickHouseTableSettingsOp("events", {"min_bytes_for_wide_part": 13})
    assert_type(settings.settings, Mapping[str, Any])
    assert_type(settings.existing_settings, Mapping[str, Any] | None)
    view = ch_alembic.CreateClickHouseViewOp("value_view", "SELECT 13", or_replace=True)
    assert_type(view.or_replace, bool)
    assert_type(view.select, str)
    function = ch_alembic.CreateClickHouseFunctionOp("value_function", "value -> value + 13")
    assert_type(function.expression, str)
