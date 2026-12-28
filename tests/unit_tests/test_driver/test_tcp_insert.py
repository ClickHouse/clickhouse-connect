import asyncio

import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver._backend.models import QueryRuntime
from clickhouse_connect.driver._backend.tcp_async import TcpAsyncBackend
from clickhouse_connect.driver._backend.tcp_sync import TcpSyncBackend
from clickhouse_connect.driver._backend.tcpinsert import check_geometry_insert, insert_statement, validate_insert_schema
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.exceptions import NotSupportedError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext


def test_insert_statement_quotes_columns():
    context = InsertContext("`db.with.dot`.`events`", ["user id", "has`tick", '"already quoted"'], [get_from_name("UInt64")] * 3)
    statement = insert_statement(context)
    assert statement == 'INSERT INTO `db.with.dot`.`events` (`user id`, `has\\`tick`, "already quoted") FORMAT Native'


@pytest.mark.parametrize(
    ("names", "server_names", "error"),
    [
        (["a", "b"], ["b", "a"], None),
        (["a", "b"], ["a"], "missing.*b"),
        (["a"], ["a", "b"], "unexpected.*b"),
        (["a", "b"], ["a", "c"], "missing.*b.*unexpected.*c"),
        (["a", "a"], ["a"], r"duplicate columns in context \['a'\]"),
        (["a"], ["a", "a"], r"duplicate columns in server schema \['a'\]"),
    ],
)
def test_validate_insert_schema(names, server_names, error):
    context = InsertContext("events", names, [get_from_name("UInt64")] * len(names))
    schema = [(name, "String") for name in server_names]
    if error is None:
        validate_insert_schema(context, schema)
    else:
        with pytest.raises(ProgrammingError, match=error):
            validate_insert_schema(context, schema)


@pytest.mark.parametrize(
    "type_name",
    ["Geometry", "Array(Geometry)", "Tuple(Geometry, UInt8)", "Map(String, Geometry)"],
)
def test_check_geometry_insert_ch_27_1(type_name):
    context = InsertContext("geo", ["g"], [get_from_name(type_name)])
    check_geometry_insert(context, geometry_collection=False)
    # A stale flag from an earlier 27.1+ client must not reject an insert on a 26.12 TCP client.
    context._has_geometry_collection = True
    check_geometry_insert(context, geometry_collection=False)
    with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
        check_geometry_insert(context, geometry_collection=True)


def test_check_geometry_insert_allows_non_geometry_on_ch_27_1():
    context = InsertContext("points", ["p"], [get_from_name("Point")])
    check_geometry_insert(context, geometry_collection=True)


@pytest.mark.parametrize("client_cls", [TcpClient, TcpAsyncClient])
@pytest.mark.parametrize("geometry_collection", [False, True])
def test_tcp_client_prepare_insert_context_geometry_ch_27_1(client_cls, geometry_collection):
    client = client_cls.__new__(client_cls)
    client.protocol_version = 54460
    client._geometry_collection = geometry_collection
    context = InsertContext("geo", ["g"], [get_from_name("Geometry")])
    if geometry_collection:
        with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
            client._prepare_insert_context(context)
    else:
        client._prepare_insert_context(context)
        assert context.protocol_revision == 54460


@pytest.mark.parametrize("client_cls", [TcpClient, TcpAsyncClient])
def test_tcp_client_insert_context_reusable_after_geometry_rejection(client_cls):
    client = client_cls.__new__(client_cls)
    client.protocol_version = 54460
    client._geometry_collection = True
    client._legacy_variant_names = False
    context = InsertContext("geo", ["g"], [get_from_name("Geometry")])

    def do_insert():
        if client_cls is TcpAsyncClient:
            return asyncio.run(client.insert(data=[(None,)], context=context))
        return client.insert(data=[(None,)], context=context)

    with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
        do_insert()
    assert context.empty
    assert context.data is None

    # A later reuse must not fail with ProgrammingError from stale context.data.
    with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
        do_insert()
    assert context.empty
    assert context.data is None


def test_tcp_sync_backend_rejects_geometry_on_ch_27_1_before_io():
    backend = TcpSyncBackend.__new__(TcpSyncBackend)
    backend._geometry_collection = True
    backend._connection = None
    backend._active = None
    context = InsertContext("geo", ["g"], [get_from_name("Geometry")], data=[(None,)])
    with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
        backend.execute_data_insert(context, QueryRuntime(), iter([b"block"]), lambda: pytest.fail("Unexpected retry"))
    assert context.empty
    assert context.data is None
    assert backend._connection is None
    assert backend._active is None


def test_tcp_async_backend_rejects_geometry_on_ch_27_1_before_io():
    backend = TcpAsyncBackend.__new__(TcpAsyncBackend)
    backend._geometry_collection = True
    backend._connection = None
    backend._active = None
    context = InsertContext("geo", ["g"], [get_from_name("Geometry")], data=[(None,)])

    async def body():
        yield b"block"

    async def run():
        with pytest.raises(NotSupportedError, match="ClickHouse 27.1"):
            await backend.execute_data_insert(context, QueryRuntime(), body(), None)

    asyncio.run(run())
    assert context.empty
    assert context.data is None
    assert backend._connection is None
    assert backend._active is None
