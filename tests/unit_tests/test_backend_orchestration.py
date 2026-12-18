from __future__ import annotations

import operator
from collections.abc import Iterable
from contextlib import contextmanager
from datetime import timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from clickhouse_connect import common
from clickhouse_connect.datatypes.registry import _get_from_server_name, get_from_name
from clickhouse_connect.driver._backend.models import ClientConfig, ServerInfo
from clickhouse_connect.driver._backend.operations import CommandOp, Operation, QueryOp, RawQueryOp
from clickhouse_connect.driver._backend.orchestration import (
    InitializationResult,
    init_sequence,
    insert_context_sequence,
    run_async,
    run_sync,
)
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.constants import PROTOCOL_VERSION_WITH_LOW_CARD
from clickhouse_connect.driver.exceptions import OperationalError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.models import SettingDef
from clickhouse_connect.driver.query import QueryResult
from clickhouse_connect.driver.summary import QuerySummary
from clickhouse_connect.driver.types import Matrix
from tests.helpers import run_in_new_loop

PROTOCOL_RESPONSE = b"\x00" * 8 + b"\x01\x01\x05check"
VERSION_OP = CommandOp("SELECT version(), timezone()", use_database=False)
SETTINGS_OP = QueryOp("SELECT name, value, readonly FROM system.settings LIMIT 10000")
PROBE_OP = RawQueryOp(
    "SELECT 1 AS check",
    settings={"client_protocol_version": PROTOCOL_VERSION_WITH_LOW_CARD},
    fmt="Native",
)
INIT_OPERATIONS: list[Operation] = [VERSION_OP, SETTINGS_OP, PROBE_OP]


@contextmanager
def _common_setting(name: str, value: object):
    original = common.get_setting(name)
    common.set_setting(name, value)
    try:
        yield
    finally:
        common.set_setting(name, original)


class FakeSyncExecutor:
    """Scripted stand-in for the client's _execute_operation method."""

    def __init__(self, responses: Iterable[object]):
        self._responses = iter(responses)
        self.operations: list[Operation] = []

    def execute(self, operation: Operation) -> object:
        self.operations.append(operation)
        response = next(self._responses)
        if isinstance(response, Exception):
            raise response
        return response


class FakeAsyncExecutor:
    """Scripted stand-in for the async client's _execute_operation method."""

    def __init__(self, responses: Iterable[object]):
        self._responses = iter(responses)
        self.operations: list[Operation] = []

    async def execute(self, operation: Operation) -> object:
        self.operations.append(operation)
        response = next(self._responses)
        if isinstance(response, Exception):
            raise response
        return response


def _settings_result(rows: Matrix, *, typed: bool = False) -> QueryResult:
    columns = ("name", "value", "readonly", "type") if typed else ("name", "value", "readonly")
    result = QueryResult(rows, column_names=columns)
    result.close()
    return result


def _server_settings(*, writable: bool = True) -> QueryResult:
    readonly = 0 if writable else 1
    columns = (
        ("date_time_input_format", "cast_string_to_dynamic_use_inference", "max_threads"),
        ("basic", "0", "8"),
        (readonly, readonly, 0),
    )
    return QueryResult(block_gen=(block for block in (columns,)), column_names=("name", "value", "readonly"))


def _run_both(
    responses: Iterable[object], config: ClientConfig | None = None
) -> tuple[InitializationResult, FakeSyncExecutor, FakeAsyncExecutor]:
    script = tuple(responses)
    config = config or ClientConfig()
    sync_backend = FakeSyncExecutor(script)
    async_backend = FakeAsyncExecutor(script)

    sync_result = run_sync(init_sequence(config), sync_backend.execute)
    async_result = run_in_new_loop(run_async(init_sequence(config), async_backend.execute))

    assert sync_backend.operations == async_backend.operations
    assert sync_result == async_result
    return sync_result, sync_backend, async_backend


def test_sync_and_async_init_sequences_have_identical_operations_and_results():
    responses = [("25.8.12.129", "UTC"), _server_settings(), PROTOCOL_RESPONSE]
    config = ClientConfig(settings={"max_threads": 13}, timezone_policy="server")
    result, sync_backend, async_backend = _run_both(responses, config)

    assert sync_backend.operations == INIT_OPERATIONS
    assert async_backend.operations == INIT_OPERATIONS
    assert result.protocol_version == PROTOCOL_VERSION_WITH_LOW_CARD
    assert result.client_setting_writes == (
        ("date_time_input_format", "best_effort"),
        ("cast_string_to_dynamic_use_inference", "1"),
    )


def test_init_sequence_accepts_empty_settings_result():
    result, _, _ = _run_both([("25.8.12.129", "UTC"), QueryResult([]), PROTOCOL_RESPONSE])

    assert result.server_info.settings == {}
    assert result.client_setting_writes == ()


def test_init_sequence_can_read_setting_types():
    config = ClientConfig(probe_http_protocol=False, include_setting_types=True)
    settings = _settings_result([("max_threads", "8", 0, "MaxThreads"), ("SQL_profile_79", "value", 0, "Custom")], typed=True)
    responses = [("25.8.12.129", "UTC"), settings]
    result, sync_backend, async_backend = _run_both(responses, config)

    typed_settings_op = QueryOp("SELECT name, value, readonly, type FROM system.settings LIMIT 10000")
    assert sync_backend.operations == async_backend.operations == [VERSION_OP, typed_settings_op]
    assert result.builtin_settings == frozenset({"max_threads"})

    invalid_responses = [responses[0], _settings_result([("max_threads", "8", 0, None)], typed=True)]
    with pytest.raises(OperationalError, match="Unexpected row in server settings query"):
        run_sync(init_sequence(config), FakeSyncExecutor(invalid_responses).execute)
    with pytest.raises(OperationalError, match="Unexpected row in server settings query"):
        run_in_new_loop(run_async(init_sequence(config), FakeAsyncExecutor(invalid_responses).execute))


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ([{"name": "max_threads", "value": "8", "readonly": 0}], "Unexpected response to server settings query"),
        (QueryResult(column_names=("name", "value")), "Unexpected row in server settings query: missing column 'readonly'"),
        (_settings_result([("max_threads", 8, 0)]), "Unexpected row in server settings query"),
    ],
)
def test_init_sequence_rejects_invalid_settings_result(settings, message):
    with pytest.raises(OperationalError, match=message):
        run_sync(init_sequence(ClientConfig()), FakeSyncExecutor([("25.8.12.129", "UTC"), settings]).execute)


def test_unresolvable_server_timezone_falls_back_to_utc():
    result, _, _ = _run_both([("25.8.12.129", "Not/A-Timezone"), _server_settings(), PROTOCOL_RESPONSE])

    assert result.server_info.timezone is timezone.utc
    assert result.timezone_dst_safe
    assert result.apply_server_timezone


def test_deprecated_readonly_setting_does_not_change_initialization():
    with _common_setting("readonly", 1):
        result, sync_backend, async_backend = _run_both([("25.8.12.129", "UTC"), _server_settings(), PROTOCOL_RESPONSE])

    assert sync_backend.operations == INIT_OPERATIONS
    assert async_backend.operations == INIT_OPERATIONS
    assert result.protocol_version == PROTOCOL_VERSION_WITH_LOW_CARD


def test_unwritable_default_settings_are_skipped():
    result, _, _ = _run_both([("25.8.12.129", "UTC"), _server_settings(writable=False), PROTOCOL_RESPONSE])

    assert result.client_setting_writes == ()


def test_protocol_probe_errors_are_handled_identically():
    result, _, _ = _run_both([("25.8.12.129", "UTC"), _server_settings(), RuntimeError("probe failed")])

    assert result.protocol_version == 0


def test_protocol_probe_can_be_disabled():
    with _common_setting("use_protocol_version", False):
        result, sync_backend, async_backend = _run_both([("25.8.12.129", "UTC"), _server_settings()])

    assert sync_backend.operations == [VERSION_OP, SETTINGS_OP]
    assert async_backend.operations == [VERSION_OP, SETTINGS_OP]
    assert result.protocol_version == 0


def test_fatal_errors_propagate_identically_through_both_drivers():
    responses = [OperationalError("connection refused")]
    config = ClientConfig()

    with pytest.raises(OperationalError, match="connection refused"):
        run_sync(init_sequence(config), FakeSyncExecutor(responses).execute)
    with pytest.raises(OperationalError, match="connection refused"):
        run_in_new_loop(run_async(init_sequence(config), FakeAsyncExecutor(responses).execute))


@pytest.mark.parametrize(
    "user_settings,expected_writes",
    [
        (
            {"date_time_input_format": "basic", "cast_string_to_dynamic_use_inference": "0"},
            (),
        ),
        (
            {"date_time_input_format": "basic"},
            (("cast_string_to_dynamic_use_inference", "1"),),
        ),
        (
            {"cast_string_to_dynamic_use_inference": "0"},
            (("date_time_input_format", "best_effort"),),
        ),
    ],
)
def test_user_settings_suppress_generated_defaults(user_settings, expected_writes):
    config = ClientConfig(settings=user_settings)

    result, _, _ = _run_both([("25.8.12.129", "UTC"), _server_settings(), PROTOCOL_RESPONSE], config)

    assert result.client_setting_writes == expected_writes


def _describe_rows() -> list[dict[str, object]]:
    def row(name: str, type_name: str, default_type: str = "") -> dict[str, object]:
        return {
            "name": name,
            "type": type_name,
            "default_type": default_type,
            "default_expression": "",
            "comment": "",
            "codec_expression": "",
            "ttl_expression": "",
        }

    return [
        row("user_id", "UInt32"),
        row("label", "String"),
        row("computed", "UInt32", default_type="ALIAS"),
        row("derived", "String", default_type="MATERIALIZED"),
    ]


@pytest.mark.parametrize("column_names", [None, "*"])
def test_insert_context_sequence_describes_table_identically(column_names):
    sync_backend = FakeSyncExecutor([_describe_rows()])
    async_backend = FakeAsyncExecutor([_describe_rows()])

    sync_context = run_sync(insert_context_sequence("target_table", column_names=column_names), sync_backend.execute)
    async_context = run_in_new_loop(run_async(insert_context_sequence("target_table", column_names=column_names), async_backend.execute))

    assert (
        sync_backend.operations
        == async_backend.operations
        == [QueryOp("DESCRIBE TABLE `target_table`", settings={"query_id": "", "describe_compact_output": 0})]
    )
    for context in (sync_context, async_context):
        assert context.table == "`target_table`"
        assert context.column_names == ["user_id", "label"]
        assert [t.name for t in context.column_types] == ["UInt32", "String"]


@pytest.mark.parametrize(
    ("client_class", "method"),
    [
        pytest.param(TcpClient, "insert", id="insert"),
        pytest.param(TcpClient, "insert_df", id="insert-df"),
        pytest.param(TcpAsyncClient, "insert", id="async-insert"),
    ],
)
@pytest.mark.parametrize("input_kind", ["describe", "column_types", "column_type_names", "context"])
def test_public_insert_fresh_schema(monkeypatch, client_class, method, input_kind):
    client = client_class.__new__(client_class)
    client.server_tz = timezone.utc
    expected_fresh = input_kind == "describe"
    responses = [_describe_rows()] if expected_fresh else []
    fresh_flags = []

    def record_insert(context):
        fresh_flags.append(context._fresh_insert_schema)
        return QuerySummary()

    is_async = client_class is TcpAsyncClient
    executor = FakeAsyncExecutor(responses) if is_async else FakeSyncExecutor(responses)
    data_insert = AsyncMock(side_effect=record_insert) if is_async else Mock(side_effect=record_insert)
    monkeypatch.setattr(client, "_execute_operation", executor.execute)
    monkeypatch.setattr(client, "data_insert", data_insert)

    kwargs = {}
    if input_kind == "context":
        kwargs["context"] = InsertContext("target_table", ["user_id"], [get_from_name("UInt32")])
    else:
        kwargs.update(table="target_table", column_names=["user_id"])
        if input_kind == "column_types":
            kwargs["column_types"] = [get_from_name("UInt32")]
        elif input_kind == "column_type_names":
            kwargs["column_type_names"] = ["UInt32"]

    if method == "insert_df":
        pd = pytest.importorskip("pandas")
        client.insert_df(df=pd.DataFrame({"user_id": [13]}), **kwargs)
    elif is_async:
        run_in_new_loop(client.insert(data=[[13]], **kwargs))
    else:
        client.insert(data=[[13]], **kwargs)

    assert fresh_flags == [expected_fresh]
    assert data_insert.call_args.args[0]._fresh_insert_schema is False


@pytest.mark.parametrize(
    "settings,describe_settings",
    [
        (None, {"query_id": ""}),
        ({}, {"query_id": ""}),
        ({"max_threads": 13}, {"max_threads": 13, "query_id": ""}),
        ({"query_id": "insert_1", "max_threads": 13}, {"max_threads": 13, "query_id": ""}),
        ({"describe_compact_output": 1, "max_threads": 2}, {"max_threads": 2, "query_id": ""}),
    ],
)
def test_insert_context_sequence_resets_query_id_for_describe(settings, describe_settings):
    original_settings = None if settings is None else settings.copy()
    sync_backend = FakeSyncExecutor([_describe_rows()])
    async_backend = FakeAsyncExecutor([_describe_rows()])

    sync_context = run_sync(insert_context_sequence("target_table", settings=settings), sync_backend.execute)
    async_context = run_in_new_loop(run_async(insert_context_sequence("target_table", settings=settings), async_backend.execute))

    expected = [QueryOp("DESCRIBE TABLE `target_table`", settings={**describe_settings, "describe_compact_output": 0})]
    assert sync_backend.operations == async_backend.operations == expected
    for context in (sync_context, async_context):
        assert context.settings == (original_settings or {})
    assert settings == original_settings


def test_insert_context_sequence_rejects_empty_column_list():
    with pytest.raises(ValueError, match="Column names must be specified"):
        run_sync(insert_context_sequence("target_table"), FakeSyncExecutor([[]]).execute)


def test_insert_context_sequence_describe_errors_propagate_through_both_drivers():
    responses = [OperationalError("table does not exist")]

    with pytest.raises(OperationalError, match="table does not exist"):
        run_sync(insert_context_sequence("target_table"), FakeSyncExecutor(responses).execute)
    with pytest.raises(OperationalError, match="table does not exist"):
        run_in_new_loop(run_async(insert_context_sequence("target_table"), FakeAsyncExecutor(responses).execute))


def test_insert_context_sequence_skips_describe_with_explicit_types():
    backend = FakeSyncExecutor([])
    context = run_sync(
        insert_context_sequence("db2.target_table", column_names=["user_id"], column_type_names=["UInt32"]),
        backend.execute,
    )

    assert backend.operations == []
    assert context.table == "`db2`.`target_table`"
    assert [t.name for t in context.column_types] == ["UInt32"]


def test_insert_context_sequence_treats_supplied_variant_as_explicit():
    backend = FakeSyncExecutor([])
    type_name = "Variant(Tuple(a UInt8), Tuple(values String))"
    server_type = _get_from_server_name(type_name)
    context = run_sync(
        insert_context_sequence("target_table", column_names=["v"], column_types=[server_type]),
        backend.execute,
    )

    assert backend.operations == []
    assert context.column_types[0] is get_from_name(type_name)


def test_insert_context_sequence_rejects_unknown_column():
    with pytest.raises(ProgrammingError, match="Unrecognized column"):
        run_sync(
            insert_context_sequence("target_table", column_names=["missing_col"]),
            FakeSyncExecutor([_describe_rows()]).execute,
        )


def test_client_execute_operation_dispatch():
    client = Mock()
    result = Client._execute_operation(client, CommandOp("SELECT version()", use_database=False))
    assert result is client.command.return_value
    client.command.assert_called_once_with("SELECT version()", settings=None, use_database=False)
    Client._execute_operation(client, QueryOp("SELECT 1", settings={"max_threads": "4"}))
    client.create_query_context.assert_called_once_with(query="SELECT 1", settings={"max_threads": "4"}, query_formats={"String": "string"})
    context = client.create_query_context.return_value
    assert context.internal is True
    client._query_with_context.assert_called_once_with(context)
    Client._execute_operation(client, RawQueryOp("SELECT 1", fmt="Native"))
    client.raw_query.assert_called_once_with("SELECT 1", settings=None, fmt="Native")
    with pytest.raises(TypeError, match="Unsupported operation type"):
        Client._execute_operation(client, SimpleNamespace(settings={}))


def test_async_client_execute_operation_dispatch():
    client = AsyncMock()
    result = run_in_new_loop(AsyncClient._execute_operation(client, CommandOp("SELECT version()", use_database=False)))
    assert result is client.command.return_value
    client.command.assert_awaited_once_with("SELECT version()", settings=None, use_database=False)
    client.create_query_context = Mock()
    run_in_new_loop(AsyncClient._execute_operation(client, QueryOp("SELECT 1", settings={"max_threads": "4"})))
    client.create_query_context.assert_called_once_with(query="SELECT 1", settings={"max_threads": "4"}, query_formats={"String": "string"})
    context = client.create_query_context.return_value
    assert context.internal is True
    client._query_with_context.assert_awaited_once_with(context)
    run_in_new_loop(AsyncClient._execute_operation(client, RawQueryOp("SELECT 1", fmt="Native")))
    client.raw_query.assert_awaited_once_with("SELECT 1", settings=None, fmt="Native")
    with pytest.raises(TypeError, match="Unsupported operation type"):
        run_in_new_loop(AsyncClient._execute_operation(client, SimpleNamespace(settings={})))


def test_backend_values_copy_and_protect_settings_mappings():
    config_settings = {"max_threads": 13}
    operation_settings = {"client_protocol_version": PROTOCOL_VERSION_WITH_LOW_CARD}
    server_settings = {"max_threads": SettingDef("max_threads", "8", 0)}
    config = ClientConfig(settings=config_settings)
    operation = RawQueryOp("SELECT 1", settings=operation_settings)
    server_info = ServerInfo("25.8.12.129", timezone.utc, server_settings)

    config_settings["max_threads"] = 79
    operation_settings["client_protocol_version"] = 0
    server_settings.clear()

    assert config.settings == {"max_threads": 13}
    assert operation.settings == {"client_protocol_version": PROTOCOL_VERSION_WITH_LOW_CARD}
    assert server_info.settings == {"max_threads": SettingDef("max_threads", "8", 0)}
    with pytest.raises(TypeError):
        operator.setitem(operation.settings, "client_protocol_version", 0)
