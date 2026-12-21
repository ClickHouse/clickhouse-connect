import asyncio
import contextlib
import io
from email import policy
from email.parser import BytesParser
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import aiohttp
import pytest
from aiohttp import web
from urllib3 import PoolManager, Timeout
from urllib3.exceptions import HTTPError, ProtocolError
from urllib3.response import HTTPResponse
from yarl import URL

from clickhouse_connect import common
from clickhouse_connect.driver._backend.contracts import AsyncBackend, SyncBackend
from clickhouse_connect.driver._backend.http_async import HttpAsyncBackend, _plan_files, _plan_raw_files, release_lease
from clickhouse_connect.driver._backend.http_sync import HttpSyncBackend, _plan_fields
from clickhouse_connect.driver._backend.httpcommon import (
    QueryRequestPlan,
    apply_http_server_settings,
    columns_only_meta,
    plan_command_request,
    plan_data_insert_request,
    plan_query_request,
    plan_raw_insert_request,
    plan_raw_query_request,
)
from clickhouse_connect.driver._backend.models import Capabilities, QueryRuntime
from clickhouse_connect.driver.binding import MAX_FORM_QUERY_BYTES, MAX_URL_BIND_PARAM_LENGTH
from clickhouse_connect.driver.exceptions import InternalError, OperationalError, ProgrammingError, StreamFailureError
from tests.helpers import run_in_new_loop


def make_context(
    final_query="SELECT number FROM system.numbers",
    bind_params=None,
    external_data=None,
    is_insert=False,
    uncommented_query=None,
):
    return SimpleNamespace(
        final_query=final_query,
        bind_params=bind_params or {},
        external_data=external_data,
        is_insert=is_insert,
        uncommented_query=uncommented_query if uncommented_query is not None else final_query,
    )


def make_external_data():
    return SimpleNamespace(
        query_params={"_f1_format": "CSV", "_f1_structure": "id UInt32"},
        form_data={"_f1": ("f1.csv", b"1\n2\n")},
    )


def make_plan(form_values=None, form_files=None):
    return QueryRequestPlan(columns_only=False, params={}, headers={}, form_values=form_values, form_files=form_files)


RUNTIME = QueryRuntime(database="db1", protocol_version=54468, settings={"max_threads": "4"}, retries=2, retryable=True)


def plan(context, runtime=RUNTIME, **overrides):
    kwargs = {
        "form_encode_query_params": False,
        "compression": None,
        "send_comp_setting": False,
        "read_format": "Native",
        "prepped_query": context.final_query,
    }
    kwargs.update(overrides)
    return plan_query_request(context, runtime, **kwargs)


@pytest.mark.parametrize("query_bytes", [130_500, MAX_FORM_QUERY_BYTES, MAX_FORM_QUERY_BYTES + 1])
@pytest.mark.parametrize("path", ["query", "limited", "probe", "raw"])
def test_auto_form_encoding_measures_final_query(query_bytes, path):
    bind_params = {"param_p": "x" * (MAX_URL_BIND_PARAM_LENGTH + 1)}
    suffix = {
        "query": "\n FORMAT Native",
        "limited": "\n LIMIT 13\n FORMAT Native",
        "probe": " LIMIT 0\n FORMAT JSON",
        "raw": "",
    }[path]
    query = "SELECT 13" + " " * (query_bytes - len("SELECT 13") - len(suffix))
    expected_query = query + suffix
    if path == "raw":
        result = plan_raw_query_request(query, bind_params, None, RUNTIME, False, None)
    else:
        final_query = query + " LIMIT 0" if path == "probe" else query
        prepped_query = query + "\n LIMIT 13" if path == "limited" else final_query
        result = plan(make_context(final_query=final_query, bind_params=bind_params), prepped_query=prepped_query)

    if query_bytes <= MAX_FORM_QUERY_BYTES:
        assert result.form_values == {"query": expected_query, **bind_params}
        assert result.body is None
        assert "param_p" not in result.params
    else:
        assert result.form_values is None
        assert result.body == expected_query
        assert result.params["param_p"] == bind_params["param_p"]


class TestMainPathPlan:
    def test_plain_body(self):
        context = make_context(bind_params={"param_id": "7"})
        result = plan(context)
        assert result.columns_only is False
        assert result.body == "SELECT number FROM system.numbers\n FORMAT Native"
        assert result.form_values is None and result.form_files is None
        assert result.headers == {"Content-Type": "text/plain; charset=utf-8"}
        assert result.params == {
            "database": "db1",
            "client_protocol_version": "54468",
            "max_threads": "4",
            "param_id": "7",
        }
        assert list(result.params) == ["database", "client_protocol_version", "max_threads", "param_id"]

    def test_form_encoded(self):
        context = make_context(bind_params={"param_id": "7"})
        result = plan(context, form_encode_query_params=True)
        assert result.body is None
        assert result.headers == {}
        assert "param_id" not in result.params
        assert result.form_values == {"query": "SELECT number FROM system.numbers\n FORMAT Native", "param_id": "7"}
        assert result.form_files == {}

    def test_external_data_without_form(self):
        external = make_external_data()
        context = make_context(bind_params={"param_id": "7"}, external_data=external)
        result = plan(context)
        assert result.body is None
        assert result.form_values is None
        assert result.form_files is external.form_data
        assert result.params["query"] == "SELECT number FROM system.numbers\n FORMAT Native"
        assert result.params["param_id"] == "7"
        assert result.params["_f1_format"] == "CSV"
        assert list(result.params) == [
            "database",
            "client_protocol_version",
            "max_threads",
            "param_id",
            "query",
            "_f1_format",
            "_f1_structure",
        ]

    def test_form_with_external_data(self):
        external = make_external_data()
        context = make_context(bind_params={"param_id": "7"}, external_data=external)
        result = plan(context, form_encode_query_params=True)
        assert "query" not in result.params
        assert result.params["_f1_format"] == "CSV"
        assert result.form_values == {"query": "SELECT number FROM system.numbers\n FORMAT Native", "param_id": "7"}
        assert result.form_files is external.form_data

    def test_bytes_query_appends_bytes_format(self):
        context = make_context(final_query=b"SELECT 1", uncommented_query="SELECT 1")
        result = plan(context, prepped_query=b"SELECT 1")
        assert result.body == b"SELECT 1\n FORMAT Native"

    def test_insert_query_keeps_prepped_query_verbatim(self):
        context = make_context(final_query="INSERT INTO t SELECT 1", is_insert=True)
        result = plan(context)
        assert result.body == "INSERT INTO t SELECT 1"

    def test_prepped_query_feeds_format_append(self):
        context = make_context(final_query="SELECT 1")
        result = plan(context, prepped_query="SELECT 1\n LIMIT 10")
        assert result.body == "SELECT 1\n LIMIT 10\n FORMAT Native"

    def test_compression_headers_and_setting(self):
        context = make_context()
        result = plan(context, compression="lz4,zstd", send_comp_setting=True)
        assert result.headers["Accept-Encoding"] == "lz4,zstd"
        assert result.params["enable_http_compression"] == "1"
        result = plan(context, compression="lz4,zstd", send_comp_setting=False)
        assert "enable_http_compression" not in result.params

    def test_empty_runtime(self):
        context = make_context()
        result = plan(context, runtime=QueryRuntime())
        assert "database" not in result.params
        assert "client_protocol_version" not in result.params


class TestProbePlan:
    def probe_context(self, **kwargs):
        kwargs.setdefault("final_query", "SELECT * FROM t LIMIT 0")
        return make_context(**kwargs)

    def test_plain_probe(self):
        context = self.probe_context(bind_params={"param_id": "7"})
        result = plan(context, compression="lz4", send_comp_setting=True)
        assert result.columns_only is True
        assert result.body == "SELECT * FROM t LIMIT 0\n FORMAT JSON"
        assert result.form_values is None and result.form_files is None
        # The probe never requests compression
        assert result.headers == {}
        assert "enable_http_compression" not in result.params
        assert result.params["param_id"] == "7"
        assert result.params["client_protocol_version"] == "54468"

    def test_form_probe(self):
        context = self.probe_context(bind_params={"param_id": "7"})
        result = plan(context, form_encode_query_params=True)
        assert result.columns_only is True
        assert result.body is None
        assert result.form_values == {"query": "SELECT * FROM t LIMIT 0\n FORMAT JSON", "param_id": "7"}
        assert result.form_files == {}

    def test_external_probe_without_form(self):
        external = make_external_data()
        context = self.probe_context(bind_params={"param_id": "7"}, external_data=external)
        result = plan(context)
        assert result.columns_only is True
        assert result.body is None
        assert result.form_values is None
        assert result.form_files is external.form_data
        assert result.params["query"] == "SELECT * FROM t LIMIT 0\n FORMAT JSON"
        assert result.params["param_id"] == "7"
        assert result.params["_f1_format"] == "CSV"

    def test_form_probe_with_external_data(self):
        external = make_external_data()
        context = self.probe_context(bind_params={"param_id": "7"}, external_data=external)
        result = plan(context, form_encode_query_params=True)
        assert result.columns_only is True
        assert result.params["_f1_format"] == "CSV"
        assert result.form_values == {"query": "SELECT * FROM t LIMIT 0\n FORMAT JSON", "param_id": "7"}
        assert result.form_files is external.form_data

    def test_probe_uses_final_query_not_prepped(self):
        context = self.probe_context()
        result = plan(context, prepped_query="SELECT * FROM t LIMIT 0\n LIMIT 100")
        assert result.body == "SELECT * FROM t LIMIT 0\n FORMAT JSON"

    def test_probe_accepts_normalized_trailing_semicolon_tokens(self):
        context = self.probe_context(
            final_query="SELECT * FROM t LIMIT 0 /* trailing */",
            uncommented_query="SELECT * FROM t LIMIT 0;   ",
        )
        result = plan(context)
        assert result.columns_only is True
        assert result.body == "SELECT * FROM t LIMIT 0 /* trailing */\n FORMAT JSON"

    @pytest.mark.parametrize(
        "final_query, uncommented_query",
        [
            (
                "SELECT number FROM numbers(9) // LIMIT 0",
                "SELECT number FROM numbers(9) // LIMIT 0",
            ),
            (
                "SELECT number AS `LIMIT 0--` FROM numbers(9)",
                "SELECT number AS `LIMIT 0",
            ),
            (
                "SELECT 'foo\\' LIMIT 0--bar' AS value",
                "SELECT 'foo\\' LIMIT 0",
            ),
        ],
    )
    def test_probe_rejects_false_limit_zero_candidates(self, final_query, uncommented_query):
        context = self.probe_context(final_query=final_query, uncommented_query=uncommented_query)
        result = plan(context)

        assert result.columns_only is False
        assert result.body == f"{final_query}\n FORMAT Native"

    def test_bytes_candidate_never_probes(self):
        final_query = b"SELECT * FROM t LIMIT 0"
        context = self.probe_context(
            final_query=final_query,
            uncommented_query="SELECT * FROM t LIMIT 0",
        )
        result = plan(context, prepped_query=final_query)

        assert result.columns_only is False
        assert result.body == b"SELECT * FROM t LIMIT 0\n FORMAT Native"

    def test_probe_rejects_genuine_multi_statement_query(self):
        context = self.probe_context(uncommented_query="SELECT * FROM t LIMIT 0; SELECT 13")
        result = plan(context)
        assert result.columns_only is False

    def test_insert_never_probes(self):
        context = make_context(final_query="INSERT INTO t LIMIT 0", is_insert=True)
        result = plan(context)
        assert result.columns_only is False


def test_columns_only_meta_accepts_empty_data():
    meta = [{"name": "value", "type": "UInt64"}]
    assert columns_only_meta({"meta": meta, "data": []}) == meta


def test_columns_only_meta_rejects_rows():
    with pytest.raises(InternalError, match="metadata probe unexpectedly returned rows"):
        columns_only_meta(
            {
                "meta": [{"name": "value", "type": "UInt64"}],
                "data": [{"value": 13}],
            }
        )


def command_plan(bound_cmd="CREATE TABLE t (id UInt32) ENGINE Memory", **overrides):
    kwargs = {
        "bind_params": {},
        "data": None,
        "external_data": None,
        "runtime": QueryRuntime(database="db1", settings={"max_threads": "4"}),
        "transport_settings": None,
    }
    kwargs.update(overrides)
    return plan_command_request(bound_cmd, **kwargs)


class TestCommandPlan:
    def test_plain_command(self):
        result = command_plan(bind_params={"param_id": "7"})
        assert result.method == "POST"
        assert result.payload == "CREATE TABLE t (id UInt32) ENGINE Memory"
        assert result.form_files is None
        assert result.headers == {}
        assert result.params == {"param_id": "7", "database": "db1", "max_threads": "4"}
        # Settings precede the structural params (bind params, external data, query), matching
        # plan_query_request so a setting cannot override them.
        assert list(result.params) == ["database", "max_threads", "param_id"]

    def test_bind_params_win_over_colliding_setting(self):
        result = command_plan(bind_params={"param_id": "13"}, runtime=QueryRuntime(settings={"param_id": "79"}))
        assert result.params["param_id"] == "13"

    def test_str_data_payload(self):
        result = command_plan("INSERT INTO t FORMAT CSV", data="1\n2\n")
        assert result.payload == b"1\n2\n"
        assert result.headers["Content-Type"] == "text/plain; charset=utf-8"
        assert result.params["query"] == "INSERT INTO t FORMAT CSV"
        assert result.method == "POST"

    def test_bytes_data_payload(self):
        result = command_plan("INSERT INTO t FORMAT Native", data=b"\x00\x01")
        assert result.payload == b"\x00\x01"
        assert result.headers["Content-Type"] == "application/octet-stream"
        assert result.params["query"] == "INSERT INTO t FORMAT Native"

    def test_external_data(self):
        external = make_external_data()
        result = command_plan("SELECT count() FROM f1", external_data=external)
        assert result.form_files is external.form_data
        assert result.payload is None
        assert result.params["query"] == "SELECT count() FROM f1"
        assert result.params["_f1_format"] == "CSV"
        assert list(result.params) == ["database", "max_threads", "_f1_format", "_f1_structure", "query"]
        assert result.method == "POST"

    def test_external_data_params_win_over_colliding_setting(self):
        external = make_external_data()
        result = command_plan("SELECT count() FROM f1", external_data=external, runtime=QueryRuntime(settings={"_f1_format": "TSV"}))
        assert result.params["_f1_format"] == "CSV"

    def test_external_data_with_data_raises(self):
        with pytest.raises(ProgrammingError, match="external data"):
            command_plan(external_data=make_external_data(), data="1\n")

    def test_empty_command_without_data_raises(self):
        with pytest.raises(ProgrammingError, match="without query"):
            command_plan("")

    def test_binary_bind_with_data_raises(self):
        with pytest.raises(ProgrammingError, match="Binary parameter bind"):
            command_plan(b"SELECT \x00", data="extra")

    def test_binary_bound_command_alone_is_payload(self):
        result = command_plan(b"SELECT \x00")
        assert result.payload == b"SELECT \x00"
        assert "query" not in result.params
        assert result.method == "POST"

    def test_empty_str_data_behaves_as_no_data(self):
        result = command_plan("SHOW TABLES", data="")
        assert result.payload == "SHOW TABLES"
        assert "query" not in result.params
        # The data branch's Content-Type survives even though the payload was replaced
        assert result.headers["Content-Type"] == "text/plain; charset=utf-8"
        assert result.method == "POST"

    def test_empty_bytes_data_behaves_as_no_data(self):
        result = command_plan("SHOW TABLES", data=b"")
        assert result.payload == "SHOW TABLES"
        assert "query" not in result.params
        assert result.headers["Content-Type"] == "application/octet-stream"
        assert result.method == "POST"

    def test_empty_command_with_empty_data_gets(self):
        result = command_plan("", data="")
        assert result.method == "GET"
        assert result.payload == ""
        assert "query" not in result.params

    def test_no_database_when_unset(self):
        result = command_plan(runtime=QueryRuntime(settings={}))
        assert result.params == {}
        assert result.method == "POST"

    def test_transport_settings_merge_into_headers(self):
        result = command_plan(data="1\n", transport_settings={"X-Custom": "v"})
        assert result.headers == {"Content-Type": "text/plain; charset=utf-8", "X-Custom": "v"}


class TestDataInsertPlan:
    def make_insert_context(self, compression=None, transport_settings=None):
        return SimpleNamespace(compression=compression, transport_settings=transport_settings)

    def test_plain(self):
        result = plan_data_insert_request(self.make_insert_context(), RUNTIME)
        assert result.body is None
        assert result.headers == {"Content-Type": "application/octet-stream"}
        assert result.params == {"database": "db1", "max_threads": "4"}
        assert list(result.params) == ["database", "max_threads"]

    def test_str_compression_sets_encoding(self):
        result = plan_data_insert_request(self.make_insert_context(compression="lz4"), RUNTIME)
        assert result.headers["Content-Encoding"] == "lz4"

    @pytest.mark.parametrize("compression", [False, True])
    def test_non_str_compression_omits_encoding(self, compression):
        result = plan_data_insert_request(self.make_insert_context(compression=compression), RUNTIME)
        assert "Content-Encoding" not in result.headers

    def test_transport_settings_merge(self):
        context = self.make_insert_context(transport_settings={"X-Custom": "v"})
        result = plan_data_insert_request(context, QueryRuntime())
        assert result.headers == {"Content-Type": "application/octet-stream", "X-Custom": "v"}
        assert result.params == {}


class TestRawInsertPlan:
    def plan(self, **overrides):
        kwargs = {
            "table": None,
            "column_names": None,
            "insert_block": b"data",
            "fmt": "Native",
            "compression": None,
            "runtime": RUNTIME,
            "transport_settings": None,
        }
        kwargs.update(overrides)
        return plan_raw_insert_request(**kwargs)

    def test_no_table_passes_block_through(self):
        result = self.plan()
        assert result.body == b"data"
        assert "query" not in result.params
        assert result.headers == {"Content-Type": "application/octet-stream"}
        assert list(result.params) == ["database", "max_threads"]

    def test_table_embeds_query_into_bytes_body(self):
        result = self.plan(table="t1", column_names=["a", "b"], insert_block=b"1\t2\n")
        assert result.body == b"INSERT INTO t1 (`a`, `b`) FORMAT Native\n1\t2\n"
        assert "query" not in result.params

    def test_streaming_block_moves_query_to_params(self):
        gen = (b for b in [b"x"])
        result = self.plan(table="t1", insert_block=gen)
        assert result.body is gen
        assert result.params["query"] == "INSERT INTO t1 FORMAT Native"
        assert list(result.params) == ["query", "database", "max_threads"]

    def test_compressed_block_moves_query_to_params(self):
        result = self.plan(table="t1", insert_block=b"data", compression="gzip")
        assert result.body == b"data"
        assert result.params["query"] == "INSERT INTO t1 FORMAT Native"
        assert result.headers["Content-Encoding"] == "gzip"

    def test_transport_settings_merge(self):
        result = self.plan(transport_settings={"X-Custom": "v"})
        assert result.headers == {"Content-Type": "application/octet-stream", "X-Custom": "v"}


class TestRawQueryPlan:
    def plan(
        self, final_query="SELECT 1", bind_params=None, external_data=None, runtime=RUNTIME, form_encode=False, transport_settings=None
    ):
        return plan_raw_query_request(final_query, bind_params or {}, external_data, runtime, form_encode, transport_settings)

    def test_plain(self):
        result = self.plan(bind_params={"param_id": "7"})
        assert result.body == "SELECT 1"
        assert result.form_values is None and result.form_files is None
        assert result.headers == {}
        # Raw queries put settings before the database, unlike the main query path
        assert list(result.params) == ["max_threads", "database", "param_id"]

    def test_transport_settings_become_headers(self):
        result = self.plan(transport_settings={"X-Custom": "v"})
        assert result.headers == {"X-Custom": "v"}

    def test_form_encoded(self):
        result = self.plan(bind_params={"param_id": "7"}, form_encode=True)
        assert result.body is None
        assert result.form_values == {"query": "SELECT 1", "param_id": "7"}
        assert result.form_files == {}
        assert "param_id" not in result.params

    def test_external_data(self):
        external = make_external_data()
        result = self.plan(bind_params={"param_id": "7"}, external_data=external)
        assert result.body is None
        assert result.form_values is None
        assert result.form_files is external.form_data
        assert result.params["query"] == "SELECT 1"
        assert list(result.params) == ["max_threads", "database", "param_id", "query", "_f1_format", "_f1_structure"]

    def test_form_with_external_data(self):
        external = make_external_data()
        result = self.plan(external_data=external, form_encode=True)
        assert result.form_values == {"query": "SELECT 1"}
        assert result.form_files is external.form_data
        assert result.params["_f1_format"] == "CSV"
        assert "query" not in result.params

    def test_bytes_query_with_external_data_raises(self):
        with pytest.raises(ProgrammingError, match="Binary query"):
            self.plan(final_query=b"SELECT \x00", external_data=make_external_data())

    def test_bytes_query_plain_passes_through(self):
        result = self.plan(final_query=b"SELECT \x00")
        assert result.body == b"SELECT \x00"

    def test_bytes_query_form_encoded_stays_raw_in_plan(self):
        result = self.plan(final_query=b"SELECT 1", form_encode=True)
        assert result.form_values == {"query": b"SELECT 1"}
        # The sync fields merge keeps the raw bytes; the async merge decodes (tested below)
        assert _plan_fields(result)["query"] == b"SELECT 1"

    def test_no_database_when_unset(self):
        result = self.plan(runtime=QueryRuntime(settings={}))
        assert result.params == {}


class TestAsyncRawFilesMerge:
    def test_none_when_no_form_parts(self):
        assert _plan_raw_files(make_plan()) is None

    def test_values_before_files_with_text_wrapping(self):
        files = _plan_raw_files(make_plan(form_values={"query": "SELECT 1", "param_id": 7}, form_files={"_f1": ("f1", b"x")}))
        assert list(files) == ["query", "param_id", "_f1"]
        assert files["query"] == (None, "SELECT 1")
        assert files["param_id"] == (None, "7")
        assert files["_f1"] == ("f1", b"x")

    def test_bytes_query_decoded_not_str_coerced(self):
        files = _plan_raw_files(make_plan(form_values={"query": b"SELECT 1"}))
        assert files["query"] == (None, "SELECT 1")

    def test_files_only_passthrough(self):
        files = {"_f1": ("f1", b"x")}
        assert _plan_raw_files(make_plan(form_files=files)) is files


def make_sync_backend(url="http://localhost:8123", pool_manager=None, timeout=None):
    return HttpSyncBackend(
        url=url,
        pool_manager=pool_manager or Mock(),
        owns_pool_manager=False,
        headers={},
        params={},
        timeout=timeout or Mock(),
        server_host_name=None,
        token_provider=None,
        autogenerate_query_id=False,
    )


def make_async_backend(url="http://localhost:8123", timeout=None):
    return HttpAsyncBackend(
        url=url,
        headers={},
        client_settings={},
        timeout=timeout or Mock(),
        connector_kwargs={},
        ssl_context=None,
        proxy_url=None,
        server_host_name=None,
        token_provider=None,
        autogenerate_query_id=False,
    )


def test_fractional_timeout_produces_integer_progress_interval():
    client = Mock()
    client._initial_settings = {}
    client._setting_status.return_value = SimpleNamespace(is_set=True, is_writable=True)
    transport = SimpleNamespace(
        compression=None,
        progress_interval=None,
        send_comp_setting=False,
        send_progress=None,
    )

    apply_http_server_settings(client, transport, None, 19.25)

    assert transport.progress_interval == "14250"


class TestBackendContracts:
    """The HTTP backends satisfy the contracts.py protocols (the same
    conformance is enforced statically by the _contract_conformance
    functions in the backend modules) and report real capabilities."""

    def test_sync_backend_satisfies_contract(self):
        assert isinstance(make_sync_backend(), SyncBackend)

    def test_async_backend_satisfies_contract(self):
        assert isinstance(make_async_backend(), AsyncBackend)

    def test_capabilities(self):
        assert make_sync_backend().capabilities == Capabilities(native_async=False, sessions=True)
        assert make_async_backend().capabilities == Capabilities(native_async=True, sessions=True)


class TestRawExecuteFlags:
    """The raw execute wrappers pin their transport flags: raw_query waits for
    the server (default server_wait) while raw_stream streams without waiting."""

    def test_sync_execute_raw_query(self):
        backend = make_sync_backend()
        backend.request = Mock(return_value=SimpleNamespace(data=b"result"))
        result = backend.execute_raw_query("SELECT 1", {}, None, RUNTIME, {"X-Custom": "v"})
        assert result == b"result"
        args, kwargs = backend.request.call_args
        assert args == ("SELECT 1", {"max_threads": "4", "database": "db1"}, {"X-Custom": "v"})
        assert kwargs == {"fields": None, "retries": 2, "retryable": True}

    def test_sync_execute_raw_stream(self):
        backend = make_sync_backend()
        response = SimpleNamespace(headers={"X-ClickHouse-Format": "TabSeparated"})
        backend.request = Mock(return_value=response)
        stream = backend.execute_raw_stream("SELECT 1", {}, None, RUNTIME, None)
        assert isinstance(stream, io.IOBase)
        assert stream.headers is response.headers
        _, kwargs = backend.request.call_args
        assert kwargs == {"fields": None, "stream": True, "server_wait": False, "retries": 2, "retryable": True}

    @pytest.mark.asyncio
    async def test_async_execute_raw_query(self):
        backend = make_async_backend()
        response = SimpleNamespace(read=AsyncMock(return_value=b"result"), headers={})
        backend.request = AsyncMock(return_value=response)
        result = await backend.execute_raw_query("SELECT 1", {}, None, RUNTIME, {"X-Custom": "v"})
        assert result == b"result"
        args, kwargs = backend.request.call_args
        assert args == ("SELECT 1", {"max_threads": "4", "database": "db1"})
        assert kwargs == {"headers": {"X-Custom": "v"}, "files": None, "retries": 2, "retryable": True}

    @pytest.mark.asyncio
    async def test_async_execute_raw_stream(self):
        backend = make_async_backend()
        response = SimpleNamespace()
        backend.request = AsyncMock(return_value=response)
        assert await backend.execute_raw_stream("SELECT 1", {}, None, RUNTIME, None) is response
        _, kwargs = backend.request.call_args
        assert kwargs == {"headers": {}, "files": None, "stream": True, "server_wait": False, "retries": 2, "retryable": True}


class TestSyncFieldsMerge:
    def test_none_when_no_form_parts(self):
        assert _plan_fields(make_plan()) is None

    def test_values_before_files(self):
        fields = _plan_fields(make_plan(form_values={"query": "SELECT 1", "param_id": "7"}, form_files={"_f1": ("f1", b"x")}))
        assert list(fields) == ["query", "param_id", "_f1"]
        assert fields["query"] == "SELECT 1"
        assert fields["_f1"] == ("f1", b"x")

    def test_files_only_passthrough_content(self):
        files = {"_f1": ("f1", b"x")}
        assert _plan_fields(make_plan(form_files=files)) == files


class TestAsyncFilesMerge:
    def test_none_when_no_form_parts(self):
        assert _plan_files(make_plan()) is None

    def test_files_before_wrapped_values(self):
        files = _plan_files(make_plan(form_values={"query": "SELECT 1", "param_id": 7}, form_files={"_f1": ("f1", b"x")}))
        assert list(files) == ["_f1", "query", "param_id"]
        assert files["_f1"] == ("f1", b"x")
        # Plain values are wrapped as text parts, coerced with str()
        assert files["query"] == (None, "SELECT 1")
        assert files["param_id"] == (None, "7")

    def test_files_only_passthrough(self):
        files = {"_f1": ("f1", b"x")}
        assert _plan_files(make_plan(form_files=files)) is files


def test_sync_http_progress_defaults_stay_local_to_the_request():
    backend = make_sync_backend()
    backend.send_progress = True
    backend.progress_interval = "120000"
    backend.params = {"send_progress_in_http_headers": "0"}
    backend.http.request.return_value = SimpleNamespace(status=200, headers={"Content-Length": "0"})

    backend.request(b"SELECT 13", {"http_headers_progress_interval_ms": "13000"}, server_wait=False)
    backend.request(b"SELECT 13", {}, server_wait=False)

    sent_params = [parse_qs(urlsplit(request.args[1]).query) for request in backend.http.request.call_args_list]
    assert sent_params == [
        {"send_progress_in_http_headers": ["0"], "http_headers_progress_interval_ms": ["13000"]},
        {"send_progress_in_http_headers": ["0"], "http_headers_progress_interval_ms": ["120000"]},
    ]
    assert backend.params == {"send_progress_in_http_headers": "0"}


def test_sync_http_transport_defaults_yield_to_client_settings():
    backend = make_sync_backend()
    backend.send_progress = True
    backend.progress_interval = "120000"
    backend.http.request.return_value = SimpleNamespace(status=200, headers={"Content-Length": "0"})

    backend.request(b"SELECT 1", {})
    backend.params = {"wait_end_of_query": "0"}
    backend.request(b"SELECT 1", {})

    sent_params = [parse_qs(urlsplit(request.args[1]).query) for request in backend.http.request.call_args_list]
    assert sent_params == [
        {"wait_end_of_query": ["1"], "send_progress_in_http_headers": ["1"], "http_headers_progress_interval_ms": ["120000"]},
        {"wait_end_of_query": ["0"], "send_progress_in_http_headers": ["1"], "http_headers_progress_interval_ms": ["120000"]},
    ]


class TestSyncRequestTargetPath:
    """The sync request-target must normalize a valid but empty path to "/".

    urllib3 does this for direct requests but preserves the empty path in
    forwarding-proxy absolute-form, which some proxies reject. An explicit
    proxy_path must remain unchanged so path-based routing is unaffected.
    """

    @staticmethod
    def _sent_url(url):
        backend = make_sync_backend(url)
        backend.http.request = Mock(return_value=SimpleNamespace(status=200, headers={"Content-Length": "0"}))
        backend.request(b"SELECT 1", {"database": "db1"}, server_wait=False)
        (_method, sent_url), _kwargs = backend.http.request.call_args
        return sent_url

    def test_bare_authority_gets_slash(self):
        assert self._sent_url("http://localhost:8123") == "http://localhost:8123/?database=db1"

    def test_explicit_proxy_path_untouched(self):
        assert self._sent_url("http://localhost:8123/clickhouse") == "http://localhost:8123/clickhouse?database=db1"

    def test_ping_normalizes_trailing_proxy_path_slash(self):
        backend = make_sync_backend("http://localhost:8123/clickhouse/")
        backend.http.request = Mock(return_value=SimpleNamespace(status=200))

        assert backend.ping() is True
        assert backend.http.request.call_args.args[:2] == ("GET", "http://localhost:8123/clickhouse/ping")

    @pytest.mark.parametrize(("timeout", "expected"), [(None, 3), (0.5, 0.5), (12, 12)])
    def test_ping_timeout(self, timeout, expected):
        backend = make_sync_backend()
        backend.http.request = Mock(return_value=SimpleNamespace(status=200))

        assert backend.ping(timeout) is True
        assert backend.http.request.call_args.kwargs["timeout"] == expected


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "headers",
    [
        {"X-ClickHouse-Summary": "{}"},
        {"Content-Length": "0"},
        {"Transfer-Encoding": "chunked"},
        {"X-ClickHouse-Progress": "{}", "Content-Length": "0"},
        {"X-ClickHouse-Summary": "{}", "Connection": "close"},
        {"Connection": "close"},
    ],
)
def test_sync_accepts_completed_response_headers(stream, headers):
    backend = make_sync_backend()
    response = HTTPResponse(status=200, headers=headers, preload_content=False)
    backend.http.request.return_value = response

    assert backend.request(b"SELECT 13", {}, stream=stream) is response


@pytest.mark.parametrize(
    "status, headers, method", [(200, {}, "HEAD"), (503, {}, "POST"), (200, {"X-ClickHouse-Exception-Code": "79"}, "POST")]
)
def test_sync_incomplete_header_check_preserves_head_and_http_errors(status, headers, method):
    backend = make_sync_backend()
    response = HTTPResponse(status=status, headers=headers, preload_content=False)
    backend.http.request.return_value = response
    backend.error_handler = Mock(side_effect=OperationalError("server error"))

    if method == "HEAD":
        assert backend.request(b"", {}, method=method) is response
    else:
        with pytest.raises(OperationalError, match="server error"):
            backend.request(b"INSERT INTO target SELECT 13", {}, method=method)
        if status == 503:
            backend.error_handler.assert_called_once_with(response, True)
        else:
            backend.error_handler.assert_called_once_with(response)


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("show_errors", [True, False, "scrub"])
def test_sync_incomplete_headers_close_release_and_clear_session(stream, show_errors):
    backend = make_sync_backend("http://private-host:8123")
    backend.show_clickhouse_errors = show_errors
    response = HTTPResponse(status=200, headers={"X-ClickHouse-Progress": "{}"}, preload_content=False)
    response.close = Mock()
    response.release_conn = Mock()
    backend.http.request.return_value = response

    with pytest.raises(OperationalError) as error:
        backend.request(b"INSERT INTO target SELECT 13", {"session_id": "user_1"}, stream=stream)

    response.close.assert_called_once()
    response.release_conn.assert_called_once()
    assert backend._active_session is None
    assert backend.http.request.call_count == 1
    assert ("private-host" in str(error.value)) == (show_errors is True)


@pytest.mark.parametrize("retries, expected_attempts", [(0, 2), (3, 4)])
@pytest.mark.parametrize("rebuild", [False, True])
def test_sync_incomplete_headers_retry_budget_and_body_rebuild(monkeypatch, retries, expected_attempts, rebuild):
    backend = make_sync_backend()
    response = Mock(status=200, headers={})
    backend.http.request.return_value = response
    monkeypatch.setattr("clickhouse_connect.driver._backend.http_sync.time.sleep", lambda _: None)
    body = iter([b"13"]) if rebuild else b"SELECT 13"
    retry_body = Mock(return_value=iter([b"79"])) if rebuild else None

    with pytest.raises(OperationalError, match="response headers completed"):
        backend.request(body, {}, retries=retries, retryable=True, retry_body=retry_body)

    assert backend.http.request.call_count == expected_attempts
    assert response.close.call_count == expected_attempts
    assert response.release_conn.call_count == expected_attempts
    if retry_body is not None:
        assert retry_body.call_count == expected_attempts - 1


def test_sync_incomplete_headers_do_not_replay_consumed_body(monkeypatch):
    backend = make_sync_backend()
    backend.http.request.return_value = Mock(status=200, headers={})
    monkeypatch.setattr("clickhouse_connect.driver._backend.http_sync.time.sleep", lambda _: None)

    with pytest.raises(OperationalError):
        backend.request(iter([b"13"]), {}, retryable=True)

    assert backend.http.request.call_count == 1


class TestAsyncRequestTargetPath:
    """The async request-target must normalize only an empty path to "/"."""

    @staticmethod
    async def _sent_url(url):
        backend = make_async_backend(url)
        response = SimpleNamespace(status=200, headers={})
        backend.session = SimpleNamespace(closed=False, request=AsyncMock(return_value=response))
        await backend.request(b"SELECT 1", {"database": "db1"}, server_wait=False)
        _args, kwargs = backend.session.request.call_args
        return kwargs["url"], kwargs["params"]

    @pytest.mark.parametrize(
        ("url", "expected_url"),
        [
            ("http://localhost:8123", "http://localhost:8123/"),
            ("http://localhost:8123/clickhouse", "http://localhost:8123/clickhouse"),
            ("http://localhost:8123/clickhouse/", "http://localhost:8123/clickhouse/"),
        ],
    )
    @pytest.mark.asyncio
    async def test_request_target(self, url, expected_url):
        sent_url, params = await self._sent_url(url)
        assert sent_url == expected_url
        assert params == {"database": "db1"}

    @pytest.mark.asyncio
    async def test_ping_normalizes_trailing_proxy_path_slash(self):
        class ResponseContext:
            async def __aenter__(self):
                return SimpleNamespace(status=200, read=AsyncMock(return_value=b"Ok.\n"))

            async def __aexit__(self, exc_type, exc_value, traceback):
                return False

        backend = make_async_backend("http://localhost:8123/clickhouse/")
        get = Mock(return_value=ResponseContext())
        backend.session = SimpleNamespace(closed=False, get=get)

        assert await backend.ping() is True
        assert get.call_args.args == ("http://localhost:8123/clickhouse/ping",)

    @pytest.mark.parametrize(("timeout", "expected"), [(None, 3.0), (0.5, 0.5), (12, 12)])
    @pytest.mark.asyncio
    async def test_ping_timeout(self, timeout, expected):
        class ResponseContext:
            async def __aenter__(self):
                return SimpleNamespace(status=200, read=AsyncMock(return_value=b"Ok.\n"))

            async def __aexit__(self, exc_type, exc_value, traceback):
                return False

        backend = make_async_backend()
        get = Mock(return_value=ResponseContext())
        backend.session = SimpleNamespace(closed=False, get=get)

        assert await backend.ping(timeout) is True
        assert get.call_args.kwargs["timeout"].total == expected

    @pytest.mark.parametrize("timeout", [0, -0.5, float("nan")])
    @pytest.mark.asyncio
    async def test_ping_rejects_nonpositive_timeout(self, timeout):
        backend = make_async_backend()
        response_context = AsyncMock()
        response_context.__aenter__.return_value = SimpleNamespace(status=200)
        session = SimpleNamespace(closed=False, get=Mock(return_value=response_context))
        lease = Mock(session=session, _owner_loop=asyncio.get_running_loop())
        backend.session_lease = lease
        backend.session_lock = AsyncMock()

        with pytest.raises(ProgrammingError, match="timeout must be greater than zero"):
            await backend.ping(timeout)

        backend.session_lock.__aenter__.assert_not_awaited()
        lease.acquire.assert_not_called()
        session.get.assert_not_called()


@pytest.mark.parametrize("data_type", [bytes, bytearray, memoryview])
@pytest.mark.filterwarnings("error::ResourceWarning")
@pytest.mark.asyncio
async def test_async_large_multipart_upload_streams_and_retries(monkeypatch, data_type):
    file_data = b"13,79\n" * 200_000
    attempts = []

    async def send(**kwargs):
        kwargs["url"] = URL(kwargs["url"])
        request = aiohttp.ClientRequest(**kwargs)
        writer = SimpleNamespace(write=AsyncMock())
        await request.body.write(writer)
        chunks = [call.args[0] for call in writer.write.call_args_list]
        body = b"".join(chunks)
        assert max(map(len, chunks)) < len(file_data)
        assert request.headers["Content-Length"] == str(len(body))
        assert "Transfer-Encoding" not in request.headers
        message = BytesParser(policy=policy.default).parsebytes(f"Content-Type: {request.headers['Content-Type']}\r\n\r\n".encode() + body)
        attempts.append(list(message.iter_parts()))
        if len(attempts) == 1:
            raise aiohttp.ServerDisconnectedError("stale connection")
        return SimpleNamespace(status=200, headers={})

    backend = make_async_backend()
    backend.session = SimpleNamespace(closed=False, request=send)
    monkeypatch.setattr(common, "get_setting", lambda name: None)

    response = await backend.request(
        None,
        {},
        files={
            "points": ("points.csv", data_type(file_data), "text/csv"),
            "empty": ("empty.bin", b""),
            "query": (None, "SELECT * FROM points"),
            "param_id": "13",
        },
    )
    release_lease(response)

    assert len(attempts) == 2
    for parts in attempts:
        assert [
            (
                part.get_param("name", header="Content-Disposition"),
                part.get_filename(),
                part.get_content_type(),
                part.get_payload(decode=True),
            )
            for part in parts
        ] == [
            ("points", "points.csv", "text/csv", file_data),
            ("empty", "empty.bin", "application/octet-stream", b""),
            ("query", None, "text/plain", b"SELECT * FROM points"),
            ("param_id", None, "text/plain", b"13"),
        ]


class TestAsyncSessionLoop:
    @staticmethod
    def _session():
        return SimpleNamespace(closed=False, request=AsyncMock(return_value=SimpleNamespace(status=200, headers={})))

    def test_request_rejects_session_from_another_event_loop(self):
        backend = make_async_backend()
        run_in_new_loop(self._bind_session(backend))

        with pytest.raises(ProgrammingError, match="owning event loop") as exc_info:
            run_in_new_loop(backend.request(b"SELECT 1", {}, server_wait=False))
        assert "current event loop" in str(exc_info.value)

    def test_ping_returns_false_for_session_from_another_event_loop(self):
        backend = make_async_backend()
        run_in_new_loop(self._bind_session(backend))

        assert run_in_new_loop(backend.ping()) is False

    @pytest.mark.asyncio
    async def test_missing_session_error_explains_how_to_reopen(self):
        backend = make_async_backend()

        with pytest.raises(ProgrammingError, match=r"await client\._initialize\(\).+reopen"):
            await backend.request(b"SELECT 1", {}, server_wait=False)

    @pytest.mark.asyncio
    async def test_session_closed_while_waiting_for_lock_uses_reopen_error(self):
        backend = make_async_backend()
        backend.session = self._session()
        await backend.session_lock.acquire()
        request = asyncio.create_task(backend.request(b"SELECT 1", {}, server_wait=False))
        await asyncio.sleep(0)

        backend.session_lease = None
        backend.session_lock.release()

        with pytest.raises(ProgrammingError, match=r"await client\._initialize\(\).+reopen"):
            await request

    @pytest.mark.asyncio
    async def test_request_rechecks_session_loop_while_holding_lock(self):
        backend = make_async_backend()
        backend.session = self._session()
        await backend.session_lock.acquire()
        request = asyncio.create_task(backend.request(b"SELECT 1", {}, server_wait=False))
        await asyncio.sleep(0)

        backend.session = self._session()
        backend.session_lease._owner_loop = object()
        backend.session_lock.release()

        with pytest.raises(ProgrammingError, match="current event loop"):
            await request

    @pytest.mark.asyncio
    async def test_ping_rechecks_session_loop_while_holding_lock(self):
        backend = make_async_backend()
        backend.session = self._session()
        await backend.session_lock.acquire()
        ping = asyncio.create_task(backend.ping())
        await asyncio.sleep(0)

        backend.session = self._session()
        backend.session_lease._owner_loop = object()
        backend.session_lock.release()

        assert await ping is False

    @classmethod
    async def _bind_session(cls, backend):
        backend.session = cls._session()


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
@pytest.mark.parametrize("failure", ["disconnect", 429, 503, 504])
@pytest.mark.parametrize(
    "data, params, form, expected_retry",
    [
        (b"SELECT 13", {}, None, True),
        (b"INSERT INTO target SELECT 13", {}, None, False),
        (None, {"query": "SELECT 13"}, None, True),
        (None, {"query": "TRUNCATE TABLE target"}, None, False),
        (None, {}, {"query": "SELECT 13"}, True),
        (None, {}, {"query": "INSERT INTO target SELECT 13"}, False),
        (b"SELECT 13", {"query": "INSERT INTO target"}, None, False),
        (b"PARALLEL WITH INSERT INTO target SELECT 79", {"query": "SELECT 13"}, None, False),
        (None, {"query": "INSERT INTO target"}, {"query": "SELECT 13"}, False),
    ],
)
async def test_legacy_request_retry_policy(monkeypatch, transport, failure, data, params, form, expected_retry):
    backend = make_sync_backend() if transport == "sync" else make_async_backend()
    success = SimpleNamespace(status=200, headers={"Content-Length": "0"})
    if failure == "disconnect":
        if transport == "sync":
            first = HTTPError("connection closed")
            first.__cause__ = ConnectionResetError("connection closed")
        else:
            first = aiohttp.ServerDisconnectedError("connection closed")
    else:
        first = SimpleNamespace(status=failure, headers={}, close=Mock())
    kwargs = {"retries": 2}
    sleep = Mock() if transport == "sync" else AsyncMock()
    if transport == "sync":
        sender = Mock(side_effect=[first, success])
        backend.http.request = sender
        backend.error_handler = Mock(side_effect=OperationalError("request rejected"))
        kwargs["fields"] = form
        monkeypatch.setattr("clickhouse_connect.driver._backend.http_sync.time.sleep", sleep)
    else:
        sender = AsyncMock(side_effect=[first, success])
        backend.session = SimpleNamespace(closed=False, request=sender)
        backend.error_handler = AsyncMock(side_effect=OperationalError("request rejected"))
        kwargs["files"] = {key: (None, value) for key, value in form.items()} if form else None
        monkeypatch.setattr("clickhouse_connect.driver._backend.http_async.asyncio.sleep", sleep)

    async def request():
        if transport == "sync":
            return backend.request(data, params, **kwargs)
        return await backend.request(data, params, **kwargs)

    if expected_retry:
        response = await request()
        assert response is success
        release_lease(response)
    else:
        with pytest.raises(OperationalError):
            await request()
    assert sender.call_count == (2 if expected_retry else 1)
    if expected_retry:
        sleep.assert_called_once_with(0.1)
        if failure != "disconnect":
            first.close.assert_called_once_with()
    else:
        sleep.assert_not_called()
        if failure != "disconnect":
            first.close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
@pytest.mark.parametrize("status", [429, 503, 504])
@pytest.mark.parametrize("retries", [0, 2])
@pytest.mark.parametrize("stream", [False, True])
async def test_status_retry_backoff_and_cleanup_respect_budget(monkeypatch, transport, status, retries, stream):
    backend = make_sync_backend() if transport == "sync" else make_async_backend()
    responses = [SimpleNamespace(status=status, headers={}, close=Mock()) for _ in range(retries + 1)]
    sleep = Mock() if transport == "sync" else AsyncMock()
    if transport == "sync":
        backend.http.request.side_effect = responses
        backend.error_handler = Mock(side_effect=OperationalError("retry budget exhausted"))
        monkeypatch.setattr("clickhouse_connect.driver._backend.http_sync.time.sleep", sleep)
        with pytest.raises(OperationalError, match="retry budget exhausted"):
            backend.request(b"SELECT 13", {}, retries=retries, stream=stream)
        assert backend.http.request.call_count == retries + 1
    else:
        sender = AsyncMock(side_effect=responses)
        backend.session = SimpleNamespace(closed=False, request=sender)
        backend.error_handler = AsyncMock(side_effect=OperationalError("retry budget exhausted"))
        monkeypatch.setattr("clickhouse_connect.driver._backend.http_async.asyncio.sleep", sleep)
        with pytest.raises(OperationalError, match="retry budget exhausted"):
            await backend.request(b"SELECT 13", {}, retries=retries, stream=stream)
        assert sender.call_count == retries + 1

    assert [args[0] for args, _ in sleep.call_args_list] == [0.1 * attempt for attempt in range(1, retries + 1)]
    for response in responses[:-1]:
        response.close.assert_called_once_with()
    responses[-1].close.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
async def test_client_query_prefix_disables_read_retry(transport):
    backend = make_sync_backend() if transport == "sync" else make_async_backend()
    if transport == "sync":
        error = HTTPError("connection closed")
        error.__cause__ = ConnectionResetError("connection closed")
        sender = Mock(side_effect=[error, SimpleNamespace(status=200, headers={})])
        backend.http.request = sender
        backend.params["query"] = "INSERT INTO target"
        with pytest.raises(OperationalError):
            backend.execute_raw_query("SELECT 13", {}, None, RUNTIME, None)
    else:
        sender = AsyncMock(side_effect=[aiohttp.ServerDisconnectedError(), SimpleNamespace(status=200, headers={})])
        backend.session = SimpleNamespace(closed=False, request=sender)
        backend.client_settings["query"] = "INSERT INTO target"
        with pytest.raises(OperationalError):
            await backend.execute_raw_query("SELECT 13", {}, None, RUNTIME, None)
    assert sender.call_count == 1


INSERT_SUMMARY_HEADERS = {"X-ClickHouse-Query-Id": "query_1", "X-ClickHouse-Summary": '{"written_rows": "2"}'}


async def start_local_server(handler, method="POST", path="/"):
    app = web.Application()
    app.router.add_route(method, path, handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    return runner, f"http://127.0.0.1:{port}"


def make_live_backend(transport, url):
    if transport == "sync":
        return make_sync_backend(url, pool_manager=PoolManager(), timeout=Timeout(total=5))
    backend = make_async_backend(url, timeout=aiohttp.ClientTimeout(total=5))
    backend.ensure_session()
    return backend


async def run_insert(transport, backend, path):
    block = b"13\n79\n"
    if path == "raw":
        call = backend.execute_raw_insert
        args = ("target", None, block, "TSV", None, QueryRuntime(), None)
    else:
        call = backend.execute_data_insert
        context = SimpleNamespace(compression=None, transport_settings=None, insert_exception=None)
        retry_body = AsyncMock(return_value=block)
        args = (context, QueryRuntime(), block, retry_body)
    if transport == "async":
        return await call(*args)
    return await asyncio.to_thread(call, *args)


async def close_live_backend(transport, backend):
    if transport == "async":
        await backend.close()
    else:
        backend.http.clear()


async def assert_async_connections_released(backend):
    assert backend.session_lease._inflight == 0
    # aiohttp 3.9 can release the connection in a writer task's done callback.
    connector = backend.session.connector
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 1
    while connector._acquired and loop.time() < deadline:
        await asyncio.sleep(0)
    assert not connector._acquired


@pytest.mark.asyncio
@pytest.mark.parametrize("transport, path", [("async", "raw"), ("async", "data"), ("sync", "raw")])
async def test_insert_reads_response_body_and_reuses_connection(transport, path):
    peers = set()

    async def handler(request):
        await request.read()
        peers.add(request.transport.get_extra_info("peername"))
        # ClickHouse answers an insert with an empty chunked body. Its end can arrive after the headers.
        response = web.StreamResponse(headers=INSERT_SUMMARY_HEADERS)
        response.enable_chunked_encoding()
        await response.prepare(request)
        await asyncio.sleep(0.02)
        with contextlib.suppress(ConnectionResetError):
            await response.write_eof()
        return response

    runner, url = await start_local_server(handler)
    backend = make_live_backend(transport, url)
    try:
        for _ in range(3):
            assert await run_insert(transport, backend, path) == {"written_rows": "2", "query_id": "query_1"}
        assert len(peers) == 1
    finally:
        await close_live_backend(transport, backend)
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("transport, path", [("async", "raw"), ("async", "data"), ("sync", "raw")])
async def test_insert_disconnect_during_response_body_raises(transport, path):
    async def handler(request):
        await request.read()
        response = web.StreamResponse(headers=INSERT_SUMMARY_HEADERS)
        response.enable_chunked_encoding()
        await response.prepare(request)
        await response.write(b"partial")
        request.transport.abort()
        return response

    runner, url = await start_local_server(handler)
    backend = make_live_backend(transport, url)
    try:
        with pytest.raises(OperationalError):
            await run_insert(transport, backend, path)
        if transport == "async":
            await assert_async_connections_released(backend)
    finally:
        await close_live_backend(transport, backend)
        await runner.cleanup()


@pytest.mark.asyncio
async def test_async_ping_reads_response_body_and_reuses_connection():
    peers = set()

    async def handler(request):
        peers.add(request.transport.get_extra_info("peername"))
        response = web.StreamResponse()
        response.enable_chunked_encoding()
        await response.prepare(request)
        await response.write(b"Ok.\n")
        await asyncio.sleep(0.02)
        with contextlib.suppress(ConnectionResetError):
            await response.write_eof()
        return response

    runner, url = await start_local_server(handler, method="GET", path="/ping")
    backend = make_live_backend("async", url)
    try:
        for _ in range(3):
            assert await backend.ping()
        assert len(peers) == 1
    finally:
        await close_live_backend("async", backend)
        await runner.cleanup()


@pytest.mark.asyncio
async def test_async_ping_disconnect_during_response_body_returns_false():
    async def handler(request):
        response = web.StreamResponse()
        response.enable_chunked_encoding()
        await response.prepare(request)
        await response.write(b"Ok")
        request.transport.abort()
        return response

    runner, url = await start_local_server(handler, method="GET", path="/ping")
    backend = make_live_backend("async", url)
    try:
        assert await backend.ping() is False
        await assert_async_connections_released(backend)
    finally:
        await close_live_backend("async", backend)
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["raw", "data"])
async def test_async_insert_cancelled_during_body_read_releases_connection(monkeypatch, path):
    finish_body = asyncio.Event()
    read_started = asyncio.Event()
    original_read = aiohttp.ClientResponse.read

    async def tracked_read(response):
        read_started.set()
        return await original_read(response)

    async def handler(request):
        await request.read()
        response = web.StreamResponse(headers=INSERT_SUMMARY_HEADERS)
        response.enable_chunked_encoding()
        await response.prepare(request)
        await finish_body.wait()
        with contextlib.suppress(ConnectionResetError):
            await response.write_eof()
        return response

    monkeypatch.setattr(aiohttp.ClientResponse, "read", tracked_read)
    runner, url = await start_local_server(handler)
    backend = make_live_backend("async", url)
    insert = asyncio.create_task(run_insert("async", backend, path))
    read_waiter = asyncio.create_task(read_started.wait())
    try:
        await asyncio.wait({insert, read_waiter}, timeout=5, return_when=asyncio.FIRST_COMPLETED)
        if insert.done():
            insert.result()
        assert read_started.is_set()
        insert.cancel()
        with pytest.raises(asyncio.CancelledError):
            await insert
        await assert_async_connections_released(backend)
    finally:
        finish_body.set()
        insert.cancel()
        read_waiter.cancel()
        await asyncio.gather(insert, read_waiter, return_exceptions=True)
        await close_live_backend("async", backend)
        await runner.cleanup()


EXCEPTION_TAG = "osgtueedaufafzsj"
THROW_IF_ERROR = (
    "Code: 395. DB::Exception: failure at row 10000: while executing 'FUNCTION throwIf(...)'. "
    "(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.11.7.10 (official build))"
)
ROWS_BEFORE_FAILURE = [b"".join(b"%d\n" % n for n in range(start, start + 1000)) for start in range(0, 10000, 1000)]


def tagged_exception_block(tag=EXCEPTION_TAG, message=THROW_IF_ERROR):
    return f"__exception__\r\n{tag}\r\n{message}\n{len(message)} {tag}\r\n__exception__\r\n".encode()


async def start_cut_off_server(chunks, exception_tag=EXCEPTION_TAG):
    """Answer like ClickHouse when a query fails after the first rows: HTTP 200, the rows in
    chunked encoding, then the connection closes without the last chunk."""

    async def handle(reader, writer):
        head = await reader.readuntil(b"\r\n\r\n")
        lengths = [int(line.split(b":")[1]) for line in head.split(b"\r\n") if line.lower().startswith(b"content-length:")]
        await reader.readexactly(lengths[0] if lengths else 0)
        headers = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-ClickHouse-Format: TabSeparated\r\n"
        if exception_tag:
            headers += f"X-ClickHouse-Exception-Tag: {exception_tag}\r\n".encode()
        writer.write(headers + b"\r\n")
        for chunk in chunks:
            writer.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    return server, f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def run_command(transport, backend):
    args = ("SELECT 13", {}, None, None, QueryRuntime(), None)
    if transport == "async":
        return await backend.execute_command(*args)
    return await asyncio.to_thread(backend.execute_command, *args)


def read_raw_stream(backend, method):
    stream = backend.execute_raw_stream("SELECT 13", {}, None, QueryRuntime(), None)
    received = []
    try:
        if method == "iterate":
            for line in stream:
                received.append(line)
        elif method == "read":
            received.append(stream.read())
        elif method == "read_amt":
            while chunk := stream.read(1000):
                received.append(chunk)
        elif method == "read_prefix_then_rest":
            received.append(stream.read(13))
            received.append(stream.read())
        else:
            for chunk in stream.stream(4096):
                received.append(chunk)
    finally:
        stream.close()
    return b"".join(received)


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
async def test_command_reports_server_error_after_first_rows(transport):
    server, url = await start_cut_off_server([*ROWS_BEFORE_FAILURE, tagged_exception_block()])
    backend = make_live_backend(transport, url)
    try:
        with pytest.raises(StreamFailureError) as exc_info:
            await run_command(transport, backend)
    finally:
        await close_live_backend(transport, backend)
        server.close()
        await server.wait_closed()
    assert exc_info.value.code == 395
    assert exc_info.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
    assert str(exc_info.value) == THROW_IF_ERROR
    assert isinstance(exc_info.value.__cause__, ProtocolError if transport == "sync" else aiohttp.ClientPayloadError)


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
@pytest.mark.parametrize(
    "chunks, exception_tag",
    [
        (ROWS_BEFORE_FAILURE, EXCEPTION_TAG),
        ([*ROWS_BEFORE_FAILURE, tagged_exception_block(tag="anothertagvalue1")], EXCEPTION_TAG),
        ([*ROWS_BEFORE_FAILURE, tagged_exception_block()], None),
    ],
    ids=["no_block", "other_tag", "no_tag_header"],
)
async def test_command_cut_off_without_server_error_stays_transport_error(transport, chunks, exception_tag):
    server, url = await start_cut_off_server(chunks, exception_tag)
    backend = make_live_backend(transport, url)
    try:
        with pytest.raises(OperationalError) as exc_info:
            await run_command(transport, backend)
    finally:
        await close_live_backend(transport, backend)
        server.close()
        await server.wait_closed()
    assert type(exc_info.value) is OperationalError
    assert exc_info.value.code is None


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["iterate", "read", "read_amt", "read_prefix_then_rest", "stream"])
async def test_sync_raw_stream_reports_server_error_after_first_rows(method):
    server, url = await start_cut_off_server([*ROWS_BEFORE_FAILURE, tagged_exception_block()])
    backend = make_live_backend("sync", url)
    try:
        with pytest.raises(StreamFailureError) as exc_info:
            await asyncio.to_thread(read_raw_stream, backend, method)
    finally:
        await close_live_backend("sync", backend)
        server.close()
        await server.wait_closed()
    assert exc_info.value.code == 395
    assert exc_info.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
    assert str(exc_info.value) == THROW_IF_ERROR
    assert isinstance(exc_info.value.__cause__, ProtocolError)


@pytest.mark.asyncio
async def test_sync_raw_stream_cut_off_without_server_error_keeps_transport_error():
    server, url = await start_cut_off_server(ROWS_BEFORE_FAILURE)
    backend = make_live_backend("sync", url)
    try:
        with pytest.raises(ProtocolError):
            await asyncio.to_thread(read_raw_stream, backend, "iterate")
    finally:
        await close_live_backend("sync", backend)
        server.close()
        await server.wait_closed()


@pytest.mark.asyncio
async def test_sync_raw_stream_reads_complete_body():
    async def handler(_request):
        return web.Response(body=b"".join(ROWS_BEFORE_FAILURE), headers={"X-ClickHouse-Exception-Tag": EXCEPTION_TAG})

    runner, url = await start_local_server(handler)
    backend = make_live_backend("sync", url)
    try:
        data = await asyncio.to_thread(read_raw_stream, backend, "iterate")
    finally:
        await close_live_backend("sync", backend)
        await runner.cleanup()
    assert data == b"".join(ROWS_BEFORE_FAILURE)


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["sync", "async"])
async def test_command_server_error_after_first_rows_follows_show_clickhouse_errors(transport):
    server, url = await start_cut_off_server([*ROWS_BEFORE_FAILURE, tagged_exception_block()])
    backend = make_live_backend(transport, url)
    backend.show_clickhouse_errors = False
    try:
        with pytest.raises(StreamFailureError) as exc_info:
            await run_command(transport, backend)
    finally:
        await close_live_backend(transport, backend)
        server.close()
        await server.wait_closed()
    assert exc_info.value.code == 395
    assert exc_info.value.name is None
    assert "failure at row" not in str(exc_info.value)
