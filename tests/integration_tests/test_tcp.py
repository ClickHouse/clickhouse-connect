import asyncio
import gc
import logging
import os
import select
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import sleep
from uuid import uuid4
from weakref import ref

import pytest
from numpy.testing import assert_array_equal
from pandas.testing import assert_frame_equal

from clickhouse_connect import common, get_async_client, get_client
from clickhouse_connect.datatypes.format import set_default_formats
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.exceptions import (
    DatabaseError,
    DataError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    StreamFailureError,
)
from clickhouse_connect.driver.external import ExternalData
from clickhouse_connect.driver.rustcodec import _RustNativeTransform
from clickhouse_connect.driver.streaming import ReadAheadSource
from clickhouse_connect.driver.summary import QuerySummary
from tests.helpers import PROJECT_ROOT_DIR
from tests.integration_tests.conftest import make_client_config

_TLS_HOST = "server1.clickhouse.test"
_CERT_DIR = Path(PROJECT_ROOT_DIR) / ".docker/clickhouse/single_node_tls/certificates"
_CA_CERT = str(_CERT_DIR / "ca.crt")


@pytest.fixture(scope="session")
def http_client(test_config, test_client, test_create_client):
    if test_config.interface == "http":
        yield test_client
    else:
        with test_create_client(interface="http") as client:
            yield client


@pytest.fixture
def tcp_port(test_config):
    core = pytest.importorskip("_ch_core")
    if getattr(core, "TCP_API_VERSION", None) != 1:
        pytest.skip("Requires TCP binding API 1")
    return test_config.tcp_port


@pytest.fixture
def tcp_factory(test_config, tcp_port):
    clients = []

    def create(**kwargs):
        kwargs.setdefault("port", tcp_port)
        kwargs.setdefault("native_codec", None)
        client = get_client(**make_client_config(test_config, interface="tcp", **kwargs))
        clients.append(client)
        return client

    yield create
    for client in clients:
        client.close()


@pytest.fixture(params=["python", "rust"])
def tcp(tcp_client_factory, request):
    return tcp_client_factory(native_codec=request.param)


@pytest.fixture
def tcp_client_factory(client_factory, tcp_port):
    def create(**kwargs):
        options = {"port": tcp_port, "native_codec": None}
        options.update(kwargs)
        return client_factory(interface="tcp", apply_test_settings=False, **options)

    return create


@pytest.fixture
def tcp_tls_factory(tcp_client_factory):
    if not coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_TLS", "False")):
        pytest.skip("TLS tests not enabled")

    def create(**kwargs):
        options = {"host": _TLS_HOST, "port": 10840, "database": "default", "secure": True}
        options.update(kwargs)
        return tcp_client_factory(**options)

    return create


@pytest.mark.local_only
@pytest.mark.parametrize(
    "options",
    [
        {"verify": False, "host": "127.0.0.1"},
        {"ca_cert": _CA_CERT},
        {"ca_cert": _CA_CERT, "host": "localhost", "server_host_name": _TLS_HOST},
    ],
    ids=["unverified-ip", "ca", "override"],
)
def test_tcp_tls(tcp_tls_factory, call, consume_stream, options):
    client = tcp_tls_factory(**options)
    assert client.uri.startswith("tcps://")
    assert call(client.ping)
    assert call(client.query, "SELECT 13").result_rows == [(13,)]
    rows = []
    consume_stream(call(client.query_rows_stream, "SELECT number FROM numbers(3)"), rows.append)
    assert rows == [(0,), (1,), (2,)]


@pytest.mark.local_only
@pytest.mark.parametrize("options", [{"host": "localhost", "ca_cert": _CA_CERT}, {}], ids=["hostname", "untrusted-ca"])
def test_tcp_tls_verification_failure(tcp_tls_factory, options):
    with pytest.raises(OperationalError) as error:
        tcp_tls_factory(**options)
    assert isinstance(error.value.__cause__, ssl.SSLCertVerificationError)


@pytest.mark.local_only
def test_tcp_mutual_tls(tcp_tls_factory, call):
    client = tcp_tls_factory(
        username="cert_user",
        password="unused",
        ca_cert=_CA_CERT,
        client_cert=str(_CERT_DIR / "client.crt"),
        client_cert_key=str(_CERT_DIR / "client.key"),
    )
    assert call(client.command, "SELECT user()") == "cert_user"


def test_tcp_init(tcp_client_factory, call, http_client):
    client = tcp_client_factory()
    assert isinstance(client._transform, _RustNativeTransform)
    assert not client._transform.strict
    assert client.protocol_version == 54460
    assert client.server_version == http_client.server_version
    assert client.server_tz == http_client.server_tz
    for name in ("readonly", "max_threads", "max_block_size", "date_time_input_format"):
        assert client.server_settings[name] == http_client.server_settings[name]
    for name in ("date_time_input_format", "cast_string_to_dynamic_use_inference"):
        assert client.get_client_setting(name) == http_client.get_client_setting(name)
    sql = "SELECT dynamicType(CAST('2024-01-02' AS Dynamic))"
    assert call(client.command, sql) == http_client.command(sql) == "Date"
    assert call(client.ping)


def test_tcp_cloud_locked_setting(tcp_factory, test_config, monkeypatch):
    if not test_config.cloud:
        pytest.skip("Requires the Cloud log_queries setting constraint")
    tcp = tcp_factory()
    setting = tcp.server_settings["log_queries"]
    assert setting.readonly
    changed = 1 - int(setting.value)
    monkeypatch.setattr(common._common_settings["invalid_setting_action"], "value", "send")

    connection = tcp._backend._connection
    with pytest.raises(DatabaseError) as error:
        tcp.command("SELECT 13", settings={"log_queries": changed})
    assert error.value.code == 452
    assert tcp.command("SELECT 13") == 13
    assert tcp._backend._connection is not connection

    connection = tcp._backend._connection
    with pytest.raises(DatabaseError) as error:
        tcp.command(f"SET log_queries = {changed}")
    assert error.value.code == 452
    assert tcp.command("SELECT 79") == 79
    assert tcp._backend._connection is connection

    configured = tcp_factory(settings={"log_queries": setting.value})
    assert configured.command("SELECT 79") == 79


def test_tcp_cloud_idle_connection(tcp_factory, test_config):
    if not test_config.cloud or not coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_TCP_IDLE", "False")):
        pytest.skip("Requires the Cloud TCP idle check")
    tcp = tcp_factory(send_receive_timeout=30)
    assert tcp.uri.startswith("tcps://")
    assert tcp.command("SELECT 13") == 13
    connection = tcp._backend._connection
    time.sleep(400)
    assert tcp.command("SELECT 79") == 79
    assert tcp._backend._connection is connection


@pytest.mark.parametrize("native_codec", ["python", "rust"])
def test_tcp_query_codecs(tcp_client_factory, call, consume_stream, monkeypatch, native_codec):
    tcp = tcp_client_factory(native_codec=native_codec)
    core = pytest.importorskip("_ch_core")
    check_block_decoder = native_codec == "rust" and getattr(core, "TCP_BLOCK_API_VERSION", 0) >= 1
    decoded_blocks = 0
    if check_block_decoder:
        original = core.TcpBlockDecoder

        class ObservedDecoder:
            def __init__(self, *args):
                self.decoder = original(*args)

            def decode(self, block):
                nonlocal decoded_blocks
                assert isinstance(block, core.TcpBlock)
                decoded_blocks += 1
                return self.decoder.decode(block)

        monkeypatch.setattr(core, "TcpBlockDecoder", ObservedDecoder)

    sql = "SELECT toUInt32(number) AS n, toString(number) AS s FROM numbers(3)"
    assert call(tcp.query, sql).result_rows == [(0, "0"), (1, "1"), (2, "2")]
    if check_block_decoder:
        assert decoded_blocks > 0
    assert call(tcp.query, sql, query_formats={"String": "bytes"}).result_rows == [(0, b"0"), (1, b"1"), (2, b"2")]
    assert call(tcp.query_np, "SELECT toUInt32(number) FROM numbers(3)").dtype.name == "uint32"
    assert call(tcp.query_df, sql).to_dict(orient="list") == {"n": [0, 1, 2], "s": ["0", "1", "2"]}

    empty = call(tcp.query, "SELECT toUInt32(number) AS n FROM numbers(0)")
    assert empty.result_rows == []
    assert empty.column_names == ("n",)
    assert tuple(t.name for t in empty.column_types) == ("UInt32",)
    assert empty.query_id
    blocks = []
    consume_stream(call(tcp.query_row_block_stream, "SELECT toUInt32(number) AS n FROM numbers(0)"), blocks.append)
    assert blocks == []
    blocks = []
    decoded_before_stream = decoded_blocks
    consume_stream(call(tcp.query_np_stream, "SELECT toUInt32(number) FROM numbers(3)"), blocks.append)
    assert_array_equal(blocks[0], [[0], [1], [2]])
    if check_block_decoder:
        assert decoded_blocks > decoded_before_stream


@pytest.mark.parametrize("accessor", ["np_stream", "df_result", "pandas_context"])
@pytest.mark.parametrize("native_codec", ["python", "rust"])
def test_tcp_query_numpy_accessors(tcp_factory, http_client, accessor, native_codec):
    tcp = tcp_factory(native_codec=native_codec)
    sql = "SELECT number AS n, toString(number) AS s FROM numbers(11) SETTINGS max_block_size=3"

    def read(client):
        if accessor == "pandas_context":
            context = client.create_query_context(query=sql, use_numpy=True, as_pandas=True)
            result = client.query(context=context)
        else:
            result = client.query(sql, use_numpy=True)
        if client is tcp:
            assert result.summary.get("read_rows") == "11"
        if accessor == "np_stream":
            with result.np_stream as stream:
                return list(stream)
        return result.df_result

    expected = read(http_client)
    actual = read(tcp)
    if accessor == "np_stream":
        assert len(expected) > 1
        for actual_block, expected_block in zip(actual, expected, strict=True):
            assert actual_block.dtype == expected_block.dtype
            assert_array_equal(actual_block, expected_block)
    else:
        assert_frame_equal(actual, expected)


@pytest.mark.parametrize("read_as_stream", [False, True])
def test_tcp_unread_query_releases_connection(tcp_factory, read_as_stream):
    tcp = tcp_factory(native_codec="python")
    result = tcp.query("SELECT number FROM numbers(3)")
    assert result.summary["read_rows"] == "3"
    with ThreadPoolExecutor() as threads:
        try:
            assert threads.submit(tcp.command, "SELECT 13").result(timeout=5) == 13
        finally:
            tcp.close()
    if read_as_stream:
        with result.rows_stream as stream:
            assert list(stream) == [(0,), (1,), (2,)]
    else:
        assert result.result_rows == [(0,), (1,), (2,)]


def test_tcp_streams(tcp, call, client_mode, consume_stream):
    sql = "SELECT number FROM numbers(11) SETTINGS max_block_size=3"
    if client_mode == "sync":
        with tcp.query_rows_stream(sql) as stream:
            assert next(stream) == (0,)
            with pytest.raises(ProgrammingError):
                tcp.query("SELECT 13")
    else:

        async def exercise_stream():
            async with await tcp.query_rows_stream(sql) as stream:
                assert await anext(stream) == (0,)
                with pytest.raises(ProgrammingError):
                    await tcp.query("SELECT 13")

        call(exercise_stream)
    assert call(tcp.command, "SELECT 13") == 13
    rows = []
    consume_stream(call(tcp.query_row_block_stream, sql), rows.extend)
    assert rows == [(i,) for i in range(11)]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT '0013'",
        "SELECT number, number + 13 FROM numbers(3)",
        "SELECT toUInt32(number) FROM numbers(0)",
        "SELECT number AS format FROM numbers(2) ORDER BY format",
        "SELECT 'INTO OUTFILE x' AS format SETTINGS max_threads = 1",
        r"SELECT 'a\tb\nc\\d\0', NULL",
        "SELECT toFloat64(1e16)",
        "SELECT toFloat32(0.1), toFloat64(1e-20), toBool(1)",
        "SELECT toDateTime(13,'Asia/Tokyo'), [toDate('2024-01-02')]",
        "SELECT CAST(('user_1', 13), 'Tuple(a String, b Int64)'), map('user_1', 79, 'user_1', 13)",
        """SELECT CAST('{"a":{"k":"/ user_1"},"b":[1.5,"user_2"],"n":13}', 'JSON')""",
        """SELECT CAST('{"a":{"b":{"c":13},"b-c":79},"a-c":17,"a_z":19}', 'JSON')""",
        """SELECT CAST(
                '{"d":"2024-01-02","n":1.25,"u":"00000000-0000-0000-0000-000000000013","i":"1.2.3.4","f":[1.1]}',
                'JSON(d Date, n Decimal64(4), u UUID, i IPv4, f Array(Float32))'
            )""",
        "SELECT toDecimal128(0, 10), toDecimal64('0.0000001', 7), toDecimal32('1e5', 2)",
        "SELECT toDecimal32('1e5', 2)",
        """SELECT [toDecimal64('0.0000001', 7)], (toDecimal128(0, 10), 'user_1'),
                  [(toDecimal32('13.10', 2), NULL)], toNullable(toDecimal64('13.1300', 4))""",
        "SELECT CAST([(13, 'user_1'), (79, 'user_2')], 'Nested(n UInt8, s String)') SETTINGS flatten_nested=0",
        """SELECT CAST((1., 2.) AS Point), CAST([(1., 2.), (3., 4.)] AS Ring),
                  CAST([[(1., 2.), (3., 4.)]] AS Polygon), CAST([[[(1., 2.), (3., 4.)]]] AS MultiPolygon)""",
        "SELECT CAST(CAST((1., 2.) AS Point) AS Geometry)",
        "SELECT toFloat32(exp2(-96)), toFloat32(exp2(87)), toFloat32(exp2(90))",
        """SELECT toFloat64(-0.), inf, -inf, nan, 1e20, 1e21, 1e-6, 1e-7, toBFloat16(0.1),
                  [NULL, 1], CAST(toFloat32(0.1), 'SimpleAggregateFunction(max, Float32)')""",
    ],
)
def test_tcp_command(tcp_factory, http_client, sql):
    assert tcp_factory().command(sql) == http_client.command(sql)


def test_tcp_error_after_rows(tcp, call, consume_stream):
    sql = "SELECT throwIf(number = 70, 'boom') FROM numbers(100) SETTINGS max_block_size = 10"
    with pytest.raises(DatabaseError) as error:
        call(tcp.query, sql)
    assert type(error.value) is DatabaseError
    assert error.value.code == 395
    with pytest.raises(StreamFailureError):
        consume_stream(call(tcp.query_rows_stream, sql))
    assert call(tcp.command, "SELECT 13") == 13


def test_tcp_client_quota_key(tcp_factory):
    sql = "SELECT quota_key FROM system.processes WHERE query_id = queryID()"
    tcp = tcp_factory(settings={"quota_key": "user_1"})
    assert tcp.command(sql) == "user_1"
    tcp.set_client_setting("quota_key", "user_2")
    assert tcp.command(sql) == "user_2"


def test_tcp_session_and_errors(tcp_factory, test_db):
    tcp = tcp_factory()
    assert isinstance(tcp._transform, _RustNativeTransform)
    assert not tcp._transform.strict
    assert tcp.command("SELECT currentDatabase()") == test_db
    assert isinstance(tcp.command("SET max_block_size=123"), QuerySummary)
    with pytest.raises(DatabaseError) as error:
        tcp.query("SELECT tcp_missing_column")
    assert error.value.code == 47
    assert tcp.command("SELECT getSetting('max_block_size')") == 123
    for sql, settings, code in [
        ("SELECT tcp_missing_column", {"max_threads": 3}, 47),
        ("SELECT 13", {"tcp_unknown_setting": "13"}, 115),
        ("SELECT 13", {"max_threads": "invalid"}, 27),
    ]:
        tcp.command("SET max_block_size = 123")
        with pytest.raises(DatabaseError) as error:
            tcp.query(sql, settings=settings)
        assert error.value.code == code
        assert tcp.command("SELECT getSetting('max_block_size')") != 123
    for close in (tcp.close, tcp.close_connections):
        close()
        assert tcp.ping()
        assert tcp.command("SELECT currentDatabase()") == test_db


@pytest.mark.local_only
def test_tcp_per_call_custom_setting(tcp_client_factory, call, http_client):
    tcp = tcp_client_factory()
    sql = "SELECT getSetting('SQL_tcp_per_call')"
    settings = {"SQL_tcp_per_call": "it's a string"}
    call(tcp.command, "SET max_block_size = 123")
    assert call(tcp.query, sql, settings=settings).first_row == http_client.query(sql, settings=settings).first_row == ("it's a string",)
    assert call(tcp.command, "SELECT getSetting('max_block_size')") == 123


@pytest.mark.local_only
def test_tcp_per_call_overrides_profile_custom_setting(tcp_factory, test_client):
    user = f"tcp_setting_{uuid4().hex}"
    test_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS SQL_tcp_per_call = 'profile'")
    try:
        tcp = tcp_factory(username=user, password="", database=None, settings={"SQL_tcp_per_call": "client"})
        assert "SQL_tcp_per_call" in tcp.server_settings
        sql = "SELECT getSetting('SQL_tcp_per_call')"
        assert tcp.command(sql) == "client"
        assert tcp.command(sql, settings={"SQL_tcp_per_call": "call"}) == "call"
        assert tcp.command(sql) == "client"
    finally:
        test_client.command(f"DROP USER {user}")


@pytest.mark.parametrize("client_database", [None, "system"])
def test_tcp_use_changes_session_fallback(tcp_factory, test_client, client_database):
    tcp = tcp_factory(database=client_database)
    sql = "SELECT currentDatabase()"
    database = test_client.database
    assert isinstance(tcp.command(f"USE `{database}`"), QuerySummary)
    assert tcp.command(sql, use_database=client_database is None) == database
    if client_database:
        assert tcp.command(sql) == client_database
        assert tcp.command(sql, use_database=False) == database


def test_tcp_database_setting_precedence(tcp_factory, test_client):
    tcp = tcp_factory()
    tcp.set_client_setting("database", "system")
    sql = "SELECT currentDatabase()"
    assert tcp.command(sql) == test_client.database
    assert tcp.command(sql, settings={"database": "default"}) == "default"
    assert tcp.command(sql, use_database=False) == "system"


@pytest.mark.local_only
def test_tcp_user_default_database(tcp_factory, test_client):
    user = f"tcp_default_db_{uuid4().hex}"
    test_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password DEFAULT DATABASE system")
    try:
        test_client.command(f"GRANT SELECT ON default.* TO {user}")
        test_client.command(f"GRANT SHOW DATABASES ON system.* TO {user}")
        tcp = tcp_factory(username=user, password="", database=None)
        sql = "SELECT currentDatabase()"
        assert tcp.command(sql) == "system"
        assert tcp.command(sql, settings={"database": "default"}) == "default"
        assert tcp.command(sql) == "system"
    finally:
        test_client.command(f"DROP USER {user}")


def test_tcp_default_database_lookup_ignores_global_read_formats(tcp_factory):
    set_default_formats("String", "bytes")
    assert tcp_factory(database=None).command("SELECT 13") == 13


@pytest.mark.local_only
def test_tcp_reconnect_without_client_database(tcp_factory, test_client):
    database = f"tcp_reconnect_{uuid4().hex}"
    test_client.command(f"CREATE DATABASE {database}")
    try:
        tcp = tcp_factory(database=database)
        test_client.command(f"DROP DATABASE {database}")
        tcp.close_connections()
        tcp.command(f"CREATE DATABASE {database}", use_database=False)
        assert tcp.command("SELECT currentDatabase()") == database
    finally:
        test_client.command(f"DROP DATABASE IF EXISTS {database}")


def test_tcp_redial_learns_default_before_client_settings(tcp_factory):
    tcp = tcp_factory(database="system", settings={"offset": 1})
    default_db = tcp.command("SELECT currentDatabase()", settings={"offset": 0}, use_database=False)
    assert tcp.query("SELECT 13").result_rows == []
    tcp.close_connections()
    assert tcp.query("SELECT 13").result_rows == []
    assert tcp.command("SELECT currentDatabase()", settings={"offset": 0}, use_database=False) == default_db


@pytest.mark.local_only
def test_tcp_replays_bound_use_on_redial(tcp_factory, test_config, test_db):
    tcp = tcp_factory(database=None)
    with get_client(**make_client_config(test_config, interface="http", database=None)) as http:
        for client in (http, tcp):
            client.command("USE {db:Identifier}", parameters={"db": test_db})
            client.close_connections()
            assert client.command("SELECT currentDatabase()", use_database=False) == test_db


def test_tcp_replays_use_forms(tcp_client_factory, call):
    tcp = tcp_client_factory(database="default")
    sql = "SELECT currentDatabase()"
    call(tcp.command, r"USE DATABASE /* target */ `s\x79stem`")
    assert call(tcp.command, sql, use_database=False) == "system"
    call(tcp.close_connections)
    assert call(tcp.command, sql, use_database=False) == "system"
    assert call(tcp.command, sql) == "default"


def test_tcp_rejects_use_with_session_query_parameter(tcp_factory):
    tcp = tcp_factory(database="default")
    tcp.command("SET param_db = 'system'")
    with pytest.raises(NotSupportedError, match="USE with a session query parameter"):
        tcp.command("USE {db:Identifier}")
    assert tcp.command("SELECT currentDatabase(), {db:String}", use_database=False) == ["default", "system"]


@pytest.mark.local_only
def test_tcp_failed_database_replay_recovers(tcp_factory, test_client, caplog):
    tcp = tcp_factory(database=None)
    sql = "SELECT currentDatabase()"
    default_db = tcp.command(sql)
    database = f"tcp_replay_{uuid4().hex}"
    test_client.command(f"CREATE DATABASE `{database}`")
    try:
        tcp.command(f'USE "{database}"')
    finally:
        test_client.command(f"DROP DATABASE `{database}`")
    tcp.close_connections()
    assert tcp.ping()
    with pytest.raises(DatabaseError) as error:
        tcp.command(sql)
    assert type(error.value) is DatabaseError
    assert error.value.code == 81
    assert tcp.command(sql) == default_db
    assert sum(database in record.getMessage() for record in caplog.records if record.levelname == "WARNING") == 1


def test_tcp_parameters_and_summary(tcp_factory):
    tcp = tcp_factory()
    qid = str(uuid4())
    result = tcp.query(
        "SELECT {s:String} FROM numbers(79)",
        parameters={"s": "a\t'b"},
        settings={"query_id": qid, "max_block_size": 13},
    )
    assert result.result_rows == [("a\t'b",)] * 79
    assert result.query_id == qid
    assert int(result.summary["read_rows"]) == 79
    assert isinstance(result.summary["read_rows"], str)
    empty = tcp.query("SELECT number FROM numbers(0)", settings={"query_id": qid})
    assert empty.query_id == qid


def test_tcp_parameter_name_matching_setting(tcp_factory):
    tcp = tcp_factory()
    if not tcp.min_version("26.7"):
        pytest.skip("Requires ClickHouse 26.7 or later")
    assert tcp.query("SELECT {limit:UInt32}", parameters={"limit": 13}).result_rows == [(13,)]


@pytest.mark.local_only
@pytest.mark.parametrize(
    "sql,parameters,code",
    [
        ("SELECT {limit:UInt32}", {"limit": 13}, 26),
        ("SELECT {limit:String}", {"limit": "'13'"}, 27),
        ("SELECT {final:String}", {"final": "abc"}, 467),
    ],
    ids=["26", "27", "467"],
)
def test_tcp_old_server_parameter_collision_keeps_next_operation_working(tcp_client_factory, call, caplog, sql, parameters, code):
    tcp = tcp_client_factory(query_retries=0)
    if tcp.min_version("26.7"):
        pytest.skip("Requires a parameter name collision on ClickHouse before 26.7")

    for _ in range(2):
        with pytest.raises(DatabaseError) as error:
            call(tcp.query, sql, parameters=parameters)
        assert error.value.code == code
        assert call(tcp.command, "SELECT 79") == 79
    assert not any("liveness check" in message for message in caplog.messages)


def test_tcp_session_timezone(tcp_factory):
    tcp = tcp_factory(native_codec="python", settings={"session_timezone": "Asia/Tokyo"})
    result = tcp.query("SELECT toDateTime(0)", tz_mode="aware")
    assert result.first_row[0].hour == 9
    result = tcp.query(
        "SELECT toDateTime(0)",
        settings={"session_timezone": "America/New_York"},
        tz_mode="aware",
    )
    assert result.first_row[0].hour == 19
    assert tcp.query("SELECT toDateTime(0)", tz_mode="aware").first_row[0].hour == 9
    tcp.set_client_setting("session_timezone", "America/New_York")
    assert tcp.query("SELECT toDateTime(0)", tz_mode="aware").first_row[0].hour == 19


def test_tcp_client_setting_quoting(tcp_factory):
    comment = "user_1'\\n\t\n"
    tcp = tcp_factory(settings={"log_comment": comment, "additional_table_filters": {"numbers": "number = 13"}})
    sql = "SELECT getSetting('log_comment')"
    assert tcp.query(sql).first_row == (comment,)
    assert tcp.command("SELECT getSetting('additional_table_filters')") == "{'numbers':'number = 13'}"
    tcp.command("SET log_comment = 'user_2'")
    assert tcp.query(sql).first_row == ("user_2",)
    tcp.set_client_setting("log_comment", comment)
    assert tcp.query(sql).first_row == (comment,)


def test_tcp_authentication_error(tcp_factory):
    with pytest.raises(DatabaseError) as error:
        tcp_factory(username=f"tcp_missing_{uuid4().hex}")
    assert error.value.code == 516
    assert error.value.name is None


def test_tcp_client_setting_error(tcp_factory):
    with pytest.raises(DatabaseError) as error:
        tcp_factory(settings={"max_threads": "invalid"})
    assert error.value.code == 27


def test_tcp_client_readonly_allows_per_call_settings(tcp_factory):
    tcp = tcp_factory(settings={"readonly": 1})
    result = tcp.query("SELECT getSetting('readonly'), getSetting('max_threads')", settings={"max_threads": 13})
    assert result.first_row == (1, 13)
    assert tcp.command("SELECT getSetting('readonly')", settings={"readonly": 0}) == 0


@pytest.mark.parametrize("source", ["query", "client"])
def test_tcp_reserved_parameter_setting(tcp_factory, source):
    with pytest.raises(ProgrammingError, match="param_n is a reserved transport parameter"):
        if source == "query":
            tcp_factory().query("SELECT 13", settings={"param_n": 1})
        else:
            tcp_factory().set_client_setting("param_n", 1)


@pytest.mark.local_only
def test_tcp_readonly(tcp_factory, test_client, test_db):
    user = f"tcp_readonly_{uuid4().hex}"
    test_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS readonly=1")
    try:
        tcp = tcp_factory(username=user, password="", database="default")
        assert tcp.command("SELECT 79") == 79
        assert tcp.query("SELECT 13").result_rows == [(13,)]
    finally:
        test_client.command(f"DROP USER {user}")


@pytest.mark.local_only
@pytest.mark.parametrize(
    "compress,profile,level", [(True, "LZ4", logging.DEBUG), ("zstd", "LZ4", logging.WARNING), ("lz4", "ZSTD", logging.WARNING)]
)
def test_tcp_response_method_readonly(tcp_client_factory, call, client_mode, test_client, caplog, compress, profile, level):
    user = f"tcp_compression_{uuid4().hex}"
    test_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS readonly=1, network_compression_method='{profile}'")
    try:
        logger = TcpAsyncClient.__module__ if client_mode == "async" else TcpClient.__module__
        with caplog.at_level(logging.DEBUG, logger=logger):
            tcp = tcp_client_factory(username=user, password="", database="default", compress=compress)
            assert call(tcp.command, "SELECT upper(getSetting('network_compression_method'))") == profile
        levels = [
            record.levelno for record in caplog.records if record.name == logger and "network_compression_method" in record.getMessage()
        ]
        assert levels == [level]
    finally:
        test_client.command(f"DROP USER {user}")


@pytest.mark.local_only
@pytest.mark.parametrize("compress", [True, "zstd"], ids=["default", "explicit"])
def test_tcp_response_method_constraint(tcp_client_factory, call, client_mode, test_client, caplog, compress):
    user = f"tcp_compression_{uuid4().hex}"
    name = "network_compression_method"
    test_client.command(f"CREATE USER {user} IDENTIFIED WITH no_password SETTINGS {name} = 'LZ4' MIN 'LZ4' MAX 'LZ4'")
    try:
        options = {"username": user, "password": "", "database": "default", "compress": compress, "settings": {"max_threads": 3}}
        if compress == "zstd":
            with pytest.raises(DatabaseError) as error:
                tcp_client_factory(**options)
            assert error.value.code == 452
            return

        logger = f"clickhouse_connect.driver._backend.tcp_{client_mode}"
        caplog.clear()
        with caplog.at_level(logging.DEBUG, logger=logger):
            tcp = tcp_client_factory(**options)
            assert call(tcp.command, f"SELECT upper(getSetting('{name}'))") == "LZ4"
            assert call(tcp.command, "SELECT getSetting('max_threads')") == 3
        assert tcp.server_settings[name].readonly == 0
        assert tcp.get_client_setting(name) is None
        levels = [record.levelno for record in caplog.records if record.name == logger and name in record.getMessage()]
        assert levels == [logging.DEBUG]
        assert not any(record.levelno >= logging.WARNING for record in caplog.records if record.name.startswith("clickhouse_connect."))
    finally:
        test_client.command(f"DROP USER {user}")


@pytest.mark.local_only
def test_tcp_ddl_and_insert_text(tcp_factory, test_client):
    tcp = tcp_factory()
    table = f"tcp_{uuid4().hex}"
    assert isinstance(tcp.command(f"CREATE TABLE {table} (n UInt32) ENGINE = Memory"), QuerySummary)
    try:
        test_client.insert(table, [[13]])
        assert isinstance(tcp.command(f"INSERT INTO {table} VALUES (79)"), QuerySummary)
        assert tcp.query(f"INSERT INTO {table} SELECT 17").result_rows == []
        assert tcp.query(f"SELECT n FROM {table} ORDER BY n").result_rows == [(13,), (17,), (79,)]
        with pytest.raises(ProgrammingError):
            tcp.command(f"INSERT INTO {table} VALUES")
        assert tcp.command("SELECT 13") == 13
    finally:
        test_client.command(f"DROP TABLE {table}")


@pytest.mark.parametrize(
    "method,args,kwargs",
    [
        ("raw_query", ("SELECT 13",), {}),
        ("raw_stream", ("SELECT 13",), {}),
        ("raw_insert", (), {}),
        ("query", ("SELECT 13",), {"external_data": ExternalData(data=b"13", file_name="data", structure="n UInt8")}),
        ("command", ("SELECT 13",), {"data": b""}),
        ("set_access_token", ("token",), {}),
        ("query", ("SELECT 13",), {"settings": {"role": "default"}}),
        ("query", ("SELECT 13",), {"settings": {"quota_key": "user_1"}}),
        ("command", ("SELECT 13 AS a FORMAT JSONEachRow",), {}),
        ("command", ("SELECT 13 FORMAT TSV SETTINGS max_threads = 1",), {}),
        pytest.param("command", ('SELECT 13 FORMAT "JSON"',), {}, id="quoted-format"),
        ("command", ("SELECT 13 INTO OUTFILE 'user_1.tsv'",), {}),
        ("query", ("SELECT $value$",), {"parameters": {"$value$": b"\xff"}}),
    ],
)
def test_tcp_unsupported(tcp_factory, method, args, kwargs):
    tcp = tcp_factory()
    with pytest.raises(NotSupportedError, match="HTTP"):
        getattr(tcp, method)(*args, **kwargs)


@pytest.mark.parametrize(
    "sql,table",
    [
        ("SELECT $$ INTO OUTFILE 'user_1.tsv' $$", None),
        ("WITH 13 AS format SELECT format value", None),
        ("SELECT * FROM format t", "format"),
    ],
)
def test_tcp_command_without_output_clause(tcp_factory, http_client, sql, table):
    tcp = tcp_factory()
    if table is None:
        assert tcp.command(sql) == http_client.command(sql)
    else:
        tcp.command(f"CREATE TEMPORARY TABLE {table} ENGINE = Memory AS SELECT 13 AS n")
        assert tcp.command(sql) == 13


def test_tcp_arrow_refusal_is_selected_by_method(tcp_factory):
    tcp = tcp_factory()
    with pytest.raises(NotSupportedError, match="does not support Arrow queries"):
        tcp.query_arrow("SELECT 13")
    with pytest.raises(NotSupportedError, match="does not support raw queries"):
        tcp.raw_query("SELECT 13", fmt="Arrow")


@pytest.mark.parametrize(
    "sql,tcp_value,http_value",
    [
        (
            "SELECT toDateTime64('1970-01-01 00:00:13.123456789',9,'UTC')",
            "1970-01-01 00:00:13.123456",
            "1970-01-01 00:00:13.123456789",
        ),
        ("SELECT CAST((13, 'user_1') AS Dynamic)", r"(13, b\'user_1\')", "(13,'user_1')"),
        ("SELECT [CAST('-01:02:03' AS Time)]", "['-1 day, 22:57:57']", "['-01:02:03']"),
    ],
)
def test_tcp_command_spelling_limits(tcp_factory, http_client, sql, tcp_value, http_value):
    assert tcp_factory().command(sql) == tcp_value
    assert http_client.command(sql) == http_value


@pytest.fixture
def tcp_insert_table(table_context):
    table = f"tcp_insert_{uuid4().hex}"
    with table_context(table, ["id", "label"], ["UInt64", "String"]):
        yield table


@pytest.fixture
def observe_tcp_wire(monkeypatch):
    def observe(tcp):
        connection = tcp._backend._connection
        engine = connection.engine

        class ObservedEngine:
            def __init__(self):
                self.received = bytearray()
                self.sent = 0
                self.insert_events = []

            def feed(self, data):
                self.received.extend(data)
                events, error = engine.feed(data)
                self.insert_events.extend(kind for kind, _ in events if kind == "InsertSchema")
                return events, error

            def insert_data(self, data):
                self.insert_events.append("Data")
                engine.insert_data(data)

            def finish_insert(self):
                self.insert_events.append("Finish")
                engine.finish_insert()

            def take_output(self):
                data = engine.take_output()
                self.sent += len(data)
                return data

            def __getattr__(self, name):
                return getattr(engine, name)

        observed = ObservedEngine()
        monkeypatch.setattr(connection, "engine", observed)
        return observed

    return observe


@pytest.mark.local_only
@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
@pytest.mark.parametrize(
    "compress,method", [(False, None), (True, "ZSTD"), ("lz4", "LZ4"), ("zstd", "ZSTD")], ids=["off", "default", "lz4", "zstd"]
)
def test_tcp_engine_compression(tcp_client_factory, request, call, consume_stream, tls, compress, method, observe_tcp_wire):
    factory = request.getfixturevalue("tcp_tls_factory") if tls else tcp_client_factory
    tcp = factory(compress=compress, **({"ca_cert": _CA_CERT} if tls else {}))
    call(tcp.command, "CREATE TEMPORARY TABLE compression_data (id UInt64, label String) ENGINE = Memory")

    wire = observe_tcp_wire(tcp)
    payload_size = (1 << 20) + 80
    payload = "x" * payload_size
    stream = call(
        tcp.query_row_block_stream,
        f"SELECT number, if(number = 0, repeat('xx', {payload_size // 2}), 'short') FROM numbers(7)",
        settings={"max_block_size": 2},
    )
    blocks = []
    consume_stream(stream, blocks.append)
    assert len(blocks) > 1
    assert [row for block in blocks for row in block] == [(0, payload), *((n, "short") for n in range(1, 7))]

    received = len(wire.received)
    if method:
        has_zstd = b"\x28\xb5\x2f\xfd" in wire.received
        assert has_zstd == (method == "ZSTD")
        assert call(tcp.command, "SELECT upper(getSetting('network_compression_method'))") == method
    wire.sent = 0
    summary = call(
        tcp.insert,
        "compression_data",
        [(13, payload)],
        column_names=["id", "label"],
        column_type_names=None if tls else ["UInt64", "String"],
    )
    assert summary.written_rows == 1
    # Count Native traffic between the socket and engine, before TLS framing.
    if compress:
        assert 0 < received < payload_size // 10
        assert 0 < wire.sent < payload_size // 10
    else:
        assert received > payload_size
        assert wire.sent > payload_size
    assert call(tcp.query, "SELECT * FROM compression_data").result_rows == [(13, payload)]


@pytest.mark.local_only
def test_tcp_insert_blocks(tcp, call, tcp_insert_table):
    rows = [(13, "user_1"), (17, "user_2"), (79, "user_3")]
    query_id = str(uuid4())
    context = call(tcp.create_insert_context, tcp_insert_table, data=rows, settings={"query_id": query_id})
    context.block_row_count = 2

    summary = call(tcp.insert, context=context)

    assert summary.written_rows == len(rows)
    assert summary.query_id() == query_id
    assert summary.summary == {"written_rows": str(len(rows)), "query_id": query_id}
    assert call(tcp.query, f"SELECT id, label FROM {tcp_insert_table} ORDER BY id").result_rows == rows


@pytest.mark.local_only
def test_tcp_insert_df_matches_http(tcp, call, http_client, table_context):
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame(
        {
            "id": [13, 17, 79],
            "label": ["user_1", None, "user_3"],
            "score": [1.5, None, -2.25],
            "ts": pd.to_datetime(["2024-01-01 00:00:13", "2024-06-01 12:00:00", "1970-01-01 00:00:00"]),
            "tags": [[1, 2], [], [79]],
        }
    )
    columns = ["id", "label", "score", "ts", "tags"]
    types = ["UInt64", "Nullable(String)", "Nullable(Float64)", "DateTime('UTC')", "Array(Int32)"]
    tcp_table, http_table = f"tcp_df_{uuid4().hex}", f"http_df_{uuid4().hex}"
    with table_context(tcp_table, columns, types), table_context(http_table, columns, types):
        assert call(tcp.insert_df, tcp_table, df).written_rows == len(df)
        http_client.insert_df(http_table, df)
        select = "SELECT * FROM {} ORDER BY id"
        assert http_client.query(select.format(tcp_table)).result_rows == http_client.query(select.format(http_table)).result_rows


@pytest.mark.local_only
def test_tcp_insert_serialization_failure(tcp, call, tcp_insert_table):
    context = call(tcp.create_insert_context, tcp_insert_table, data=[(13, "user_1"), (None, "invalid")])
    context.block_row_count = 1

    with pytest.raises(DataError):
        call(tcp.insert, context=context)

    assert context.insert_exception is None
    if tcp.min_version("26.8"):
        assert call(tcp.command, f"SELECT count() FROM {tcp_insert_table}") == 0
    assert call(tcp.insert, data=[(79, "user_2")], context=context).written_rows == 1
    assert call(tcp.query, f"SELECT label FROM {tcp_insert_table} WHERE id = 79").result_rows == [("user_2",)]


@pytest.mark.local_only
def test_tcp_insert_schema_mismatch(tcp_client_factory, call, tcp_insert_table):
    tcp = tcp_client_factory()
    # The schema packet names the column id, without its SQL quotes.
    with pytest.raises(ProgrammingError, match="Insert schema mismatch"):
        call(tcp.insert, tcp_insert_table, [(13,)], column_names=["`id`"], column_type_names=["UInt64"])

    assert call(tcp.command, f"SELECT count() FROM {tcp_insert_table}") == 0


@pytest.mark.local_only
@pytest.mark.parametrize("source", ["types", "type-names", "context"])
def test_tcp_insert_schema_order(tcp_client_factory, call, tcp_insert_table, observe_tcp_wire, source):
    tcp = tcp_client_factory()
    rows = [(13, "user_1"), (79, "user_2")]
    context = call(tcp.create_insert_context, tcp_insert_table)
    engine = observe_tcp_wire(tcp)
    options = {
        "types": {"column_names": context.column_names, "column_types": context.column_types},
        "type-names": {"column_names": context.column_names, "column_type_names": ["UInt64", "String"]},
        "context": {"context": context},
    }[source]
    assert call(tcp.insert, tcp_insert_table, rows, **options).written_rows == len(rows)
    assert engine.insert_events == ["InsertSchema", "Data", "Finish"]
    assert call(tcp.query, f"SELECT * FROM {tcp_insert_table} ORDER BY id").result_rows == rows


def _after_insert_describe(tcp, client_mode, monkeypatch, action):
    describe = tcp.create_insert_context
    if client_mode == "async":

        async def alter(*args, **kwargs):
            context = await describe(*args, **kwargs)
            action()
            return context
    else:

        def alter(*args, **kwargs):
            context = describe(*args, **kwargs)
            action()
            return context

    monkeypatch.setattr(tcp, "create_insert_context", alter)


@pytest.mark.local_only
def test_tcp_pipelined_insert_pre_schema_error(tcp_client_factory, client_mode, call, tcp_insert_table, http_client, monkeypatch):
    tcp = tcp_client_factory(compress=False, send_receive_timeout=15)
    call(tcp.command, "CREATE TEMPORARY TABLE insert_session_data ENGINE = Memory AS SELECT 13 AS n")
    assert call(tcp.command, "SELECT n FROM insert_session_data") == 13

    def drop_table():
        http_client.command(f"DROP TABLE {tcp_insert_table} SYNC")

    _after_insert_describe(tcp, client_mode, monkeypatch, drop_table)
    with pytest.raises(DatabaseError) as error:
        call(tcp.insert, tcp_insert_table, [(13, "user_1")])
    assert error.value.code == 60
    assert call(tcp.command, "SELECT 79") == 79
    with pytest.raises(DatabaseError) as missing_temp_table:
        call(tcp.command, "SELECT n FROM insert_session_data")
    assert missing_temp_table.value.code == 60


@pytest.mark.local_only
@pytest.mark.parametrize("compress", [False, "lz4", "zstd"], ids=["off", "lz4", "zstd"])
def test_tcp_insert_server_exception(tcp_client_factory, call, tcp_insert_table, compress, observe_tcp_wire):
    tcp = tcp_client_factory(compress=compress, send_receive_timeout=15)
    connection = tcp._backend._connection
    context = call(
        tcp.create_insert_context,
        tcp_insert_table,
        column_names=["id"],
        column_type_names=["String"],
        data=[("13",), ("invalid",), ("79",)],
    )
    context.block_row_count = 1

    with pytest.raises(DatabaseError) as error:
        call(tcp.insert, context=context)

    assert error.value.code == 6
    assert call(tcp.command, "SELECT 79") == 79
    assert tcp._backend._connection is not connection
    if compress:
        assert call(tcp.command, "SELECT upper(getSetting('network_compression_method'))") == compress.upper()
        wire = observe_tcp_wire(tcp)
        payload_size = 1 << 16
        assert call(tcp.query, f"SELECT repeat('x', {payload_size})").first_row == ("x" * payload_size,)
        assert 0 < len(wire.received) < payload_size // 10


@pytest.mark.local_only
@pytest.mark.parametrize("tls", [False, True], ids=["plain", "tls"])
def test_tcp_recovers_after_idle_timeout(tcp_client_factory, request, call, client_mode, tls):
    factory = request.getfixturevalue("tcp_tls_factory") if tls else tcp_client_factory
    tcp = factory(settings={"idle_connection_timeout": 1}, query_retries=0, **({"ca_cert": _CA_CERT} if tls else {}))

    async def command(sql):
        result = tcp.command(sql)
        return await result if client_mode == "async" else result

    async def exercise():
        assert await command("SELECT 13") == 13
        connection = tcp._backend._connection
        # Keep the event loop from reading the idle close before reuse.
        sleep(1.5)
        sock = connection.writer.get_extra_info("socket") if client_mode == "async" else connection.sock
        assert select.select([sock], [], [], 10)[0]
        assert await command("SELECT 79") == 79
        assert tcp._backend._connection is not connection

    if client_mode == "async":
        call(exercise)
    else:
        asyncio.run(exercise())


@pytest.mark.local_only
def test_tcp_insert_pre_schema_error_keeps_temporary_table(tcp_client_factory, call):
    tcp = tcp_client_factory()
    call(tcp.command, "CREATE TEMPORARY TABLE insert_session_data ENGINE = Memory AS SELECT 13 AS n")

    with pytest.raises(DatabaseError) as error:
        call(tcp.insert, f"missing_{uuid4().hex}", [(None,)], column_names=["n"], column_type_names=["UInt8"])

    assert error.value.code == 60
    assert call(tcp.command, "SELECT n FROM insert_session_data") == 13


@pytest.mark.local_only
@pytest.mark.parametrize(
    "sql,parameters,code",
    [
        ("SELECT CAST('[foo]' AS Array(String))", None, 26),
        ("SELECT {value:UInt32}, CAST('[foo]' AS Array(String))", {"value": 13}, 26),
    ],
    ids=["cast", "parameterized-cast"],
)
def test_tcp_sql_error_keeps_temporary_table(tcp_client_factory, call, sql, parameters, code):
    tcp = tcp_client_factory()
    call(tcp.command, "CREATE TEMPORARY TABLE query_session_data ENGINE = Memory AS SELECT 13 AS n")

    with pytest.raises(DatabaseError) as error:
        call(tcp.query, sql, parameters=parameters)

    assert error.value.code == code
    assert call(tcp.command, "SELECT n FROM query_session_data") == 13


@pytest.mark.local_only
@pytest.mark.parametrize("tcp_first", [False, True], ids=["http-first", "tcp-first"])
def test_tcp_insert_reuses_context_across_transports(tcp_client_factory, tcp_insert_table, client_factory, call, tcp_first):
    tcp = tcp_client_factory()
    http = client_factory(interface="http", compress="lz4")
    context = call(tcp.create_insert_context, tcp_insert_table)
    if tcp_first:
        context.compression = "zstd"

    def tcp_insert(**kwargs):
        return call(tcp.insert, **kwargs)

    def http_insert(**kwargs):
        return call(http.insert, **kwargs)

    rows = [(13, "user_1"), (79, "user_2")]
    first, second = (tcp_insert, http_insert) if tcp_first else (http_insert, tcp_insert)
    first(data=rows[:1], context=context)
    context.insert_exception = DataError("stale serialization error")
    second(data=rows[1:], context=context)

    assert context.protocol_revision == (0 if tcp_first else tcp.protocol_version)
    assert context.compression == ("zstd" if tcp_first else "lz4")
    assert context.insert_exception is None
    assert call(tcp.query, f"SELECT id, label FROM {tcp_insert_table} ORDER BY id").result_rows == rows


@pytest.mark.local_only
def test_async_tcp_reconnects_on_a_new_loop(test_config, tcp_port):
    options = make_client_config(test_config, interface="tcp", port=tcp_port, native_codec=None)

    async def command():
        tcp = await get_async_client(**options)
        assert await tcp.command("SELECT 13") == 13
        return tcp

    tcp = asyncio.run(command())

    async def query():
        try:
            assert (await tcp.query("SELECT 79")).result_rows == [(79,)]
        finally:
            await tcp.close()

    asyncio.run(query())


@pytest.mark.local_only
@pytest.mark.parametrize("client_mode", ["async"], indirect=True)
@pytest.mark.parametrize("action", ["cancel", "exit", "abandon", "close", "kill"])
def test_async_tcp_stops_query(tcp_client_factory, call, test_client, action):
    tcp = tcp_client_factory(native_codec="python")
    query_id = str(uuid4())
    sql = "SELECT number, sleepEachRow(0.01) FROM numbers(10000) SETTINGS max_block_size=20, max_threads=1"

    async def wait_for_process(active):
        while True:
            count = await asyncio.to_thread(
                test_client.command,
                "SELECT count() FROM system.processes WHERE query_id = {id:String}",
                parameters={"id": query_id},
            )
            if bool(count) == active:
                return
            await asyncio.sleep(0.02)

    async def exercise():
        settings = {"query_id": query_id}
        if action == "cancel":
            task = asyncio.create_task(tcp.query(sql, settings=settings))
            try:
                await wait_for_process(True)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        else:
            stream = await tcp.query_row_block_stream(sql, settings=settings)
            await wait_for_process(True)
            assert not await tcp.ping()
            if action == "abandon":
                owner = ref(stream.source)
                del stream
                while owner() is not None:
                    gc.collect()
                    await asyncio.sleep(0.02)
            else:
                async with stream:
                    assert (await anext(stream))[0][0] == 0
                    if action == "close":
                        await tcp.close()
                        with pytest.raises(OperationalError, match="The TCP connection was closed"):
                            async for _ in stream:
                                pass
                    elif action == "kill":
                        await asyncio.to_thread(
                            test_client.command, "KILL QUERY WHERE query_id = {id:String} SYNC", parameters={"id": query_id}
                        )
                        with pytest.raises(StreamFailureError):
                            async for _ in stream:
                                pass

        await wait_for_process(False)
        if action == "close":
            assert not await tcp.ping()
            with pytest.raises(ProgrammingError):
                await tcp.command("SELECT 13")
        else:
            assert await tcp.command("SELECT 13") == 13

    call(asyncio.wait_for, exercise(), timeout=30)


@pytest.mark.local_only
@pytest.mark.parametrize("client_mode", ["async"], indirect=True)
def test_async_tcp_insert_encode_error_ends_server_insert(tcp, call, http_client, table_context):
    query_id = uuid4().hex
    types = ["UInt32", "DateTime"]
    with table_context(f"tcp_encode_error_{query_id}", ["id", "c"], types, order_by="id") as table:

        async def exercise():
            with pytest.raises(DataError):
                # Explicit types make the client wait for the server schema before encoding.
                await tcp.insert(
                    table.table,
                    [[1, 2**32 + 1]],
                    column_names=["id", "c"],
                    column_type_names=types,
                    settings={"query_id": query_id},
                )
            # Do not yield to the event loop while the server processes the disconnect.
            deadline = time.monotonic() + 10
            while http_client.command(
                "SELECT count() FROM system.processes WHERE query_id = {id:String}",
                parameters={"id": query_id},
            ):
                assert time.monotonic() < deadline, "The failed insert is still running on the server"
                sleep(0.05)
            assert await tcp.command("SELECT 13") == 13

        call(exercise)


@pytest.mark.local_only
@pytest.mark.parametrize("client_mode", ["async"], indirect=True)
def test_async_tcp_close_connections_retires_active_stream(tcp_client_factory, call):
    tcp = tcp_client_factory()

    async def exercise():
        await tcp.command("CREATE TEMPORARY TABLE tcp_retire_data ENGINE = Memory AS SELECT 13 AS n")
        sql = "SELECT number FROM numbers(79) SETTINGS max_block_size=13, max_threads=1"
        async with await tcp.query_rows_stream(sql) as stream:
            assert await anext(stream) == (0,)
            assert not await tcp.ping()
            await tcp.close_connections()
            assert [row async for row in stream] == [(n,) for n in range(1, 79)]
        assert await tcp.ping()
        with pytest.raises(DatabaseError) as error:
            await tcp.command("SELECT n FROM tcp_retire_data")
        assert error.value.code == 60

    call(asyncio.wait_for, exercise(), timeout=30)


@pytest.mark.local_only
def test_sync_tcp_close_connections_retires_active_stream(tcp_factory):
    tcp = tcp_factory()
    tcp.command("CREATE TEMPORARY TABLE tcp_retire_data ENGINE = Memory AS SELECT 13 AS n")
    sql = "SELECT number FROM numbers(79) SETTINGS max_block_size=13, max_threads=1"
    with ThreadPoolExecutor() as threads, tcp.query_rows_stream(sql) as stream:
        assert next(stream) == (0,)
        assert not tcp.ping()
        threads.submit(tcp.close_connections).result(timeout=10)
        assert list(stream) == [(n,) for n in range(1, 79)]
    assert tcp.ping()
    with pytest.raises(DatabaseError) as error:
        tcp.command("SELECT n FROM tcp_retire_data")
    assert error.value.code == 60


@pytest.mark.local_only
@pytest.mark.parametrize("client_mode", ["async"], indirect=True)
def test_async_tcp_slow_consumer_bounds_queued_bytes(tcp_client_factory, call):
    tcp = tcp_client_factory(native_codec="rust")
    mib = 1024 * 1024

    async def exercise():
        sql = "SELECT number, materialize(repeat('abcdefgh', 1000000)) FROM numbers(13) SETTINGS max_block_size=1, max_threads=1"
        async with await tcp.query_rows_stream(sql) as stream:
            assert not isinstance(stream.source.source, ReadAheadSource)
            assert (await anext(stream))[0] == 0
            assert (await anext(stream))[0] == 1
            blocks = tcp._backend._active.blocks
            while not blocks._async_putters and blocks.qsize < 11:
                await asyncio.sleep(0.01)
            assert blocks.queued_bytes >= 64 * mib
            assert blocks.queued_bytes < 64 * mib + 8 * mib
            rows = []
            async for number, _ in stream:
                rows.append(number)
            assert rows == list(range(2, 13))

    call(asyncio.wait_for, exercise(), timeout=20)
