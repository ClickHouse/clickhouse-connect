import asyncio
import logging
import ssl
import subprocess
import sys
from datetime import timezone
from pathlib import Path
from types import SimpleNamespace

import certifi
import pytest

from clickhouse_connect import get_async_client, get_client
from clickhouse_connect.driver import _asyncbackendclient, create_async_client, create_client
from clickhouse_connect.driver._backend import tcp_async, tcp_sync, tcpcommon
from clickhouse_connect.driver._backend.models import ServerInfo
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.buffer import ResponseBuffer
from clickhouse_connect.driver.exceptions import DatabaseError, NotSupportedError, OperationalError, ProgrammingError
from clickhouse_connect.driver.models import SettingDef
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.transform import NativeTransform


@pytest.mark.parametrize(
    "options,expected",
    [
        ({"interface": "tcp"}, ("localhost", 9000, "default", "", None)),
        ({"interface": "tcp", "port": 19000}, ("localhost", 19000, "default", "", None)),
        ({"interface": "TCP"}, ("localhost", 9000, "default", "", None)),
        ({"interface": "tcp", "host": "[::1]", "password": None}, ("::1", 9000, "default", "", None)),
        ({"dsn": "tcp://user_1:p%40ss@host:19000/db%2Dname"}, ("host", 19000, "user_1", "p@ss", "db-name")),
        ({"dsn": "tcp://host?database=db_79"}, ("host", 9000, "default", "", "db_79")),
        ({"dsn": "tcp://host"}, ("host", 9000, "default", "", None)),
        ({"dsn": "https://host", "interface": "tcp"}, ("host", 9000, "default", "", None)),
    ],
)
def test_tcp_selection(monkeypatch, options, expected):
    from clickhouse_connect.driver import _tcpclient

    class FakeClient:
        def __init__(self, *args, secure=False):
            self.args = args
            assert not secure

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    assert create_client(**options).args[:5] == expected


@pytest.mark.parametrize(
    "options,port",
    [
        ({"interface": "tcp", "secure": True}, 9440),
        ({"interface": "tcp", "port": 9440}, 9440),
        ({"interface": "tcp", "port": "9440", "secure": False}, "9440"),
        ({"interface": "tcps"}, 9440),
        ({"interface": "tcps", "dsn": "tcp://localhost"}, 9440),
        ({"dsn": "tcps://localhost:10840"}, 10840),
        ({"interface": "tcp", "dsn": "tcps://localhost"}, 9440),
        ({"dsn": "tcp://localhost:9440"}, 9440),
        ({"interface": "tcp", "generic_args": {"secure": True}}, 9440),
    ],
)
def test_tcp_tls_selection(monkeypatch, options, port):
    from clickhouse_connect.driver import _tcpclient

    backend = SimpleNamespace(connect=lambda: 54460)

    def make_backend(**kwargs):
        assert kwargs["port"] == port
        assert isinstance(kwargs["ssl_context"], ssl.SSLContext)
        return backend

    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", make_backend)
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_: None)
    client = create_client(**options, native_codec="python")
    assert client.uri == f"tcps://localhost:{port}"


def test_tcp_tls_options(monkeypatch, caplog):
    from clickhouse_connect.driver import _tcpclient

    context = ssl.create_default_context()

    def create_context(verify, ca_cert, client_cert, client_cert_key):
        assert (verify, ca_cert, client_cert, client_cert_key) == (True, "test-ca", "test-cert", "test-key")
        return context

    def make_backend(**kwargs):
        assert kwargs["ssl_context"] is context
        assert kwargs["server_host_name"] == "server1.clickhouse.test"
        return SimpleNamespace(connect=lambda: 54460)

    monkeypatch.setattr(_tcpclient, "_create_ssl_context", create_context)
    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", make_backend)
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_: None)
    client = create_client(
        interface="tcps",
        verify="proxy",
        ca_cert="test-ca",
        client_cert="test-cert",
        client_cert_key="test-key",
        server_host_name="server1.clickhouse.test",
        tls_mode="strict",
        native_codec="python",
    )
    assert client.server_host_name == "server1.clickhouse.test"
    assert not any(message.startswith("Ignoring arguments with no TCP meaning") for message in caplog.messages)


@pytest.mark.parametrize(
    "options,raises",
    [
        ({}, True),
        ({"tls_mode": "mutual"}, True),
        ({"tls_mode": "proxy"}, False),
        ({"verify": "proxy"}, False),
        ({"verify": " PrOxY "}, False),
        ({"verify": " PrOxY ", "tls_mode": "mutual"}, True),
        ({"dsn": "tcps://user_1@localhost"}, False),
    ],
)
def test_tcp_client_cert_requires_username(monkeypatch, options, raises):
    from clickhouse_connect.driver import _tcpclient

    monkeypatch.setattr(_tcpclient, "_create_ssl_context", lambda *_: ssl.create_default_context())
    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", lambda **_: SimpleNamespace(connect=lambda: 54460))
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_: None)
    options = {"interface": "tcps", "client_cert": "test-cert", "native_codec": "python", **options}
    if raises:
        with pytest.raises(ProgrammingError, match="username parameter is required"):
            create_client(**options)
    else:
        create_client(**options)


def test_plain_tcp_warns_about_tls_options(monkeypatch, caplog):
    from clickhouse_connect.driver import _tcpclient

    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", lambda **_: SimpleNamespace(connect=lambda: 54460))
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_: None)
    client = create_client(
        interface="tcp",
        verify=False,
        ca_cert="test-ca",
        client_cert="test-cert",
        client_cert_key="test-key",
        server_host_name="server1.clickhouse.test",
        tls_mode="strict",
        native_codec="python",
    )
    assert client.server_host_name is None
    assert caplog.messages == [
        "Ignoring arguments with no TCP meaning: ca_cert, client_cert, client_cert_key, server_host_name, tls_mode, verify"
    ]


@pytest.mark.parametrize(
    "verify,ca_cert,expected", [(True, "test-ca", True), (True, "certifi", True), ("false", "test-ca", False), (False, "test-ca", False)]
)
def test_create_ssl_context(monkeypatch, verify, ca_cert, expected):
    from clickhouse_connect.driver.httputil import _create_ssl_context

    context = ssl.create_default_context()
    loaded = []
    client_chain = []

    def create_default_context(*args, cafile=None):
        loaded.append(cafile)
        return context

    monkeypatch.setattr(ssl, "create_default_context", create_default_context)
    monkeypatch.setattr(context, "load_cert_chain", lambda *args: client_chain.append(args))
    assert _create_ssl_context(verify, ca_cert, "test-cert", "test-key") is context
    assert context.check_hostname is expected
    assert context.verify_mode == (ssl.CERT_REQUIRED if expected else ssl.CERT_NONE)
    assert loaded == [(certifi.where() if ca_cert == "certifi" else ca_cert) if expected else None]
    assert client_chain == [("test-cert", "test-key")]


@pytest.mark.parametrize("auth", [{"access_token": "token"}, {"token_provider": lambda: "token"}])
def test_tcp_token_auth_unsupported(auth):
    with pytest.raises(NotSupportedError, match="Token authentication"):
        create_client(interface="tcp", username="user_1", **auth)


@pytest.mark.parametrize("core", [None, SimpleNamespace(), SimpleNamespace(TCP_API_VERSION=2), SimpleNamespace(TCP_API_VERSION=1)])
def test_tcp_requires_compatible_binding(monkeypatch, core):
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    with pytest.raises(ImportError, match=r"0\.3\.0.*pip install \"clickhouse-connect\[tcp\]\""):
        create_client(interface="tcp", native_codec="python")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options",
    [
        {"dsn": "tcp://user_1:p%40ss@host:19000/db%2Dname?query_retries=3&SQL_name=x", "compress": "lz4"},
        {"interface": "tcp", "generic_args": {"secure": True, "ch_max_threads": 3}, "connector_limit": 5},
        {"interface": "tcps", "headers": {"X-Test": "ignored"}, "pool_mgr": object(), "compression": "zstd"},
    ],
)
async def test_tcp_factory_parity(monkeypatch, caplog, options):
    from clickhouse_connect.driver import _tcpasyncclient, _tcpclient

    class FakeClient:
        def __init__(self, *args, secure=False, query_retries=2):
            self.options = (args, secure, query_retries)
            self.initialized = False

        async def _initialize(self):
            self.initialized = True

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    monkeypatch.setattr(_tcpasyncclient, "TcpAsyncClient", FakeClient)
    sync = create_client(**options)
    messages = caplog.messages
    caplog.clear()
    client = await create_async_client(**options)
    assert client.initialized
    assert client.options == sync.options
    assert caplog.messages == messages


def test_tcp_async_import_without_aiohttp():
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import asyncio
import importlib.abc
import sys

class NoAiohttp(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "aiohttp" or fullname.startswith("aiohttp."):
            raise ModuleNotFoundError("blocked", name=fullname)

sys.meta_path.insert(0, NoAiohttp())
from clickhouse_connect import get_async_client
from clickhouse_connect.driver import _tcpasyncclient

class TcpClient:
    def __init__(self, *args, **kwargs):
        pass

    async def _initialize(self):
        pass

_tcpasyncclient.TcpAsyncClient = TcpClient
assert isinstance(asyncio.run(get_async_client(interface="tcp")), TcpClient)
try:
    asyncio.run(get_async_client())
except ImportError as exc:
    assert str(exc) == "Async support requires aiohttp. Install with: pip install clickhouse-connect[async]"
else:
    raise AssertionError("HTTP unexpectedly imported")
""",
        ],
        check=True,
        timeout=20,
    )


def test_tcp_ignored_options_warn_once(monkeypatch, caplog):
    from clickhouse_connect.driver import _tcpclient

    class FakeClient:
        def __init__(self, *args, compress=True, native_codec=None, secure=False):
            assert compress is True
            self.native_codec = native_codec

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    client = create_client(
        interface="tcp",
        pool_mgr=object(),
        http_proxy="proxy",
        form_encode_query_params=True,
        headers={"X-Application": "test"},
        compress=True,
        native_codec="python",
    )
    assert client.native_codec == "python"
    assert caplog.messages == ["Ignoring arguments with no TCP meaning: form_encode_query_params, headers, http_proxy, pool_mgr"]


@pytest.mark.parametrize(
    "compress,expected",
    [
        (True, (True, "ZSTD", False)),
        ("true", (True, "ZSTD", False)),
        (False, (False, None, False)),
        (None, (False, None, False)),
        ("", (False, None, False)),
        ("false", (False, None, False)),
        ("lz4", (True, "LZ4", True)),
        ("zstd", (True, "ZSTD", True)),
        ("LZ4", None),
        ("gzip", None),
    ],
)
def test_tcp_compression_mapping(compress, expected):
    if expected is None:
        with pytest.raises(ProgrammingError, match="lz4.*zstd"):
            tcpcommon.negotiate_tcp_compression(compress)
    else:
        assert tcpcommon.negotiate_tcp_compression(compress) == expected


@pytest.fixture(params=["sync", "async"])
def tcp_engine(monkeypatch, request):
    engine_args = []

    def create_engine(**kwargs):
        engine_args.append(kwargs)

    def connect(backend, _exchange):
        tcpcommon.create_engine(backend._engine, backend._hello)
        return SimpleNamespace(revision=54460)

    async def connect_async(backend, exchange):
        return connect(backend, exchange)

    server_settings = {}

    async def discover_async(*_):
        return InitializationResult(ServerInfo("26.8.1", timezone.utc, server_settings), (), 0, True, False, frozenset())

    if request.param == "async":
        monkeypatch.setattr(tcp_async, "engine_factory", lambda: create_engine)
        monkeypatch.setattr(tcp_async.TcpAsyncBackend, "_ensure_connection", connect_async)
        monkeypatch.setattr(_asyncbackendclient, "run_async", discover_async)
        return lambda **options: asyncio.run(get_async_client(**options)), engine_args, server_settings

    monkeypatch.setattr(tcp_sync, "engine_factory", lambda: create_engine)
    monkeypatch.setattr(tcp_sync.TcpSyncBackend, "_ensure_connection", connect)
    monkeypatch.setattr(TcpClient, "_init_common_settings", lambda client, _: client.server_settings.update(server_settings))
    return get_client, engine_args, server_settings


def test_tcp_ca_cert_replaces_system_store(monkeypatch, tmp_path, tcp_engine):
    ca_cert = str(Path(__file__).resolve().parents[3] / ".docker/clickhouse/single_node_tls/certificates/ca.crt")
    monkeypatch.setenv("SSL_CERT_FILE", certifi.where())
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path))
    factory, _, _ = tcp_engine
    client = factory(interface="tcps", ca_cert=ca_cert, native_codec="python")
    context = client._backend._ssl_context
    expected = ssl.create_default_context(cafile=ca_cert)
    assert set(context.get_ca_certs(binary_form=True)) == set(expected.get_ca_certs(binary_form=True))


@pytest.mark.parametrize(
    "options,enabled",
    [
        ({}, True),
        ({"compress": False}, False),
        ({"dsn": "tcp://localhost?compress=false"}, False),
        ({"dsn": "tcp://localhost?compress=lz4"}, True),
        ({"compression": False}, False),
        ({"generic_args": {"compression": False}}, False),
        ({"compress": True, "compression": False}, True),
        ({"compress": "gzip"}, None),
    ],
)
def test_tcp_compression_reaches_engine(options, enabled, tcp_engine):
    factory, engine_args, _ = tcp_engine
    if enabled is None:
        with pytest.raises(ProgrammingError, match="lz4.*zstd"):
            factory(interface="tcp", native_codec="python", **options)
        assert not engine_args
    else:
        factory(interface="tcp", native_codec="python", **options)
        assert engine_args[0].get("compression") is enabled


@pytest.mark.parametrize(
    "options,expected_context",
    [
        ({"secure": 1, "verify": "off"}, ssl.CERT_NONE),
        ({"generic_args": {"secure": " On ", "verify": "yes"}}, ssl.CERT_REQUIRED),
        ({"secure": "yes", "generic_args": {"secure": False}, "verify": None}, ssl.CERT_REQUIRED),
        ({"secure": None, "generic_args": {"secure": "no"}}, None),
    ],
)
def test_tcp_tls_flags(options, expected_context, tcp_engine):
    factory, _, _ = tcp_engine
    client = factory(interface="tcp", native_codec="python", **options)
    context = client._backend._ssl_context
    if expected_context is None:
        assert client.uri == "tcp://localhost:9000"
        assert context is None
    else:
        assert client.uri == "tcps://localhost:9440"
        assert context.verify_mode == expected_context
        assert context.check_hostname is (expected_context == ssl.CERT_REQUIRED)


@pytest.mark.parametrize(
    "generic_args,flag",
    [
        ({"secure": ("on", "off")}, "secure"),
        ({"verify": "required"}, "verify"),
        ({"verify": "required", "client_cert": "test-cert"}, "verify"),
    ],
)
def test_tcp_rejects_invalid_tls_flags(generic_args, flag, tcp_engine):
    factory, engine_args, _ = tcp_engine
    with pytest.raises(ProgrammingError, match=flag):
        factory(interface="tcp", secure=True, native_codec="python", generic_args=generic_args)
    assert not engine_args


@pytest.mark.parametrize("timeout", [0, -0.5, float("nan")])
def test_tcp_ping_rejects_nonpositive_timeout(timeout, tcp_engine, monkeypatch):
    def unexpected_connection(*_args):
        pytest.fail("Ping tried to acquire a connection for an invalid timeout")

    factory, _, _ = tcp_engine
    client = factory(interface="tcp", native_codec="python")
    monkeypatch.setattr(tcp_sync.TcpSyncBackend, "_acquire", unexpected_connection)
    monkeypatch.setattr(tcp_async.TcpAsyncBackend, "_acquire", unexpected_connection)
    with pytest.raises(ProgrammingError, match="ping timeout must be greater than zero"):
        if isinstance(client, TcpAsyncClient):
            asyncio.run(client.ping(timeout))
        else:
            client.ping(timeout)


@pytest.mark.parametrize(
    "compress,current,readonly,settings,expected,levels",
    [
        ("zstd", "LZ4", 0, {}, "ZSTD", []),
        ("zstd", "LZ4", 1, {}, None, [logging.WARNING]),
        ("zstd", "LZ4", 1, {"network_compression_method": "LZ4"}, None, []),
        ("zstd", "ZSTD", 0, {}, None, []),
        ("zstd", "ZSTD", 1, {}, None, []),
        ("zstd", "ZSTD", 0, {"network_compression_method": "LZ4"}, "LZ4", []),
        ("lz4", "ZSTD", 0, {}, "LZ4", []),
        ("lz4", "ZSTD", 1, {}, None, [logging.WARNING]),
        ("lz4", "lz4", 1, {}, None, []),
        (True, "LZ4", 0, {}, "ZSTD", []),
        ("true", "LZ4", 0, {}, "ZSTD", []),
        (True, "LZ4", 1, {}, None, [logging.DEBUG]),
        (True, "LZ4", 1, {"network_compression_method": "LZ4"}, None, []),
        (True, "ZSTD", 0, {}, None, []),
        (False, "LZ4", 0, {}, None, []),
    ],
)
def test_tcp_response_method_setting(compress, current, readonly, settings, expected, levels, tcp_engine, caplog):
    name = "network_compression_method"
    factory, engine_args, server_settings = tcp_engine
    server_settings[name] = SettingDef(name, current, readonly)
    if isinstance(compress, str):
        options = {"dsn": f"tcp://localhost?compress={compress}"}
    elif compress is True:
        options = {"interface": "tcp"}
    else:
        options = {"interface": "tcp", "compress": False}
    caplog.set_level(logging.DEBUG, logger=TcpClient.__module__)
    caplog.set_level(logging.DEBUG, logger=TcpAsyncClient.__module__)
    client = factory(**options, native_codec="python", settings=settings)
    assert client.get_client_setting(name) == expected
    assert [record.levelno for record in caplog.records if record.name == type(client).__module__ and name in record.getMessage()] == levels
    assert engine_args[0].get("compression") is (compress is not False)


@pytest.mark.parametrize(
    "compress,rejection,setting,expected_error",
    [
        (True, DatabaseError("codec rejected", code=452), "network_compression_method", None),
        (True, DatabaseError("codec rejected", code=164), "network_compression_method", None),
        ("zstd", DatabaseError("codec rejected", code=452), "network_compression_method", DatabaseError),
        (True, DatabaseError("codec rejected", code=452), "max_threads", DatabaseError),
        (True, DatabaseError("codec rejected", code=27), "network_compression_method", DatabaseError),
        (True, tcpcommon._TransportError("codec rejected"), "network_compression_method", OperationalError),
    ],
    ids=["default", "default-readonly", "explicit", "user-setting", "unrelated", "transport"],
)
def test_tcp_response_method_set_error(compress, rejection, setting, expected_error, tcp_engine, monkeypatch, caplog):
    factory, _, server_settings = tcp_engine
    name = "network_compression_method"
    server_settings.update({name: SettingDef(name, "LZ4", 0), "max_threads": SettingDef("max_threads", "8", 0)})
    applied = []
    submitted = []
    connections = []
    retired = []

    def execute(sql):
        submitted.append(sql)
        if setting in sql:
            raise rejection
        applied.append(sql)

    def connection(backend, exchange):
        conn = backend._connection
        if conn is None:

            def retire():
                retired.append(conn)

            conn = SimpleNamespace(
                engine=SimpleNamespace(query=queue, reusable=True),
                database=None,
                dead=False,
                revision=54460,
                default_database=tcpcommon._UseTarget("default"),
                pending_settings=dict(backend._settings),
                close=retire,
                read_timer=None,
                reader_task=None,
                writer=SimpleNamespace(transport=SimpleNamespace(abort=retire), get_extra_info=lambda _: None),
            )
            backend._connection = conn
            connections.append(conn)
        exchange.completed = True
        return conn

    queued = []

    def queue(sql, *_args):
        queued.append(sql)

    def read_packets(_backend, _exchange, _conn):
        try:
            execute(queued.pop())
        except DatabaseError as ex:
            yield "Exception", (ex.code, "DB::Exception", str(ex))
        else:
            yield "EndOfStream", None

    def connect(backend, exchange, _timeout=None):
        conn = connection(backend, exchange)
        backend._apply_client_settings(exchange, conn)
        return conn

    async def connect_async(backend, exchange, _timeout=None):
        conn = connection(backend, exchange)
        await backend._apply_client_settings(exchange, conn)
        return conn

    async def control_query(_backend, exchange, _conn, sql):
        exchange.completed = True
        execute(sql)
        return []

    monkeypatch.setattr(tcp_sync.TcpSyncBackend, "_ensure_connection", connect)
    monkeypatch.setattr(tcp_async.TcpAsyncBackend, "_ensure_connection", connect_async)
    monkeypatch.setattr(tcp_sync.TcpSyncBackend, "_send", lambda *_: None)
    monkeypatch.setattr(tcp_sync.TcpSyncBackend, "_read_packets", read_packets)
    monkeypatch.setattr(tcp_async.TcpAsyncBackend, "_control_query", control_query)

    options = {"interface": "tcp", "compress": compress, "native_codec": "python", "settings": {"max_threads": 3}}
    if expected_error is not None:
        with pytest.raises(expected_error, match="codec rejected"):
            factory(**options)
        assert sum(setting in sql for sql in submitted) == 1
        return

    with caplog.at_level(logging.DEBUG):
        client = factory(**options)
    assert client.get_client_setting(name) is None
    assert client.get_client_setting("max_threads") == "3"
    user_set = tcpcommon.client_set_statement({"max_threads": "3"})
    codec_set = tcpcommon.client_set_statement({name: "ZSTD"})
    assert applied == [user_set]
    assert submitted == [codec_set, user_set]
    assert len(connections) == 1
    assert not retired
    assert [record.levelno for record in caplog.records if name in record.getMessage()] == [logging.DEBUG]
    if isinstance(client, TcpAsyncClient):
        client._backend._discard()
        asyncio.run(client._backend.connect())
    else:
        client.close_connections()
        client._backend.connect()
    assert submitted == [codec_set, user_set, user_set]


@pytest.mark.parametrize("block_info,use_numpy", [(False, False), (True, True)])
def test_native_revision_reads_custom_serialization_flag(block_info, use_numpy):
    prefix = b"\x01\x00\x02\xff\xff\xff\xff\x00" if block_info else b""
    block = prefix + b"\x02\x01\x01a\x05UInt8\x00\x0d\x01b\x06String\x00\x02ok"
    source = ResponseBuffer(SimpleNamespace(gen=iter((block,)), close=lambda: None))
    context = QueryContext(use_numpy=use_numpy)
    context.protocol_revision = 54460
    context.block_info = block_info
    result = NativeTransform.parse_response(source, context)
    assert result.column_names == ("a", "b")
    if use_numpy:
        assert result.np_result["a"].tolist() == [13]
        assert result.np_result["b"].tolist() == ["ok"]
    else:
        assert result.result_rows == [(13, "ok")]


def test_native_revision_refuses_custom_serialization():
    block = b"\x01\x01\x01a\x05UInt8\x01\x0d"
    source = ResponseBuffer(SimpleNamespace(gen=iter((block,)), close=lambda: None))
    context = QueryContext()
    context.protocol_revision = 54460
    with pytest.raises(NotSupportedError, match="custom serialization"):
        NativeTransform.parse_response(source, context)


def test_tcp_factory_passes_unknown_dsn_and_generic_options_as_settings(monkeypatch, caplog):
    from clickhouse_connect.driver import _tcpclient

    class FakeClient:
        def __init__(self, host, port, username, password, database, settings, *, secure=False):
            self.settings = settings

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    client = create_client(dsn="tcp://localhost?max_threads=2&http_proxy=proxy", generic_args={"max_block_size": 79})
    assert client.settings == {"max_threads": "2", "max_block_size": 79}
    assert caplog.messages == ["Ignoring arguments with no TCP meaning: http_proxy"]
