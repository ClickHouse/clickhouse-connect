import ssl
import subprocess
import sys
from types import SimpleNamespace

import certifi
import pytest

from clickhouse_connect.driver import create_async_client, create_client
from clickhouse_connect.driver.buffer import ResponseBuffer
from clickhouse_connect.driver.exceptions import NotSupportedError, ProgrammingError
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


def test_tcp_rejects_secure_dsn_query_parameter(monkeypatch):
    from clickhouse_connect.driver import _tcpclient

    def unexpected_client(*_args, **_kwargs):
        pytest.fail("Unexpected TCP client construction")

    monkeypatch.setattr(_tcpclient, "TcpClient", unexpected_client)
    with pytest.raises(TypeError, match="secure DSN query parameter"):
        create_client(dsn="tcp://host?secure=true", secure=False)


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
    monkeypatch.setattr(ssl, "create_default_context", lambda: context)
    monkeypatch.setattr(context, "load_verify_locations", loaded.append)
    monkeypatch.setattr(context, "load_cert_chain", lambda *args: client_chain.append(args))
    assert _create_ssl_context(verify, ca_cert, "test-cert", "test-key") is context
    assert context.check_hostname is expected
    assert context.verify_mode == (ssl.CERT_REQUIRED if expected else ssl.CERT_NONE)
    assert loaded == ([certifi.where() if ca_cert == "certifi" else ca_cert] if expected else [])
    assert client_chain == [("test-cert", "test-key")]


@pytest.mark.parametrize("auth", [{"access_token": "token"}, {"token_provider": lambda: "token"}])
def test_tcp_token_auth_unsupported(auth):
    with pytest.raises(NotSupportedError, match="Token authentication"):
        create_client(interface="tcp", username="user_1", **auth)


@pytest.mark.parametrize("core", [None, SimpleNamespace(), SimpleNamespace(TCP_API_VERSION=2)])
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
        def __init__(self, *args, native_codec=None, secure=False):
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
