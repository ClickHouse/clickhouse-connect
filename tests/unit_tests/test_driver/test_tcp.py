import sys
from types import SimpleNamespace

import pytest

from clickhouse_connect.driver import create_async_client, create_client
from clickhouse_connect.driver.buffer import ResponseBuffer
from clickhouse_connect.driver.exceptions import NotSupportedError
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.transform import NativeTransform


@pytest.mark.parametrize(
    "options,expected",
    [
        ({"interface": "tcp"}, ("localhost", 9000, "default", "", None)),
        ({"interface": "tcp", "port": 19000}, ("localhost", 19000, "default", "", None)),
        ({"interface": "TCP"}, ("localhost", 9000, "default", "", None)),
        ({"interface": "tcp", "host": "[::1]", "password": None}, ("::1", 9000, "default", "", None)),
        ({"interface": "tcp", "dsn": "tcps://host"}, ("host", 9000, "default", "", None)),
        ({"dsn": "tcp://user_1:p%40ss@host:19000/db%2Dname"}, ("host", 19000, "user_1", "p@ss", "db-name")),
        ({"dsn": "tcp://host?database=db_79"}, ("host", 9000, "default", "", "db_79")),
        ({"dsn": "tcp://host"}, ("host", 9000, "default", "", None)),
    ],
)
def test_tcp_selection(monkeypatch, options, expected):
    from clickhouse_connect.driver import _tcpclient

    class FakeClient:
        def __init__(self, *args):
            self.args = args

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    assert create_client(**options).args[:5] == expected


@pytest.mark.parametrize(
    "options",
    [
        {"interface": "tcp", "secure": True},
        {"interface": "tcp", "port": 9440},
        {"interface": "tcps"},
        {"dsn": "tcps://localhost"},
        {"dsn": "tcp://localhost:9440"},
    ],
)
def test_tcp_tls_unsupported(options):
    with pytest.raises(NotSupportedError, match="TLS"):
        create_client(**options)


@pytest.mark.parametrize("auth", [{"access_token": "token"}, {"token_provider": lambda: "token"}])
def test_tcp_token_auth_unsupported(auth):
    with pytest.raises(NotSupportedError, match="Token authentication"):
        create_client(interface="tcp", username="user_1", **auth)


@pytest.mark.parametrize("core", [None, SimpleNamespace(), SimpleNamespace(TCP_API_VERSION=2)])
def test_tcp_requires_compatible_binding(monkeypatch, core):
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    with pytest.raises(ImportError, match=r"0\.3\.0.*pip install clickhouse-connect\[rust\]|pip install.*0\.3\.0"):
        create_client(interface="tcp", native_codec="python")


@pytest.mark.asyncio
@pytest.mark.parametrize("options", [{"interface": "tcp"}, {"dsn": "tcp://host"}])
async def test_tcp_async_unsupported(options):
    with pytest.raises(NotSupportedError, match="async"):
        await create_async_client(**options)


def test_tcp_ignored_options_warn_once(monkeypatch, caplog):
    from clickhouse_connect.driver import _tcpclient

    class FakeClient:
        def __init__(self, *args, native_codec=None):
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
        def __init__(self, host, port, username, password, database, settings):
            self.settings = settings

    monkeypatch.setattr(_tcpclient, "TcpClient", FakeClient)
    client = create_client(dsn="tcp://localhost?max_threads=2&http_proxy=proxy", generic_args={"max_block_size": 79})
    assert client.settings == {"max_threads": "2", "max_block_size": 79}
    assert caplog.messages == ["Ignoring arguments with no TCP meaning: http_proxy"]
