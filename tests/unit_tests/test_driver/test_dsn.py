import logging
from unittest.mock import AsyncMock, patch

import pytest

from clickhouse_connect import get_async_client, get_client
from clickhouse_connect.driver import _parse_connection_params, create_async_client, create_client, httputil
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.httpclient import HttpClient


def parse(dsn, *, host=None, username=None, password="", port=None, database=None, interface=None, secure=False, kwargs=None):
    return _parse_connection_params(
        host=host,
        username=username,
        password=password,
        port=port,
        database=database,
        interface=interface,
        secure=secure,
        dsn=dsn,
        kwargs={} if kwargs is None else kwargs,
    )


def test_dsn_percent_decoded():
    _, username, password, _, database, _ = parse("https://user%40name:pass%20word%21@host:8443/my%2Ddb")
    assert username == "user@name"
    assert password == "pass word!"
    assert database == "my-db"


def test_dsn_unencoded_unchanged():
    _, username, password, _, database, _ = parse("http://username:password@host:8123/mydb")
    assert (username, password, database) == ("username", "password", "mydb")


def test_dsn_no_password():
    # A missing DSN password normalizes to "" so Basic auth encodes "username:" not "username:None".
    _, username, password, _, _, _ = parse("http://username@host:8123/mydb")
    assert username == "username"
    assert password == ""


def test_explicit_params_override_dsn():
    _, username, password, _, database, _ = parse(
        "http://user%40name:pass%20word@host:8123/my%20db", username="u", password="p", database="d"
    )
    assert (username, password, database) == ("u", "p", "d")


def test_explicit_keyword_arguments_override_dsn_query_parameters():
    kwargs = {"query_limit": 7, "client_name": "explicit"}
    parse("http://host:8123/db?query_limit=5&client_name=from_dsn&connect_timeout=3", kwargs=kwargs)
    assert kwargs == {"query_limit": 7, "client_name": "explicit", "connect_timeout": "3"}


@pytest.mark.parametrize(
    "explicit, dsn_option, expected",
    (
        ({"compression": "zstd"}, "compress=lz4", "zstd"),
        ({"compress": "zstd"}, "compression=lz4", "zstd"),
        ({"compression": False}, "compress=lz4", False),
        ({}, "compression=lz4", "lz4"),
        ({"compression": None}, "compress=lz4", "lz4"),
    ),
)
def test_compress_aliases_resolve_explicit_value_over_dsn(explicit, dsn_option, expected):
    kwargs = dict(explicit)
    parse(f"http://host:8123/db?{dsn_option}", kwargs=kwargs)
    assert {k: v for k, v in kwargs.items() if v is not None} == {"compress": expected}


def test_none_keyword_argument_falls_through_to_dsn_query_parameter():
    kwargs = {"query_limit": None}
    parse("http://host:8123/db?query_limit=5", kwargs=kwargs)
    assert kwargs == {"query_limit": "5"}


@pytest.mark.parametrize(
    "dsn,kwargs,url",
    [
        ("https://host:9443/", {}, "https://host:9443"),
        ("https://host", {}, "https://host:8443"),
        ("https://host:9443", {"secure": False}, "https://host:9443"),
        ("https://host:9443", {"interface": "http"}, "http://host:9443"),
        ("http://host:8443", {}, "https://host:8443"),
        ("http://host:9443", {}, "http://host:9443"),
    ],
)
@pytest.mark.parametrize("client_kind", ("sync", "async"))
@pytest.mark.asyncio
async def test_http_dsn_interface_and_port(dsn, kwargs, url, client_kind):
    if client_kind == "sync":
        with patch.object(HttpClient, "_init_common_settings", autospec=True):
            with get_client(dsn=dsn, **kwargs) as client:
                assert client.url == url
    else:
        with patch.object(AsyncClient, "_initialize", new=AsyncMock()):
            async with await get_async_client(dsn=dsn, **kwargs) as client:
                assert client.url == url


_HTTP_TLS_VALUES = {"ca_cert": "ca.pem", "client_cert": "client.pem", "client_cert_key": "key.pem", "tls_mode": "proxy", "verify": "proxy"}


@pytest.mark.parametrize(
    "kwargs,url,ignored,secure_mismatch",
    [
        pytest.param(
            {"interface": "http", **_HTTP_TLS_VALUES}, "http://localhost:8123", tuple(_HTTP_TLS_VALUES), False, id="http-all-tls-options"
        ),
        pytest.param({"interface": "https", **_HTTP_TLS_VALUES}, "https://localhost:8443", (), False, id="https-all-tls-options"),
        pytest.param({}, "http://localhost:8123", (), False, id="defaults"),
        pytest.param({"verify": True, "ca_cert": None}, "http://localhost:8123", (), False, id="default-tls-options"),
        pytest.param({"verify": "proxy"}, "http://localhost:8123", ("verify",), False, id="verify-proxy"),
        pytest.param({"verify": "true"}, "http://localhost:8123", (), False, id="verify-true-string"),
        pytest.param({"verify": 1}, "http://localhost:8123", (), False, id="verify-one"),
        pytest.param({"verify": False}, "http://localhost:8123", (), False, id="verify-false"),
        pytest.param({"dsn": "http://host?verify=true"}, "http://host:8123", (), False, id="dsn-verify-true"),
        pytest.param({"server_host_name": "tls.example"}, "http://localhost:8123", (), False, id="server-host-name"),
        pytest.param({"interface": "http", "secure": True}, "http://localhost:8443", (), True, id="secure-http"),
        pytest.param(
            {"interface": "http", "dsn": "https://host:9443?ca_cert=ca.pem"},
            "http://host:9443",
            ("ca_cert",),
            True,
            id="http-over-https-dsn",
        ),
        pytest.param({"interface": "http", "dsn": "https://host"}, "http://host:8123", (), True, id="http-over-https-dsn-no-port"),
        pytest.param(
            {
                "interface": "http",
                "secure": "yes",
                "verify": "proxy",
                "generic_args": {"verify": True, "tls_mode": "proxy", "ca_cert": "ca.pem"},
            },
            "http://localhost:8443",
            ("ca_cert", "tls_mode"),
            True,
            id="generic-tls-options",
        ),
    ],
)
@pytest.mark.parametrize("client_kind", ("sync", "async"))
@pytest.mark.asyncio
async def test_http_tls_option_warnings(kwargs, url, ignored, secure_mismatch, client_kind, caplog):
    with caplog.at_level("WARNING", logger="clickhouse_connect.driver"):
        if client_kind == "sync":
            with patch.object(HttpClient, "_init_common_settings", autospec=True):
                with get_client(username="user_1", **kwargs) as client:
                    assert client.url == url
        else:
            with (
                patch.object(AsyncClient, "_initialize", new=AsyncMock()),
                patch.object(httputil, "_create_ssl_context", return_value=None),
            ):
                async with await get_async_client(username="user_1", **kwargs) as client:
                    assert client.url == url

    warnings = [
        message for logger, level, message in caplog.record_tuples if logger == "clickhouse_connect.driver" and level == logging.WARNING
    ]
    assert len(warnings) == bool(ignored) + secure_mismatch
    if ignored:
        text, _, options = warnings[0].partition(": ")
        assert "HTTP connection" in text
        options, _, guidance = options.partition(". ")
        assert set(options.split(", ")) == set(ignored)
        assert 'interface="https"' in guidance
    if secure_mismatch:
        assert "uses HTTP" in warnings[-1]
        assert 'interface="https"' in warnings[-1]


def test_no_dsn_or_explicit_values_keeps_database_none_and_resolves_port():
    _, _, _, port, database, interface = parse(None)
    assert port == 8123
    assert database is None
    assert interface == "http"


def test_dsn_without_path_keeps_database_none():
    for dsn in ("http://host:8123", "http://host:8123/"):
        _, _, _, _, database, _ = parse(dsn)
        assert database is None


def test_legacy_default_database_sentinel_treated_as_unspecified():
    # "__default__" was the old default value for database and must keep meaning "not specified".
    _, _, _, _, database, _ = parse(None, database="__default__")
    assert database is None


def test_legacy_default_database_sentinel_overridden_by_dsn_path():
    _, _, _, _, database, _ = parse("http://host:8123/dsndb", database="__default__")
    assert database == "dsndb"


def test_legacy_zero_port_resolves_to_default():
    # 0 was the old default value for port and must keep resolving to the interface default.
    _, _, _, port, _, _ = parse(None, port=0)
    assert port == 8123


@pytest.mark.parametrize("dsn", ["http://host?secure=1", "https://host?secure=true", "tcp://host?secure=true"])
def test_secure_dsn_query_parameter_raises(dsn):
    with pytest.raises(TypeError, match="secure DSN query parameter"):
        create_client(dsn=dsn, secure=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("dsn", ["http://host?secure=1", "tcp://host?secure=true"])
async def test_async_secure_dsn_query_parameter_raises(dsn):
    with pytest.raises(TypeError, match="secure DSN query parameter"):
        await create_async_client(dsn=dsn)
