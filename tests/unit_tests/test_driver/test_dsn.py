from unittest.mock import AsyncMock, patch

import pytest

from clickhouse_connect import get_async_client, get_client
from clickhouse_connect.driver import _parse_connection_params, create_async_client, create_client
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.httpclient import HttpClient


def parse(dsn, *, host=None, username=None, password="", port=None, database=None, interface=None, secure=False):
    return _parse_connection_params(
        host=host,
        username=username,
        password=password,
        port=port,
        database=database,
        interface=interface,
        secure=secure,
        dsn=dsn,
        kwargs={},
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
