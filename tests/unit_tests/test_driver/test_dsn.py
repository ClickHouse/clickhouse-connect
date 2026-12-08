import pytest

from clickhouse_connect.driver import _parse_connection_params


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
    "explicit, dsn_option",
    (
        ({"compression": "zstd"}, "compress=lz4"),
        ({"compress": "zstd"}, "compression=lz4"),
    ),
)
def test_explicit_compress_alias_overrides_other_dsn_spelling(explicit, dsn_option):
    kwargs = dict(explicit)
    parse(f"http://host:8123/db?{dsn_option}", kwargs=kwargs)
    assert kwargs == {"compress": "zstd"}


@pytest.mark.parametrize(
    "explicit, dsn_option",
    (
        ({}, "compression=lz4"),
        ({"compression": None}, "compress=lz4"),
    ),
)
def test_dsn_compress_alias_applies_without_explicit_value(explicit, dsn_option):
    kwargs = dict(explicit)
    parse(f"http://host:8123/db?{dsn_option}", kwargs=kwargs)
    assert kwargs["compress"] == "lz4"


def test_none_keyword_argument_falls_through_to_dsn_query_parameter():
    kwargs = {"query_limit": None}
    parse("http://host:8123/db?query_limit=5", kwargs=kwargs)
    assert kwargs == {"query_limit": "5"}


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
