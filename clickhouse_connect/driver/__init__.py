from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from inspect import signature
from typing import TYPE_CHECKING, Any, Literal, overload
from urllib.parse import parse_qs, unquote, urlparse

import clickhouse_connect.driver.ctypes  # noqa: F401 -- side-effect import
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.common import _parse_bool_option
from clickhouse_connect.driver.exceptions import NotSupportedError, ProgrammingError
from clickhouse_connect.driver.httpclient import HttpClient
from clickhouse_connect.driver.httputil import _normalize_tls_options

if TYPE_CHECKING:
    from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
    from clickhouse_connect.driver.asyncclient import AsyncClient

__all__ = ["Client", "AsyncClient", "create_client", "create_async_client"]

logger = logging.getLogger(__name__)

_BOOL_OPTIONS = frozenset(
    {
        "autogenerate_query_id",
        "autogenerate_session_id",
        "compress_queries",
        "dedicated_pool",
        "form_encode_query_params",
    }
)
_SYNC_INT_OPTIONS = frozenset(
    {
        "connect_timeout",
        "query_limit",
        "query_retries",
        "send_receive_timeout",
    }
)
_TCP_INT_OPTIONS = frozenset({"query_limit", "query_retries"})
_TCP_FLOAT_OPTIONS = frozenset({"connect_timeout", "send_receive_timeout"})
_ASYNC_INT_OPTIONS = frozenset(
    {
        "query_limit",
        "query_retries",
    }
)
_ASYNC_FLOAT_OPTIONS = frozenset({"connect_timeout", "send_receive_timeout"})
_ASYNC_CONNECTOR_OPTIONS = frozenset({"connector_limit", "connector_limit_per_host", "keepalive_timeout"})
_ASYNC_CONNECTOR_INT_OPTIONS = frozenset({"connector_limit", "connector_limit_per_host"})
_ASYNC_CONNECTOR_FLOAT_OPTIONS = frozenset({"keepalive_timeout"})
_NO_OPTIONS: frozenset[str] = frozenset()
_TLS_OPTIONS = ("ca_cert", "client_cert", "client_cert_key", "server_host_name", "tls_mode", "verify")


def __getattr__(name):
    if name == "AsyncClient":
        try:
            from clickhouse_connect.driver.asyncclient import AsyncClient
        except ModuleNotFoundError as ex:
            if ex.name == "aiohttp" or (ex.name and ex.name.startswith("aiohttp.")):
                raise ImportError("Async support requires aiohttp. Install with: pip install clickhouse-connect[async]") from ex
            raise
        return AsyncClient
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def default_port(interface: str, secure: bool) -> int:
    """Get default port for the given interface."""
    if interface.startswith("http"):
        return 8443 if secure else 8123
    if interface in ("tcp", "tcps"):
        return 9440 if secure or interface == "tcps" else 9000
    raise ValueError("Unrecognized ClickHouse interface")


def _unquote(value: str | None) -> str | None:
    """Percent-decode a DSN component, passing through None/empty."""
    return unquote(value) if value else value


def _parse_connection_params(
    host: str | None,
    username: str | None,
    password: str,
    port: int | None,
    database: str | None,
    interface: str | None,
    secure: bool | int | str | None,
    dsn: str | None,
    kwargs: dict[str, Any],
    generic_args: dict[str, Any] | None = None,
) -> tuple[str, str | None, str, int, str | None, str]:
    """Parse and normalize connection parameters including DSN parsing."""
    if database == "__default__":  # legacy sentinel for "not specified"
        database = None
    if interface and interface.lower() in ("tcp", "tcps"):
        interface = interface.lower()
    https_dsn = False
    if dsn:
        parsed = urlparse(dsn)
        https_dsn = parsed.scheme == "https"
        if parsed.scheme in ("tcp", "tcps") and (not interface or interface == "tcp"):
            interface = parsed.scheme
        elif https_dsn and not interface:
            interface = "https"
        username = username or _unquote(parsed.username)
        password = password or _unquote(parsed.password) or ""
        host = host or parsed.hostname
        port = port or parsed.port
        if not database and parsed.path:
            database = unquote(parsed.path[1:].split("/")[0]) or None
        query = parse_qs(parsed.query)
        if "secure" in query:
            raise TypeError("A secure DSN query parameter is unsupported. Use the secure keyword instead.")
        for k, v in query.items():
            kwargs[k] = v[0]
    use_tls = _parse_bool_option("secure", secure, default=False)
    if interface in ("tcp", "tcps") and generic_args and "secure" in generic_args:
        generic_secure = _parse_bool_option("secure", generic_args["secure"], default=False)
        use_tls = use_tls or generic_secure
    use_tls = use_tls or interface == "https" or (not interface and str(port) in ("443", "8443"))
    if interface == "tcp" and (use_tls or str(port) == "9440"):
        interface = "tcps"
    if not host:
        host = "localhost"
    if not interface:
        interface = "https" if use_tls else "http"
    port = port or default_port(interface, use_tls)
    if username is None and "user" in kwargs:
        username = kwargs.pop("user")
    if username is None and "user_name" in kwargs:
        username = kwargs.pop("user_name")
    if password and username is None:
        username = "default"
    if "compression" in kwargs and "compress" not in kwargs:
        kwargs["compress"] = kwargs.pop("compression")

    if interface == "http":
        # Both HTTP factories apply generic_args after the DSN and keyword arguments.
        options = {**kwargs, **(generic_args or {})}
        tls_options = [name for name in ("ca_cert", "client_cert", "client_cert_key", "tls_mode") if options.get(name) is not None]
        if options.get("verify") is not None:
            try:
                _parse_bool_option("verify", options["verify"], default=True)
            except ProgrammingError:
                tls_options.append("verify")
        if tls_options:
            logger.warning('TLS options are set on an HTTP connection: %s. Set interface="https" to use TLS.', ", ".join(tls_options))
        if use_tls or https_dsn:
            reason = "secure=True" if use_tls else "an https:// DSN"
            logger.warning('The connection uses HTTP despite %s. Set interface="https" to use HTTPS.', reason)

    return host, username, password, port, database, interface


def _validate_access_token(
    access_token: str | None,
    token_provider: Callable[[], str | Awaitable[str]] | None,
    username: str | None,
    password: str,
) -> None:
    """Validate that token-based and username/password auth are not mixed."""
    if (access_token or token_provider) and (username or password):
        raise ProgrammingError("Cannot use both token authentication and username/password")
    if access_token and token_provider:
        raise ProgrammingError("Cannot use both access_token and token_provider")


def _pop_headers_arg(headers: Any | None, kwargs: dict[str, Any]) -> Any | None:
    """Hoist headers parsed through generic kwargs while preserving explicit headers."""
    if "headers" in kwargs:
        kwargs_headers = kwargs.pop("headers")
        if headers is None:
            headers = kwargs_headers
    return headers


def _coerce_bool_options(kwargs: dict[str, Any]) -> None:
    """Normalize pure boolean options from DSNs and generic arguments."""
    for name, value in kwargs.items():
        if name in _BOOL_OPTIONS and isinstance(value, str):
            kwargs[name] = _parse_bool_option(name, value, default=False)


def _coerce_numeric_options(
    kwargs: dict[str, Any],
    int_options: frozenset[str],
    float_options: frozenset[str] = _NO_OPTIONS,
) -> None:
    """Normalize numeric options from DSNs and generic arguments."""
    for name, value in kwargs.items():
        if not isinstance(value, str):
            continue
        try:
            if name in int_options:
                kwargs[name] = int(value)
            elif name in float_options:
                kwargs[name] = float(value)
        except ValueError as ex:
            raise ProgrammingError(f"Invalid value {value!r} for option {name}") from ex


def _validate_headers(headers: Any | None) -> None:
    if headers is not None and not isinstance(headers, dict):
        raise ProgrammingError("headers must be a dictionary of HTTP header names and values")


def _is_chdb_target(interface: str | None, dsn: str | None) -> bool:
    return interface == "chdb" or bool(dsn and dsn.startswith("chdb:"))


def _is_tcp_target(interface: str | None, dsn: str | None) -> bool:
    if interface:
        return interface.lower() in ("tcp", "tcps")
    return bool(dsn and dsn.partition(":")[0].lower() in ("tcp", "tcps"))


def _create_chdb_client(
    database: str | None,
    settings: dict[str, Any],
    dsn: str | None,
    kwargs: dict[str, Any],
    generic_args: dict[str, Any] | None,
    ignored_args: dict[str, Any],
) -> Client:
    """Build a chDB-backed client from a chdb:// DSN and/or keyword arguments."""
    try:
        from clickhouse_connect.driver._chdbclient import ChdbClient
    except ModuleNotFoundError as ex:
        if ex.name == "chdb" or (ex.name and ex.name.startswith("chdb.")):
            raise ImportError("The chdb backend requires the chdb package. Install with: pip install clickhouse-connect[chdb]") from ex
        raise
    path = kwargs.pop("path", None)
    if dsn:
        parsed = urlparse(dsn)
        if parsed.netloc:
            # chdb://memory/db form: the netloc is the location, the path the database
            location = parsed.netloc.rpartition("@")[2]
            if not database and parsed.path:
                database = unquote(parsed.path[1:].split("/")[0]) or None
        else:
            # chdb:///abs/path form: the whole path is the location
            location = parsed.path
        if not path and location not in ("", "memory", ":memory:"):
            path = location
        for key, value in parse_qs(parsed.query).items():
            kwargs.setdefault(key, value[0])
    client_params = signature(ChdbClient).parameters
    if generic_args:
        for name, value in generic_args.items():
            if name in client_params:
                kwargs[name] = value
            else:
                if name.startswith("ch_"):
                    name = name[3:]
                settings[name] = value
    # path/database may also arrive through DSN query params or generic_args
    path = path or kwargs.pop("path", None)
    database = database or kwargs.pop("database", None)
    client_kwargs = {
        name: kwargs.pop(name) for name in list(kwargs) if name in client_params and name not in ("database", "settings", "path")
    }
    ignored = list(ignored_args)
    for name, value in kwargs.items():
        # Remaining arguments are HTTP transport parameters with no chdb
        # meaning (host, port, auth, pooling, ...) unless prefixed as settings
        if name.startswith("ch_"):
            settings[name[3:]] = value
        else:
            ignored.append(name)
    if ignored:
        logger.warning("Ignoring arguments with no chdb meaning: %s", ", ".join(sorted(ignored)))
    return ChdbClient(path=path, database=database, settings=settings, **client_kwargs)


def _tcp_client_args(
    client_type: Callable[..., Client],
    host: str,
    port: int,
    username: str | None,
    password: str,
    database: str | None,
    interface: str,
    settings: dict[str, Any] | None,
    headers: dict[str, str] | None,
    generic_args: dict[str, Any] | None,
    access_token: str | None,
    token_provider: Callable[[], str | Awaitable[str]] | None,
    explicit_options: set[str],
    kwargs: dict[str, Any],
    extra_http_options: frozenset[str] = _NO_OPTIONS,
) -> tuple[tuple[str, int, str, str, str | None, dict[str, Any]], dict[str, Any]]:
    tcp_settings = dict(settings or {})
    settings_options = set(kwargs) - explicit_options
    if generic_args:
        kwargs.update(generic_args)
        settings_options.update(generic_args)
    if "compression" in kwargs:
        kwargs.setdefault("compress", kwargs.pop("compression"))
    dsn_database = kwargs.pop("database", None)
    database = database or dsn_database
    kwargs.pop("secure", None)
    if (
        access_token is not None
        or token_provider is not None
        or any(kwargs.pop(name, None) is not None for name in ("access_token", "token_provider"))
    ):
        raise NotSupportedError("Token authentication is not supported by the TCP interface. Use the HTTP interface.")
    _coerce_numeric_options(kwargs, _TCP_INT_OPTIONS, _TCP_FLOAT_OPTIONS)
    client_params = signature(client_type).parameters
    http_params = signature(HttpClient).parameters
    client_kwargs = {}
    ignored = {"headers"} if headers is not None else set()
    for name, value in kwargs.items():
        if name.startswith("ch_"):
            tcp_settings[name[3:]] = value
        elif interface == "tcp" and name in _TLS_OPTIONS:
            if value is not None and (name != "verify" or value is not True):
                ignored.add(name)
        elif name in client_params and name not in ("host", "port", "username", "password", "database", "settings"):
            client_kwargs[name] = value
        elif name in settings_options and name not in http_params and name not in extra_http_options:
            tcp_settings[name] = value
        else:
            ignored.add(name)
    if ignored:
        logger.warning("Ignoring arguments with no TCP meaning: %s", ", ".join(sorted(ignored)))
    if interface == "tcps" and client_kwargs.get("client_cert") and not username:
        _, tls_mode = _normalize_tls_options(client_kwargs.get("verify", True), client_kwargs.get("tls_mode"))
        if tls_mode in (None, "mutual"):
            raise ProgrammingError("username parameter is required for Mutual TLS authentication")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return (host, port, username or "default", password or "", database, tcp_settings), {
        "secure": interface == "tcps",
        **client_kwargs,
    }


def create_client(
    *,
    host: str | None = None,
    username: str | None = None,
    password: str = "",
    access_token: str | None = None,
    token_provider: Callable[[], str] | None = None,
    database: str | None = None,
    interface: str | None = None,
    port: int | None = None,
    secure: bool | int | str | None = False,
    dsn: str | None = None,
    settings: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    generic_args: dict[str, Any] | None = None,
    **kwargs,
) -> Client:
    """
    The preferred method to get a ClickHouse Connect Client instance

    :param host: The hostname or IP address of the ClickHouse server. If not set, localhost will be used.
    :param username: The ClickHouse username. If not set, the default ClickHouse user will be used.
      Should not be set if `access_token` is used.
    :param password: The password for username.
      Should not be set if `access_token` is used.
    :param access_token: JWT access token (ClickHouse Cloud feature).
      Should not be set if `username`/`password` are used.
    :param token_provider: A callable returning a JWT access token (ClickHouse Cloud feature). Called for the initial token and
      after a write or eligible read receives a 516 response without a query ID header.
      The client retries an eligible read once. A write raises the original error.
      Should not be set if `access_token` or `username`/`password` are used.
    :param database:  The default database for the connection. If not set, ClickHouse Connect will use the
     default database for username.
    :param interface: Must be http, https, chdb, tcp, or tcps. Defaults to http, or to https if port is set to 8443 or 443
      or for an https:// DSN.
      The experimental tcp value connects over the native TCP protocol on port 9000 by default. It requires
      clickhouse-connect-core 0.3.0 or later, installed via the tcp extra: pip install "clickhouse-connect[tcp]".
      The experimental chdb value returns a client backed by an embedded in-process chDB engine instead of a
      ClickHouse server. It requires the chdb package and accepts the path and chdb_options keyword arguments,
      while HTTP connection arguments are ignored.
    :param port: Defaults to 8123 for HTTP, 8443 for HTTPS, 9000 for plain TCP, or 9440 for TCP with TLS.
    :param secure: Enable TLS. For native TCP, interface="tcps" also enables TLS.
    :param dsn: A string in standard DSN (Data Source Name) format. Other connection values (such as host or user)
      will be extracted from this string if not set otherwise. A chdb scheme selects the chdb backend, e.g.
      chdb://memory, chdb://memory/my_database, or chdb:///on/disk/path. As with HTTP connections, a database
      named in the DSN must already exist, so the my_database form only works when joining an engine where an
      earlier client created it. String values for pure boolean and numeric HTTP client options are converted to their
      declared types.
    :param settings: ClickHouse server settings to be used with the session/every request
    :param headers: Additional HTTP headers to send with every request. This can be used for proxy or gateway
      authentication, such as Cloudflare Access service token headers. These headers are applied after driver defaults,
      so they can intentionally override headers such as Authorization or User-Agent.
    :param generic_args: Used internally to parse DBAPI connection strings into keyword arguments and ClickHouse settings.
      It is not recommended to use this parameter externally.

    :param kwargs: Recognized keyword arguments (used by the HTTP client), see below

    :param compress: Enable compression for inserts and query results.  For HTTP, True advertises every available
      method and compresses inserts with lz4, or zstd when lz4 is not installed.  Use 'lz4', 'zstd', 'br', or 'gzip'
      to select a codec.  For TCP, True requests ZSTD responses and keeps the server codec if the user cannot
      change network_compression_method. 'lz4' or 'zstd' requests that response codec. Compressed TCP inserts
      always use LZ4.
    :param compress_queries: If True, also compress the SQL text of HTTP queries and commands, with the method that
      compress selects for inserts.  Form data, such as external data, is also compressed if the server is 26.8 or later.
      Default: False
    :param query_limit: Default LIMIT on returned rows.  0 means no limit
    :param connect_timeout: Timeout in seconds for establishing a new HTTP connection, excluding pool wait time.
    :param send_receive_timeout: Read timeout in seconds for http connection
    :param client_name: Prefix for the generated HTTP User-Agent or native TCP client name. In
      system.query_log, HTTP records it in http_user_agent and TCP records it in client_name.
    :param send_progress: Deprecated, has no effect.  Previous functionality is now automatically determined
    :param verify: Verify the server certificate in secure/https mode
    :param ca_cert: If verify is True, the file path to Certificate Authority root to validate ClickHouse server
     certificate, in .pem format.  Replaces the system CA store.  Ignored if verify is False.  This is not
     necessary if the ClickHouse server certificate is trusted by the operating system.  To trust the maintained
     list of "global" public root certificates maintained by the Python 'certifi' package, set ca_cert to 'certifi'
    :param client_cert: File path to a TLS Client certificate in .pem format.  This file should contain any
      applicable intermediate certificates
    :param client_cert_key: File path to the private key for the Client Certificate.  Required if the private key
      is not included the Client Certificate key file
    :param session_id: ClickHouse session id.  If not specified and the common setting 'autogenerate_session_id'
      is True, the client will generate a UUID1 session id
    :param pool_mgr: Optional urllib3 PoolManager for this client.  Useful for creating separate connection
      pools for multiple client endpoints for applications with many clients
    :param dedicated_pool: Create a separate connection pool owned and closed by this client. Default: False.
      Cannot be combined with pool_mgr.
    :param http_proxy: http proxy address.  Equivalent to setting the HTTP_PROXY environment variable
    :param https_proxy: https proxy address.  Equivalent to setting the HTTPS_PROXY environment variable
    :param server_host_name: This is the server host name that will be checked against a TLS certificate for
      validity.  This option can be used if using an ssh_tunnel or other indirect means to an ClickHouse server
      where the `host` argument refers to the tunnel or proxy and not the actual ClickHouse server
    :param tz_source: Controls how the client determines the fallback timezone for DateTime columns without an
      explicit timezone. "auto" (default) auto-detects based on DST safety of server timezone. "server" always
      uses the server timezone. "local" always uses the local timezone.
    :param tz_mode: Controls timezone-aware behavior for UTC DateTime columns. "naive_utc" (default) returns
      naive UTC timestamps. "aware" forces timezone-aware UTC datetimes. "schema" returns datetimes that
      match the server's column definition which means timezone-aware when the column defines a timezone and naive
      for bare DateTime columns.
    :param autogenerate_session_id: If set, this will override the 'autogenerate_session_id' common setting.
    :param form_encode_query_params: If True, always send query parameters as form-encoded data in the request body
      instead of as URL parameters. When False, large parameter payloads are still automatically sent as form data to
      avoid exceeding URL length limits, except for queries using binary parameter binds, which are only form-encoded
      when this is True. Only available for query operations (not inserts). Default: False
    :param native_codec: selects the codec for client-managed FORMAT Native query and insert paths. 'python' (default)
      uses the Python/Cython codec. 'rust' prefers the compiled _ch_core codec and routes unsupported options or types
      to Python. 'rust_strict' raises instead of routing. It covers query, query_np, query_df, their block and row
      stream variants, and inserts including insert_df. Falls back to the common setting 'native_codec', which can be
      seeded by the CLICKHOUSE_CONNECT_NATIVE_CODEC environment variable. Does not affect the Arrow methods
      (query_arrow, query_df_arrow, insert_arrow), raw, JSON, or caller-provided byte streams. The rust codecs
      require the separate clickhouse-connect-core wheel, installed via the rust extra:
      pip install clickhouse-connect[rust]. Ignored for interface="chdb". For interface="tcp" the default is 'rust',
      and the common setting is not used.
    :return: ClickHouse Connect Client instance
    """
    if _is_chdb_target(interface, dsn):
        ignored_args = {
            name: value
            for name, value in (
                ("host", host),
                ("port", port),
                ("username", username),
                ("password", password),
                ("access_token", access_token),
                ("token_provider", token_provider),
                ("secure", secure),
                ("headers", headers),
            )
            if value not in (None, "", False)
        }
        return _create_chdb_client(database, dict(settings or {}), dsn, kwargs, generic_args, ignored_args)
    explicit_options = set(kwargs)
    host, username, password, port, database, interface = _parse_connection_params(
        host, username, password, port, database, interface, secure, dsn, kwargs, generic_args
    )
    headers = _pop_headers_arg(headers, kwargs)
    if interface in ("tcp", "tcps"):
        from clickhouse_connect.driver._tcpclient import TcpClient

        client_args, client_kwargs = _tcp_client_args(
            TcpClient,
            host,
            port,
            username,
            password,
            database,
            interface,
            settings,
            headers,
            generic_args,
            access_token,
            token_provider,
            explicit_options,
            kwargs,
        )
        return TcpClient(*client_args, **client_kwargs)
    _validate_access_token(access_token, token_provider, username, password)

    settings = settings or {}
    if interface.startswith("http"):
        if generic_args:
            client_params = signature(HttpClient).parameters
            for name, value in generic_args.items():
                if name == "headers":
                    if headers is None:
                        headers = value
                elif name in client_params:
                    kwargs[name] = value
                elif name == "compression":
                    if "compress" not in kwargs:
                        kwargs["compress"] = value
                else:
                    if name.startswith("ch_"):
                        name = name[3:]
                    settings[name] = value
        _coerce_bool_options(kwargs)
        _coerce_numeric_options(kwargs, _SYNC_INT_OPTIONS)
        # token auth may also arrive via generic_args (DB-API connect_args); pop both so neither is passed twice
        generic_access = kwargs.pop("access_token", None)
        generic_token = kwargs.pop("token_provider", None)
        access_token = access_token or generic_access
        token_provider = token_provider or generic_token
        _validate_access_token(access_token, token_provider, username, password)
        _validate_headers(headers)
        return HttpClient(
            interface,
            host,
            port,
            username or "",
            password,
            database,
            access_token,
            token_provider=token_provider,
            settings=settings,
            headers=headers,
            **kwargs,
        )
    raise ProgrammingError(f"Unrecognized client type {interface}")


# Keep the existing AsyncClient return type for general callers. TCP literals take priority.
@overload
async def create_async_client(  # type: ignore[overload-overlap]
    *,
    host: str | None = None,
    username: str | None = None,
    password: str = "",
    access_token: str | None = None,
    token_provider: Callable[[], str | Awaitable[str]] | None = None,
    database: str | None = None,
    interface: Literal["tcp", "tcps"],
    port: int | None = None,
    secure: bool | int | str | None = False,
    dsn: str | None = None,
    settings: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    generic_args: dict[str, Any] | None = None,
    connector_limit: int | None = None,
    connector_limit_per_host: int | None = None,
    keepalive_timeout: float | None = None,
    **kwargs: Any,
) -> TcpAsyncClient: ...


@overload
async def create_async_client(
    *,
    host: str | None = None,
    username: str | None = None,
    password: str = "",
    access_token: str | None = None,
    token_provider: Callable[[], str | Awaitable[str]] | None = None,
    database: str | None = None,
    interface: str | None = None,
    port: int | None = None,
    secure: bool | int | str | None = False,
    dsn: str | None = None,
    settings: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    generic_args: dict[str, Any] | None = None,
    connector_limit: int | None = None,
    connector_limit_per_host: int | None = None,
    keepalive_timeout: float | None = None,
    **kwargs: Any,
) -> AsyncClient: ...


async def create_async_client(
    *,
    host: str | None = None,
    username: str | None = None,
    password: str = "",
    access_token: str | None = None,
    token_provider: Callable[[], str | Awaitable[str]] | None = None,
    database: str | None = None,
    interface: str | None = None,
    port: int | None = None,
    secure: bool | int | str | None = False,
    dsn: str | None = None,
    settings: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    generic_args: dict[str, Any] | None = None,
    connector_limit: int | None = None,
    connector_limit_per_host: int | None = None,
    keepalive_timeout: float | None = None,
    **kwargs: Any,
) -> AsyncClient | TcpAsyncClient:
    """
    The preferred method to get an async ClickHouse Connect Client instance.
    HTTP requires the async extra: pip install clickhouse-connect[async].
    Native TCP requires only the tcp extra: pip install clickhouse-connect[tcp].

    For sync version, see create_client.

    Unlike sync version, the 'autogenerate_session_id' setting by default is False.

    :param host: The hostname or IP address of the ClickHouse server. If not set, localhost will be used.
    :param username: The ClickHouse username. If not set, the default ClickHouse user will be used.
    :param password: The password for username.
    :param access_token: JWT access token.
    :param token_provider: A callable returning a JWT access token. Called for the initial token and
      after a write or eligible read receives a 516 response without a query ID header.
      The client retries an eligible read once. A write raises the original error.
      Multiple requests may refresh concurrently, so the callable must be safe to invoke in parallel.
    :param database:  The default database for the connection. If not set, ClickHouse Connect will use the
     default database for username.
    :param interface: Must be http, https, tcp, or tcps. Defaults to http, or to https on port 8443 or 443
      or for an https:// DSN.
      The experimental tcp and tcps values select the native TCP protocol. A tcp:// or tcps:// DSN also selects it.
    :param port: Defaults to 8123 for HTTP, 8443 for HTTPS, 9000 for plain TCP, or 9440 for TCP with TLS.
    :param secure: Enable TLS. For native TCP, interface="tcps" also enables TLS.
    :param dsn: A string in standard DSN (Data Source Name) format. Other connection values (such as host or user)
      will be extracted from this string if not set otherwise. Pure boolean and numeric async client options in the
      DSN are converted to their declared types.
    :param settings: ClickHouse server settings to be used with the session/every request
    :param headers: Additional HTTP headers to send with every request. This can be used for proxy or gateway
      authentication, such as Cloudflare Access service token headers. These headers are applied after driver defaults,
      so they can intentionally override headers such as Authorization or User-Agent.
    :param generic_args: Used internally to parse DBAPI connection strings into keyword arguments and ClickHouse settings.
      It is not recommended to use this parameter externally
    :param connector_limit: Maximum number of allowable connections to the server. Defaults to 100.
    :param connector_limit_per_host: Maximum number of connections per host. Defaults to 20.
    :param keepalive_timeout: Time limit on idle keepalive connections. Defaults to 30 seconds. Explicit non-None
      connector arguments take precedence over DSN and generic_args values; generic_args take precedence over the DSN.
    :param kwargs: Recognized keyword arguments for the selected interface, see below

    :param compress: Enable compression for inserts and query results.  For HTTP, True advertises every available
      method and compresses inserts with lz4, or zstd when lz4 is not installed.  Use 'lz4', 'zstd', 'br', or 'gzip'
      to select a codec.  For TCP, True requests ZSTD responses and keeps the server codec if the user cannot
      change network_compression_method. 'lz4' or 'zstd' requests that response codec. Compressed TCP inserts
      always use LZ4.
    :param compress_queries: If True, also compress the SQL text of HTTP queries and commands, with the method that
      compress selects for inserts.  Form data, such as external data, is also compressed if the server is 26.8 or later.
      Default: False
    :param query_limit: Default LIMIT on returned rows.  0 means no limit
    :param connect_timeout: Timeout in seconds for establishing a new HTTP connection, excluding pool wait time.
    :param send_receive_timeout: Read timeout in seconds for http connection
    :param client_name: Prefix for the generated HTTP User-Agent or native TCP client name. In
      system.query_log, HTTP records it in http_user_agent and TCP records it in client_name.
    :param verify: Verify the server certificate in secure/https mode
    :param ca_cert: If verify is True, the file path to Certificate Authority root to validate ClickHouse server
     certificate, in .pem format.  Replaces the system CA store.  Ignored if verify is False.  This is not
     necessary if the ClickHouse server certificate is trusted by the operating system.  To trust the maintained
     list of "global" public root certificates maintained by the Python 'certifi' package, set ca_cert to 'certifi'
    :param client_cert: File path to a TLS Client certificate in .pem format.  This file should contain any
      applicable intermediate certificates
    :param client_cert_key: File path to the private key for the Client Certificate.  Required if the private key
      is not included the Client Certificate key file
    :param session_id: ClickHouse session id.  If not specified and the common setting 'autogenerate_session_id'
      is True, the client will generate a UUID1 session id
    :param dedicated_pool: Accepted for compatibility. Async clients always own a separate connection pool,
      regardless of this option.
    :param http_proxy: http proxy address.  Equivalent to setting the HTTP_PROXY environment variable
    :param https_proxy: https proxy address.  Equivalent to setting the HTTPS_PROXY environment variable
    :param server_host_name: This is the server host name that will be checked against a TLS certificate for
      validity.  This option can be used if using an ssh_tunnel or other indirect means to an ClickHouse server
      where the `host` argument refers to the tunnel or proxy and not the actual ClickHouse server
    :param tz_source: Controls how the client determines the fallback timezone for DateTime columns without an
      explicit timezone. "auto" (default) auto-detects based on DST safety of server timezone. "server" always
      uses the server timezone. "local" always uses the local timezone.
    :param tz_mode: Controls timezone-aware behavior for UTC DateTime columns. "naive_utc" (default) returns
      naive UTC timestamps. "aware" forces timezone-aware UTC datetimes. "schema" returns datetimes that
      match the server's column definition which means timezone-aware when the column defines a timezone and naive
      for bare DateTime columns.
    :param autogenerate_session_id: If set, this will override the 'autogenerate_session_id' common setting.
    :param form_encode_query_params: If True, always send query parameters as form-encoded data in the request body
      instead of as URL parameters. When False, large parameter payloads are still automatically sent as form data to
      avoid exceeding URL length limits, except for queries using binary parameter binds, which are only form-encoded
      when this is True. Only available for query operations (not inserts). Default: False
    :param native_codec: selects the codec for client-managed FORMAT Native query and insert paths. 'python' (default)
      uses the Python/Cython codec. 'rust' prefers the compiled _ch_core codec and routes unsupported options or types
      to Python. 'rust_strict' raises instead of routing. It covers query, query_np, query_df, their block and row
      stream variants, and inserts including insert_df. Falls back to the common setting 'native_codec', which can be
      seeded by the CLICKHOUSE_CONNECT_NATIVE_CODEC environment variable. Does not affect the Arrow methods
      (query_arrow, query_df_arrow, insert_arrow), raw, JSON, or caller-provided byte streams. The rust codecs
      require the separate clickhouse-connect-core wheel, installed via the rust extra:
      pip install clickhouse-connect[rust].
    :return: ClickHouse Connect AsyncClient instance
    """
    if _is_chdb_target(interface, dsn):
        raise ProgrammingError("The chdb backend does not support the async client. Use get_client instead.")
    if _is_tcp_target(interface, dsn):
        from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient

        connector_args = {
            name: value
            for name, value in (
                ("connector_limit", connector_limit),
                ("connector_limit_per_host", connector_limit_per_host),
                ("keepalive_timeout", keepalive_timeout),
            )
            if value is not None
        }
        explicit_options = set(kwargs) | set(connector_args)
        host, username, password, port, database, interface = _parse_connection_params(
            host, username, password, port, database, interface, secure, dsn, kwargs, generic_args
        )
        headers = _pop_headers_arg(headers, kwargs)
        kwargs.update(connector_args)
        client_args, client_kwargs = _tcp_client_args(
            TcpAsyncClient,
            host,
            port,
            username,
            password,
            database,
            interface,
            settings,
            headers,
            generic_args,
            access_token,
            token_provider,
            explicit_options,
            kwargs,
            _ASYNC_CONNECTOR_OPTIONS,
        )
        tcp_client = TcpAsyncClient(*client_args, **client_kwargs)
        await tcp_client._initialize()
        return tcp_client

    try:
        from clickhouse_connect.driver.asyncclient import AsyncClient as _AsyncClient
    except ModuleNotFoundError as ex:
        if ex.name == "aiohttp" or (ex.name and ex.name.startswith("aiohttp.")):
            raise ImportError("Async support requires aiohttp. Install with: pip install clickhouse-connect[async]") from ex
        raise

    if "pool_mgr" in kwargs:
        raise ProgrammingError(
            "pool_mgr is not supported by the async client. "
            "Use connector_limit and connector_limit_per_host to configure connection pooling."
        )

    host, username, password, port, database, interface = _parse_connection_params(
        host, username, password, port, database, interface, secure, dsn, kwargs, generic_args
    )
    dsn_connector_options = {name: kwargs.pop(name, None) for name in _ASYNC_CONNECTOR_OPTIONS}
    headers = _pop_headers_arg(headers, kwargs)
    _validate_access_token(access_token, token_provider, username, password)

    settings = settings or {}
    generic_connector_options: dict[str, Any] = {}
    if generic_args:
        client_params = signature(_AsyncClient).parameters
        for name, value in generic_args.items():
            if name == "headers":
                if headers is None:
                    headers = value
            elif name in _ASYNC_CONNECTOR_OPTIONS:
                generic_connector_options[name] = value
            elif name in client_params:
                kwargs[name] = value
            elif name == "compression":
                if "compress" not in kwargs:
                    kwargs["compress"] = value
            else:
                if name.startswith("ch_"):
                    name = name[3:]
                settings[name] = value

    if "autogenerate_session_id" not in kwargs:
        kwargs["autogenerate_session_id"] = False

    _coerce_bool_options(kwargs)
    _coerce_numeric_options(kwargs, _ASYNC_INT_OPTIONS, _ASYNC_FLOAT_OPTIONS)
    connector_options: dict[str, Any] = {}
    for name, explicit_value, default in (
        ("connector_limit", connector_limit, 100),
        ("connector_limit_per_host", connector_limit_per_host, 20),
        ("keepalive_timeout", keepalive_timeout, 30.0),
    ):
        value = explicit_value
        if value is None:
            value = generic_connector_options.get(name)
        if value is None:
            value = dsn_connector_options.get(name)
        connector_options[name] = default if value is None else value
    _coerce_numeric_options(connector_options, _ASYNC_CONNECTOR_INT_OPTIONS, _ASYNC_CONNECTOR_FLOAT_OPTIONS)
    connector_limit = connector_options["connector_limit"]
    connector_limit_per_host = connector_options["connector_limit_per_host"]
    keepalive_timeout = connector_options["keepalive_timeout"]

    # token auth may also arrive via generic_args (DB-API connect_args); pop both so neither is passed twice
    generic_access = kwargs.pop("access_token", None)
    generic_token = kwargs.pop("token_provider", None)
    access_token = access_token or generic_access
    token_provider = token_provider or generic_token
    _validate_access_token(access_token, token_provider, username, password)
    _validate_headers(headers)
    client = _AsyncClient(
        interface=interface,
        host=host,
        port=port,
        username=username,
        password=password,
        database=database,
        access_token=access_token,
        token_provider=token_provider,
        settings=settings,
        headers=headers,
        connector_limit=connector_limit,
        connector_limit_per_host=connector_limit_per_host,
        keepalive_timeout=keepalive_timeout,
        **kwargs,
    )
    await client._initialize()
    return client
