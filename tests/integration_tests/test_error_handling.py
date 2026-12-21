import asyncio
import io
import logging
import ssl
from types import SimpleNamespace

import aiohttp
import pytest
import urllib3.exceptions

from clickhouse_connect.driver.compression import _lz4_frame
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from clickhouse_connect.driver.options import pd
from tests.integration_tests.conftest import TestConfig


def _client_os_error_from(cause: ConnectionError) -> aiohttp.ClientOSError:
    error = aiohttp.ClientOSError(cause.errno, cause.strerror)
    error.__cause__ = cause
    return error


def _client_connection_reset_error() -> aiohttp.ClientConnectionError:
    error_class = getattr(aiohttp, "ClientConnectionResetError", None)
    if error_class is None:
        pytest.skip("aiohttp.ClientConnectionResetError is not available")
    return error_class(104, "Connection reset by peer")


def _client_connector_reset_error() -> aiohttp.ClientConnectorError:
    error = aiohttp.ClientConnectorError(
        SimpleNamespace(host="localhost", port=8123, ssl=True),
        ConnectionResetError(104, "Connection reset by peer"),
    )
    error.__cause__ = error.os_error
    return error


def _client_certificate_error() -> aiohttp.ClientConnectorCertificateError:
    connection_key = SimpleNamespace(host="localhost", port=8123, ssl=True, is_ssl=True)
    return aiohttp.ClientConnectorCertificateError(connection_key, ssl.CertificateError("certificate verify failed"))


def _connection_timeout_error() -> aiohttp.ServerTimeoutError:
    error_class = getattr(aiohttp, "ConnectionTimeoutError", aiohttp.ServerTimeoutError)
    error = error_class("Connection timeout to host http://localhost:8123/")
    error.__cause__ = asyncio.TimeoutError()
    return error


def _socket_timeout_error() -> aiohttp.ServerTimeoutError:
    error_class = getattr(aiohttp, "SocketTimeoutError", aiohttp.ServerTimeoutError)
    return error_class("Timeout on reading data from socket")


@pytest.mark.http_only("HTTP wrong-port error message")
def test_wrong_port_error_message(client_factory, test_config: TestConfig):
    """
    Test that connecting to the wrong port properly propagates
    the error message from ClickHouse.
    """
    if test_config.cloud:
        pytest.skip("Skipping wrong port test in cloud environ.")
    wrong_port = 9000

    with pytest.raises((DatabaseError, OperationalError)) as excinfo:
        client_factory(port=wrong_port)

    error_message = str(excinfo.value)
    assert f"Port {wrong_port} is for clickhouse-client program" in error_message or "You must use port 8123 for HTTP" in error_message


def test_connection_refused_error(client_factory, test_config: TestConfig, caplog):
    """
    Test that connecting to a port where nothing is listening
    produces a clear error message.
    """
    if test_config.cloud:
        pytest.skip("Skipping connection refused test in cloud environ.")
    # Suppress urllib3 and aiohttp connection warnings
    urllib3_logger = logging.getLogger("urllib3.connectionpool")
    original_urllib3_level = urllib3_logger.level
    urllib3_logger.setLevel(logging.CRITICAL)

    # Swallow logging messages to prevent polluting pytest output
    caplog.set_level(logging.CRITICAL)

    try:
        # Below every ephemeral port range, so it is never picked as a source port
        with pytest.raises(OperationalError) as excinfo:
            client_factory(host="127.0.0.1", port=1)

        error_message = str(excinfo.value)
        assert (
            "Connection refused" in error_message
            or "Failed to establish a new connection" in error_message
            or "Cannot connect to host" in error_message
            or "Connect call failed" in error_message
        )
    finally:
        # Restore the original logging level
        urllib3_logger.setLevel(original_urllib3_level)


def test_successful_connection(client_factory, call):
    """Verify that connecting to the correct port works properly."""
    # Connect to the configured port (uses defaults from test_config)
    client = client_factory()

    # Simple query to verify connection works
    result = call(client.command, "SELECT 1")
    assert result == 1


@pytest.mark.parametrize(
    "disconnect_exc",
    [aiohttp.ServerDisconnectedError(), aiohttp.ServerDisconnectedError("Connection reset by peer")],
    ids=["bare", "connection_reset"],
)
@pytest.mark.parametrize("disconnect_count", [1, 2])
@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_retry_on_server_disconnected(test_native_async_client, mocker, disconnect_count, disconnect_exc):
    """
    aiohttp raises ServerDisconnectedError when the server (or an upstream load
    balancer) closes pooled keep-alive connections between requests. A burst of
    drops can leave several stale sockets in the pool, so the first retry can
    still pick up a bad one. The async client must keep retrying up to
    query_retries so the query succeeds as long as a healthy connection
    eventually becomes available. Both the bare default message and the
    "Connection reset" variant must trigger the retry path.
    """
    real_request = test_native_async_client._session.request
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts <= disconnect_count:
            raise disconnect_exc
        return await real_request(*args, **kwargs)

    mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)

    result = await test_native_async_client.query("SELECT 13")

    assert attempts == disconnect_count + 1
    assert result.result_rows[0][0] == 13


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_server_disconnected_raises_after_retry(test_native_async_client, mocker):
    """
    If the disconnect is not transient and the retry also fails, the error must
    still surface as OperationalError so callers can react.
    """
    mocker.patch.object(
        test_native_async_client._session,
        "request",
        side_effect=aiohttp.ServerDisconnectedError(),
    )

    with pytest.raises(OperationalError) as excinfo:
        await test_native_async_client.query("SELECT 13")

    assert "Server disconnected" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, aiohttp.ServerDisconnectedError)


@pytest.mark.parametrize(
    "disconnect_factory",
    [
        pytest.param(
            lambda: _client_os_error_from(ConnectionResetError(104, "Connection reset by peer")),
            id="client_os_error_reset_cause",
        ),
        pytest.param(
            lambda: _client_os_error_from(BrokenPipeError(32, "Broken pipe")),
            id="client_os_error_broken_pipe_cause",
        ),
        pytest.param(
            _client_connection_reset_error,
            id="client_connection_reset_error",
        ),
    ],
)
@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_retry_on_remote_close_client_connection_error(test_native_async_client, mocker, disconnect_factory):
    """Retries aiohttp remote-close connection errors when the body can be replayed."""
    real_request = test_native_async_client._session.request
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise disconnect_factory()
        return await real_request(*args, **kwargs)

    mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)

    result = await test_native_async_client.query("SELECT 13")

    assert attempts == 2
    assert result.result_rows[0][0] == 13


@pytest.mark.parametrize(
    "error_factory",
    [
        pytest.param(
            lambda: aiohttp.ClientConnectionError("generic connection failure"),
            id="generic_connection_error",
        ),
        pytest.param(
            _socket_timeout_error,
            id="socket_timeout",
        ),
        pytest.param(
            _client_connector_reset_error,
            id="connector_reset_error",
        ),
        pytest.param(
            _client_certificate_error,
            id="certificate_error",
        ),
        pytest.param(
            lambda: aiohttp.ServerFingerprintMismatch(b"expected", b"got", "localhost", 8123),
            id="fingerprint_mismatch",
        ),
    ],
)
@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_non_remote_close_connection_errors_are_not_retried(test_native_async_client, mocker, error_factory):
    """Does not retry unsafe or non-stale aiohttp connection errors."""
    attempts = 0

    async def failing_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise error_factory()

    mocker.patch.object(test_native_async_client._session, "request", side_effect=failing_request)

    with pytest.raises(OperationalError) as excinfo:
        await test_native_async_client.query("SELECT 13")

    assert attempts == 1
    assert isinstance(excinfo.value.__cause__, aiohttp.ClientConnectionError)


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_is_retried(test_native_async_client, mocker):
    """A connect-phase timeout gets the same one retry as the sync transport."""
    real_request = test_native_async_client._session.request
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise _connection_timeout_error()
        return await real_request(*args, **kwargs)

    mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)

    result = await test_native_async_client.query("SELECT 13")

    assert attempts == 2
    assert result.result_rows[0][0] == 13


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_stops_after_one_retry(test_native_async_client, mocker):
    """The connect retry is independent of the larger query retry budget."""
    errors = []

    async def failing_request(*args, **kwargs):
        error = _connection_timeout_error()
        errors.append(error)
        raise error

    request = mocker.patch.object(test_native_async_client._session, "request", side_effect=failing_request)

    with pytest.raises(OperationalError) as excinfo:
        await test_native_async_client.query("SELECT 13")

    assert request.call_count == 2
    assert excinfo.value.__cause__ is errors[-1]


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_does_not_consume_query_retry_budget(test_native_async_client, mocker):
    """A connect timeout leaves both query retries available for HTTP status failures."""
    real_request = test_native_async_client._session.request
    response_503 = mocker.Mock(status=503, headers={})
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise _connection_timeout_error()
        if attempts < 4:
            return response_503
        return await real_request(*args, **kwargs)

    mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)

    result = await test_native_async_client.query("SELECT 13")

    assert attempts == 4
    assert response_503.close.call_count == 2
    assert result.result_rows == [(13,)]


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_remote_close_keeps_shared_query_retry_budget(test_native_async_client, mocker):
    """An earlier HTTP retry still counts against later stale connection failures."""
    response_503 = mocker.Mock(status=503, headers={})
    attempts = 0

    async def failing_request(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return response_503
        raise aiohttp.ServerDisconnectedError()

    mocker.patch.object(test_native_async_client._session, "request", side_effect=failing_request)

    with pytest.raises(OperationalError) as excinfo:
        await test_native_async_client.query("SELECT 13")

    assert attempts == 3
    assert response_503.close.call_count == 1
    assert isinstance(excinfo.value.__cause__, aiohttp.ServerDisconnectedError)


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_does_not_replay_consumed_generator(test_native_async_client, mocker, table_context):
    """A redirect can consume a raw generator before a connection timeout."""
    real_request = test_native_async_client._session.request
    consumed = 0
    attempts = 0

    async def chunks():
        nonlocal consumed
        consumed += 1
        yield b"13\n"

    body = chunks()

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        data = kwargs.get("data")
        if data is body:
            attempts += 1
            if attempts == 1:
                async for _ in data:
                    pass
                raise _connection_timeout_error()
        return await real_request(*args, **kwargs)

    with table_context("raw_insert_generator_connect_timeout", ["key Int32"]):
        mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)
        with pytest.raises(OperationalError):
            await test_native_async_client.raw_insert("raw_insert_generator_connect_timeout", ["key"], body, fmt="CSV")
        rows = (await test_native_async_client.query("SELECT key FROM raw_insert_generator_connect_timeout")).result_rows

    assert attempts == 1
    assert consumed == 1
    assert rows == []


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_does_not_replay_consumed_binary_io(test_native_async_client, mocker, table_context):
    """A redirect can consume a raw file body before a connection timeout."""
    real_request = test_native_async_client._session.request
    body = io.BytesIO(b"13\n")
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        data = kwargs.get("data")
        if data is body:
            attempts += 1
            if attempts == 1:
                assert data.read() == b"13\n"
                raise _connection_timeout_error()
        return await real_request(*args, **kwargs)

    with table_context("raw_insert_connect_timeout", ["key Int32"]):
        mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)
        with pytest.raises(OperationalError):
            await test_native_async_client.raw_insert("raw_insert_connect_timeout", ["key"], body, fmt="CSV")
        rows = (await test_native_async_client.query("SELECT key FROM raw_insert_connect_timeout")).result_rows

    assert attempts == 1
    assert rows == []


@pytest.mark.parametrize("body", [b"13\n79\n", bytearray(b"13\n79\n"), "13\n79\n"], ids=["bytes", "bytearray", "str"])
@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_retries_replayable_body(test_native_async_client, mocker, table_context, body):
    """A consumed wrapper is replaced before retrying a replayable raw insert."""
    real_request = test_native_async_client._session.request
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        data = kwargs.get("data")
        if isinstance(data, io.BytesIO):
            attempts += 1
            if attempts == 1:
                assert data.read().endswith(b"13\n79\n")
                raise _connection_timeout_error()
        return await real_request(*args, **kwargs)

    with table_context("raw_insert_replayable_connect_timeout", ["key Int32"]):
        request = mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)
        await test_native_async_client.raw_insert("raw_insert_replayable_connect_timeout", ["key"], body, fmt="CSV")
        mocker.stop(request)
        rows = (await test_native_async_client.query("SELECT key FROM raw_insert_replayable_connect_timeout ORDER BY key")).result_rows

    assert attempts == 2
    assert rows == [(13,), (79,)]


@pytest.mark.http_only("aiohttp request retries")
@pytest.mark.asyncio
async def test_async_connection_timeout_rebuilds_consumed_insert_body(test_native_async_client, mocker, table_context):
    """A consumed Native insert body is rebuilt before retrying a connection timeout."""
    real_request = test_native_async_client._session.request
    attempts = 0

    async def flaky_request(*args, **kwargs):
        nonlocal attempts
        data = kwargs.get("data")
        if hasattr(data, "__aiter__"):
            attempts += 1
            if attempts == 1:
                chunks = [chunk async for chunk in data]
                assert b"".join(chunks)
                raise _connection_timeout_error()
        return await real_request(*args, **kwargs)

    with table_context("insert_rebuild_connect_timeout", ["key Int32", "name String"]):
        mocker.patch.object(test_native_async_client._session, "request", side_effect=flaky_request)
        await test_native_async_client.insert(
            "insert_rebuild_connect_timeout",
            [[13, "user_1"], [79, "user_2"]],
            column_names=["key", "name"],
        )
        rows = (await test_native_async_client.query("SELECT key, name FROM insert_rebuild_connect_timeout ORDER BY key")).result_rows

    assert attempts == 2
    assert rows == [(13, "user_1"), (79, "user_2")]


@pytest.mark.parametrize(
    "remote_close_error",
    [
        pytest.param(lambda: ConnectionResetError("Connection reset by peer"), id="connection_reset"),
        pytest.param(lambda: BrokenPipeError("Broken pipe"), id="broken_pipe"),
    ],
)
@pytest.mark.http_only("HTTP wire retries")
def test_sync_retry_on_remote_close_error(test_client, mocker, remote_close_error):
    """urllib3 surfaces stale keep-alive RST/EPIPE as ProtocolError with the OS error chained via __context__."""
    real_request = test_client.http.request
    attempts = 0

    def flaky_request(method, url, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            try:
                raise remote_close_error()
            except (ConnectionResetError, BrokenPipeError):
                raise urllib3.exceptions.ProtocolError("Connection aborted.")  # noqa: B904
        return real_request(method, url, **kwargs)

    mocker.patch.object(test_client.http, "request", side_effect=flaky_request)

    result = test_client.query("SELECT 13")

    assert attempts == 2
    assert result.result_rows[0][0] == 13


@pytest.mark.parametrize("disconnect_count", [1, 2])
@pytest.mark.http_only("HTTP wire retries")
def test_sync_retry_on_connection_reset(test_client, mocker, disconnect_count):
    """
    urllib3 raises ProtocolError("Connection aborted.") with ConnectionResetError
    as __context__ when a pooled keep-alive connection has been closed by the
    server. The sync client must keep retrying up to query_retries so the query
    succeeds as long as a healthy connection eventually becomes available.
    """
    real_request = test_client.http.request
    attempts = 0

    def flaky_request(method, url, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts <= disconnect_count:
            try:
                raise ConnectionResetError("Connection reset by peer")
            except ConnectionResetError:
                raise urllib3.exceptions.ProtocolError("Connection aborted.")  # noqa: B904
        return real_request(method, url, **kwargs)

    mocker.patch.object(test_client.http, "request", side_effect=flaky_request)

    result = test_client.query("SELECT 13")

    assert attempts == disconnect_count + 1
    assert result.result_rows[0][0] == 13


@pytest.mark.parametrize("disconnect_count", [1, 2])
@pytest.mark.http_only("HTTP wire retries")
def test_sync_raw_query_retry_on_connection_reset(test_client, mocker, disconnect_count):
    """Sync raw_query drains query_retries on stale-connection bursts, same as the regular query path."""
    real_request = test_client.http.request
    attempts = 0

    def flaky_request(method, url, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts <= disconnect_count:
            try:
                raise ConnectionResetError("Connection reset by peer")
            except ConnectionResetError:
                raise urllib3.exceptions.ProtocolError("Connection aborted.")  # noqa: B904
        return real_request(method, url, **kwargs)

    mocker.patch.object(test_client.http, "request", side_effect=flaky_request)

    result = test_client.raw_query("SELECT 13")

    assert attempts == disconnect_count + 1
    assert result.strip() == b"13"


def _install_one_shot_reset_mock(client, client_mode, mocker):
    """Drain and reset the first generator-bodied request, then defer to the real transport."""
    attempts = [0]

    if client_mode == "sync":
        real_request = client.http.request

        def flaky_request(method, url, **kwargs):
            body = kwargs.get("body")
            if body is not None and not isinstance(body, (bytes, bytearray, str)):
                attempts[0] += 1
                if attempts[0] == 1:
                    for _ in body:
                        pass
                    try:
                        raise ConnectionResetError("Connection reset by peer")
                    except ConnectionResetError:
                        raise urllib3.exceptions.ProtocolError("Connection aborted.")  # noqa: B904
            return real_request(method, url, **kwargs)

        mocker.patch.object(client.http, "request", side_effect=flaky_request)
    else:
        real_request = client._session.request

        async def flaky_request(*args, **kwargs):
            data = kwargs.get("data")
            if data is not None and hasattr(data, "__aiter__"):
                attempts[0] += 1
                if attempts[0] == 1:
                    async for _ in data:
                        pass
                    raise _client_os_error_from(ConnectionResetError(104, "Connection reset by peer"))
            return await real_request(*args, **kwargs)

        mocker.patch.object(client._session, "request", side_effect=flaky_request)

    return lambda: attempts[0]


@pytest.mark.http_only("HTTP wire retries")
def test_insert_retry_on_connection_reset(param_client, call, client_mode, table_context, mocker):
    """Insert retries and succeeds when the first attempt is hit by a connection reset."""
    with table_context("insert_retry_reset", ["key Int32", "name String"]):
        attempts = _install_one_shot_reset_mock(param_client, client_mode, mocker)

        call(
            param_client.insert,
            "insert_retry_reset",
            [[13, "user_1"], [79, "user_2"]],
            column_names=["key", "name"],
        )
        assert attempts() == 2

        rows = call(param_client.query, "SELECT key, name FROM insert_retry_reset ORDER BY key").result_rows
        assert rows == [(13, "user_1"), (79, "user_2")]


@pytest.mark.http_only("HTTP wire retries")
def test_insert_df_retry_on_connection_reset(param_client, call, client_mode, table_context, mocker):
    """insert_df retries and succeeds when the first attempt is hit by a connection reset."""
    if pd is None:
        pytest.skip("pandas not available")

    with table_context("insert_df_retry_reset", ["key Int32", "name String"]):
        attempts = _install_one_shot_reset_mock(param_client, client_mode, mocker)

        df = pd.DataFrame({"key": [13, 79], "name": ["user_1", "user_2"]})
        call(param_client.insert_df, "insert_df_retry_reset", df)
        assert attempts() == 2

        rows = call(param_client.query, "SELECT key, name FROM insert_df_retry_reset ORDER BY key").result_rows
        assert rows == [(13, "user_1"), (79, "user_2")]


def _install_truncated_body_mock(client, client_mode, mocker):
    """Fail every response body read the way each transport reports a connection lost mid-body."""
    if client_mode == "sync":

        def truncated_request(method, url, **kwargs):
            raise urllib3.exceptions.ProtocolError(
                "Connection broken: IncompleteRead(0 bytes read, 13 more expected)", urllib3.exceptions.IncompleteRead(0, 13)
            )

        mocker.patch.object(client.http, "request", side_effect=truncated_request)
    else:
        real_request = client._session.request

        async def truncated_request(*args, **kwargs):
            response = await real_request(*args, **kwargs)
            # Fail the body stream itself, so both response.read() and chunked reads of the body see it.
            response.content.set_exception(aiohttp.ClientPayloadError("Response payload is not completed"))
            return response

        mocker.patch.object(client._session, "request", side_effect=truncated_request)


@pytest.mark.parametrize(
    "method, statement",
    [("raw_query", "SELECT 13"), ("command", "SELECT 13"), ("query", "SELECT 13 LIMIT 0")],
    ids=["raw_query", "command", "columns_only_query"],
)
@pytest.mark.http_only("HTTP wire retries")
def test_truncated_response_body_raises_operational_error(param_client, call, client_mode, mocker, method, statement):
    """A connection lost while reading a full response body surfaces as OperationalError from both clients."""
    _install_truncated_body_mock(param_client, client_mode, mocker)

    with pytest.raises(OperationalError) as excinfo:
        call(getattr(param_client, method), statement)

    expected_cause = urllib3.exceptions.ProtocolError if client_mode == "sync" else aiohttp.ClientPayloadError
    assert isinstance(excinfo.value.__cause__, expected_cause)


@pytest.mark.skipif(_lz4_frame is None, reason="lz4 is not installed")
@pytest.mark.http_only("HTTP response compression")
def test_lz4_response_and_error_decompression(client_factory, call, client_mode):
    """lz4 response bodies and server errors decompress in full."""
    client = client_factory(compress="lz4")

    # Sync raw_query and command do not yet decode lz4 bodies.
    if client_mode == "async":
        lz4_body = {"Accept-Encoding": "lz4"}
        raw_body = call(
            client.raw_query,
            "SELECT number FROM numbers(10000)",
            fmt="TabSeparated",
            transport_settings=lz4_body,
        )
        raw_lines = raw_body.splitlines()
        assert len(raw_lines) == 10000
        assert raw_lines[-1] == b"9999"

        cmd_body = call(
            client.command,
            "SELECT number FROM numbers(10000) FORMAT TabSeparated",
            transport_settings=lz4_body,
        )
        cmd_lines = cmd_body.splitlines()
        assert len(cmd_lines) == 10000
        assert cmd_lines[-1] == "9999"

    with pytest.raises(DatabaseError) as excinfo:
        call(
            client.query,
            "SELECT throwIf(1, concat('failure at row 13 ', repeat('padding_', 20)))",
        )

    assert excinfo.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
    assert "failure at row 13" in str(excinfo.value)
