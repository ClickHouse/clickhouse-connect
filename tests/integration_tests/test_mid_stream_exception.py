import pytest

from clickhouse_connect.driver import Client
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.exceptions import DatabaseError, StreamFailureError


def _assert_throw_if_metadata(exc: DatabaseError | StreamFailureError, tcp: bool = False) -> None:
    assert exc.code == 395
    assert exc.name == (None if tcp else "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO")


def test_mid_stream_exception(test_client: Client):
    """Test that mid-stream exceptions are properly detected and raised."""
    query = "SELECT sleepEachRow(0.01), throwIf(number=100) FROM numbers(200)"

    tcp = isinstance(test_client, TcpClient)
    with pytest.raises(DatabaseError if tcp else StreamFailureError) as exc_info:
        result = test_client.query(query, settings={"max_block_size": 1, "wait_end_of_query": 0})
        _ = result.result_set

    error_msg = str(exc_info.value)
    if tcp:
        assert type(exc_info.value) is DatabaseError
    assert "Value passed to 'throwIf' function is non-zero" in error_msg
    _assert_throw_if_metadata(exc_info.value, tcp)
    assert test_client.command("SELECT 1") == 1


def test_mid_stream_exception_streaming(test_client: Client):
    """Test that mid-stream exceptions are properly detected in streaming mode."""
    query = "SELECT sleepEachRow(0.01), throwIf(number=100) FROM numbers(200)"

    with pytest.raises(StreamFailureError) as exc_info:
        with test_client.query_rows_stream(query, settings={"max_block_size": 1, "wait_end_of_query": 0}) as stream:
            for _ in stream:
                pass

    error_msg = str(exc_info.value)
    assert "Value passed to 'throwIf' function is non-zero" in error_msg
    _assert_throw_if_metadata(exc_info.value, isinstance(test_client, TcpClient))
    assert test_client.command("SELECT 1") == 1


@pytest.mark.asyncio
async def test_mid_stream_exception_async(test_native_async_client):
    """Test that mid-stream exceptions are properly detected and raised (async)."""
    query = "SELECT sleepEachRow(0.01), throwIf(number=100) FROM numbers(200)"

    tcp = isinstance(test_native_async_client, TcpAsyncClient)
    with pytest.raises(DatabaseError if tcp else StreamFailureError) as exc_info:
        result = await test_native_async_client.query(query, settings={"max_block_size": 1, "wait_end_of_query": 0})
        _ = result.result_set

    error_msg = str(exc_info.value)
    assert "Value passed to 'throwIf' function is non-zero" in error_msg
    if tcp:
        assert type(exc_info.value) is DatabaseError
    _assert_throw_if_metadata(exc_info.value, tcp)
    assert await test_native_async_client.command("SELECT 1") == 1


@pytest.mark.asyncio
async def test_mid_stream_exception_streaming_async(test_native_async_client):
    """Test that mid-stream exceptions are properly detected in streaming mode (async)."""
    query = "SELECT sleepEachRow(0.01), throwIf(number=100) FROM numbers(200)"

    with pytest.raises(StreamFailureError) as exc_info:
        async with await test_native_async_client.query_rows_stream(
            query, settings={"max_block_size": 1, "wait_end_of_query": 0}
        ) as stream:
            async for _ in stream:
                pass

    error_msg = str(exc_info.value)
    assert "Value passed to 'throwIf' function is non-zero" in error_msg
    _assert_throw_if_metadata(exc_info.value, isinstance(test_native_async_client, TcpAsyncClient))
    assert await test_native_async_client.command("SELECT 1") == 1


# The server commits HTTP 200 after the first blocks, then writes the tagged exception block and closes.
RAW_FAILURE_QUERY = "SELECT number FROM numbers(20000) WHERE throwIf(number = 10000, 'failure at row 10000') = 0"
RAW_FAILURE_SETTINGS = {"max_block_size": 1000, "wait_end_of_query": 0}


def _assert_raw_failure(exc: StreamFailureError) -> None:
    assert type(exc) is StreamFailureError
    assert "failure at row 10000" in str(exc)
    _assert_throw_if_metadata(exc)


def test_mid_stream_exception_raw_stream_and_command(test_client: Client):
    if isinstance(test_client, TcpClient):
        pytest.skip("Checks the HTTP response body")
    received = b""
    with pytest.raises(StreamFailureError) as exc_info:
        with test_client.raw_stream(RAW_FAILURE_QUERY, settings=RAW_FAILURE_SETTINGS, fmt="TabSeparated") as stream:
            for chunk in stream:
                received += chunk
    assert received.startswith(b"0\n1\n")
    _assert_raw_failure(exc_info.value)

    with pytest.raises(StreamFailureError) as exc_info:
        test_client.command(RAW_FAILURE_QUERY, settings=RAW_FAILURE_SETTINGS)
    _assert_raw_failure(exc_info.value)
    assert test_client.command("SELECT 1") == 1


@pytest.mark.asyncio
async def test_mid_stream_exception_raw_stream_and_command_async(test_native_async_client):
    if isinstance(test_native_async_client, TcpAsyncClient):
        pytest.skip("Checks the HTTP response body")
    received = b""
    with pytest.raises(StreamFailureError) as exc_info:
        async with await test_native_async_client.raw_stream(
            RAW_FAILURE_QUERY, settings=RAW_FAILURE_SETTINGS, fmt="TabSeparated"
        ) as stream:
            async for chunk in stream:
                received += chunk
    assert received.startswith(b"0\n1\n")
    _assert_raw_failure(exc_info.value)

    with pytest.raises(StreamFailureError) as exc_info:
        await test_native_async_client.command(RAW_FAILURE_QUERY, settings=RAW_FAILURE_SETTINGS)
    _assert_raw_failure(exc_info.value)
    assert await test_native_async_client.command("SELECT 1") == 1
