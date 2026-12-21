import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

import aiohttp
import pytest

from clickhouse_connect import get_async_client
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError, ProgrammingError
from clickhouse_connect.driver.options import arrow, pd
from tests.integration_tests.conftest import make_client_config


@pytest.mark.asyncio
@pytest.mark.http_only("Parallel queries on one HTTP client")
async def test_concurrent_queries(test_config):
    """Verify ten queries can use the HTTP pool at once."""
    query_count = 10
    ready = 0
    all_ready = asyncio.Event()

    async def on_request_headers_sent(*_):
        nonlocal ready
        ready += 1
        if ready == query_count:
            all_ready.set()
        await all_ready.wait()

    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
        # Hold each request after it acquires a connection.
        trace = aiohttp.TraceConfig()
        trace.on_request_headers_sent.append(on_request_headers_sent)
        trace.freeze()
        client._session.trace_configs.append(trace)

        queries = [asyncio.create_task(client.query(f"SELECT {i}")) for i in range(query_count)]
        try:
            results = await asyncio.wait_for(asyncio.gather(*queries), timeout=30)
        except asyncio.TimeoutError:
            pytest.fail(f"Queries did not finish. {ready} of {query_count} requests reached the send barrier")
        finally:
            for query in queries:
                query.cancel()
            await asyncio.gather(*queries, return_exceptions=True)

        assert all_ready.is_set()
        assert [result.result_rows for result in results] == [[(i,)] for i in range(query_count)]


@pytest.mark.asyncio
async def test_stream_cancellation(test_config):
    """Test that early exit from async iteration doesn't leak resources."""
    async with await get_async_client(**make_client_config(test_config)) as client:
        stream = await client.query_rows_stream("SELECT number FROM numbers(100000)", settings={"max_block_size": 1000})

        count = 0
        async with stream:
            async for _ in stream:
                count += 1
                if count >= 10:
                    break

        assert count == 10

        result = await client.query("SELECT 1")
        assert result.result_rows[0][0] == 1


@pytest.mark.asyncio
@pytest.mark.http_only("Parallel streams on one HTTP client")
async def test_concurrent_streams(test_config):
    """Read multiple streams on one client."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:

        async def consume_stream(stream_id: int):
            stream = await client.query_rows_stream(
                f"SELECT number FROM numbers(1000) WHERE number % 3 = {stream_id}", settings={"max_block_size": 100}
            )
            total = 0
            async with stream:
                async for row in stream:
                    total += row[0]
            return total

        results = await asyncio.gather(consume_stream(0), consume_stream(1), consume_stream(2))

        assert results == [sum(range(stream_id, 1000, 3)) for stream_id in range(3)]


@pytest.mark.parametrize("input_kind", ["arrow", "pandas", "polars"])
@pytest.mark.http_only("Arrow streams and inserts")
def test_arrow_stream_to_insert_with_busy_executor(test_config, table_context, input_kind):
    if not arrow:
        pytest.skip("PyArrow package not available")
    if input_kind != "arrow":
        pytest.importorskip(input_kind)

    async def copy_stream(table):
        # Use a private event loop so its one-worker executor cannot affect other tests.
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
        async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
            query = "SELECT number FROM numbers(3000)"
            settings = {"max_block_size": 100, "max_threads": 1}
            if input_kind == "arrow":
                stream = await client.query_arrow_stream(query, settings=settings)
            else:
                stream = await client.query_df_arrow_stream(query, settings=settings, dataframe_library=input_kind)

            async def insert_batches():
                batches = 0
                async with stream:
                    async for batch in stream:
                        if input_kind == "arrow":
                            await client.insert_arrow(table, arrow.Table.from_batches([batch]))
                        else:
                            await client.insert_df_arrow(table, batch)
                        batches += 1
                return batches

            # The stream must exceed the reader's queue capacity to keep its worker occupied.
            assert await asyncio.wait_for(insert_batches(), timeout=15) > 10
            result = await client.query(f"SELECT number FROM {table} ORDER BY number")
            assert result.result_rows == [(number,) for number in range(3000)]

    with table_context(f"test_arrow_stream_to_insert_{input_kind}", ["number UInt64"]) as ctx:
        asyncio.run(copy_stream(ctx.table))


@pytest.mark.asyncio
@pytest.mark.http_only("aiohttp session lifecycle")
async def test_context_manager_cleanup(test_config):
    """Test proper resource cleanup on context manager exit."""
    client = await get_async_client(**make_client_config(test_config))

    assert client._initialized is True
    assert client._session is not None

    async with client:
        result = await client.query("SELECT 1")
        assert result.result_rows[0][0] == 1

    assert client._session is None

    with pytest.raises((ProgrammingError, RuntimeError, OperationalError)):
        await client.query("SELECT 1")


@pytest.mark.asyncio
@pytest.mark.http_only("HTTP sessions and session IDs")
async def test_session_concurrency_protection(test_config):
    """Test that concurrent queries in the same session are blocked."""
    async with await get_async_client(**make_client_config(test_config, session_id="test_concurrent_session")) as client:

        async def long_query():
            return await client.query("SELECT sleep(0.5), 1")

        async def quick_query():
            await asyncio.sleep(0.1)
            return await client.query("SELECT 1")

        # This can raise either:
        #  - ProgrammingError (client-side detection - best effort)
        #  - DatabaseError code 373 (server-side SESSION_IS_LOCKED - when client check is too slow)
        # Both are valid ways to detect the concurrent session violation.
        with pytest.raises((ProgrammingError, DatabaseError)) as exc_info:
            await asyncio.gather(long_query(), quick_query())

        # Verify it's the right kind of error (concurrent session access)
        error_msg = str(exc_info.value).lower()
        assert "concurrent" in error_msg or "session" in error_msg or "locked" in error_msg, (
            f"Expected session concurrency error, got: {exc_info.value}"
        )


@pytest.mark.asyncio
async def test_timeout_handling(test_config):
    """Test that async timeout exceptions propagate correctly."""
    async with await get_async_client(
        **make_client_config(test_config),
        send_receive_timeout=1,  # 1 second timeout
        autogenerate_session_id=False,  # No session to avoid session locking after timeout
    ) as client:
        # This query should timeout (sleep 2 seconds with 1 second timeout)
        with pytest.raises((asyncio.TimeoutError, OperationalError)):
            await client.query("SELECT sleep(2)", settings={"interactive_delay": 3_000_000})

        # Client should remain functional after timeout
        result = await client.query("SELECT 1")
        assert result.result_rows[0][0] == 1


@pytest.mark.asyncio
@pytest.mark.http_only("aiohttp connection pooling")
async def test_connection_pool_reuse(test_config):
    """Verify connection pooling works correctly under load."""
    async with await get_async_client(
        **make_client_config(test_config),
        connector_limit=10,  # Limit pool size
        connector_limit_per_host=5,
        autogenerate_session_id=False,
    ) as client:
        # Run more queries in parallel than pool size
        queries = [client.query(f"SELECT {i}") for i in range(50)]

        results = await asyncio.gather(*queries)

        assert len(results) == 50
        for i, result in enumerate(results):
            assert result.result_rows[0][0] == i


@pytest.mark.asyncio
@pytest.mark.parametrize("limits", [(1, 0), (2, 1)], ids=["global", "per_host"])
@pytest.mark.http_only("aiohttp connection pooling")
async def test_pool_wait_does_not_use_connect_timeout(test_config, mocker, limits):
    async with await get_async_client(
        **make_client_config(
            test_config,
            connect_timeout=1,
            connector_limit=limits[0],
            connector_limit_per_host=limits[1],
            autogenerate_session_id=False,
        )
    ) as client:
        session = client._session
        connector = session.connector
        queued = asyncio.Event()
        queue_entries = 0

        async def on_queued(*_):
            nonlocal queue_entries
            queue_entries += 1
            if queue_entries == 2:
                queued.set()

        trace = aiohttp.TraceConfig()
        trace.on_connection_queued_start.append(on_queued)
        trace.freeze()
        session.trace_configs.append(trace)
        connect = mocker.spy(connector, "connect")
        await client.query("SELECT 13")
        request = connect.call_args.args[0]
        mocker.stop(connect)
        # Hold the real pool slot until both requests have queued.
        held = await connector.connect(request, traces=[], timeout=session.timeout)
        query = asyncio.create_task(client.query("SELECT 13"))
        cancelled = asyncio.create_task(client.query("SELECT 79"))
        try:
            try:
                await asyncio.wait_for(queued.wait(), 5)
                cancelled.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await cancelled

                # Exceed both connect deadlines and the driver's retry delay.
                await asyncio.sleep(2.5)
                assert not query.done()
                assert queue_entries == 2
            finally:
                held.release()
            result = await asyncio.wait_for(query, 10)
            assert result.result_rows == [(13,)]
            assert client._backend.session_lease._inflight == 0
            assert (await client.query("SELECT 79")).result_rows == [(79,)]
        finally:
            query.cancel()
            cancelled.cancel()
            await asyncio.gather(query, cancelled, return_exceptions=True)


@pytest.mark.asyncio
async def test_concurrent_inserts(test_config, table_context: Callable):
    """Test multiple inserts submitted concurrently."""
    with table_context("test_concurrent_inserts", ["id UInt32", "value String"]) as ctx:
        async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:

            async def insert_batch(start_id: int, count: int):
                data = [[start_id + i, f"value_{start_id + i}"] for i in range(count)]
                await client.insert(ctx.table, data, settings={"wait_for_async_insert": 1})

            await asyncio.gather(
                insert_batch(0, 10),
                insert_batch(100, 10),
                insert_batch(200, 10),
                insert_batch(300, 10),
                insert_batch(400, 10),
            )

            result = await client.query(f"SELECT count() FROM {ctx.table}")
            assert result.result_rows[0][0] == 50


@pytest.mark.asyncio
async def test_error_isolation(test_config):
    """Test that one failing query doesn't break other concurrent queries."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:

        async def good_query(n: int):
            return await client.query(f"SELECT {n}")

        async def bad_query():
            return await client.query("SELECT invalid_syntax_here!!!")

        results = await asyncio.gather(good_query(1), bad_query(), good_query(2), bad_query(), good_query(3), return_exceptions=True)

        assert results[0].result_rows[0][0] == 1
        assert results[2].result_rows[0][0] == 2
        assert results[4].result_rows[0][0] == 3

        assert isinstance(results[1], Exception)
        assert isinstance(results[3], Exception)


@pytest.mark.asyncio
async def test_streaming_early_termination(test_config):
    """Verify streaming can be terminated early without issues."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
        stream = await client.query_rows_stream("SELECT number, repeat('x', 10000) FROM numbers(100000)", settings={"max_block_size": 1000})

        count = 0
        async with stream:
            async for _ in stream:
                count += 1
                if count >= 1000:
                    break  # Early termination

        assert count == 1000

        # Client should still be functional after early termination
        result = await client.query("SELECT 1")
        assert result.result_rows[0][0] == 1

        stream2 = await client.query_rows_stream("SELECT number FROM numbers(100)", settings={"max_block_size": 10})

        count2 = 0
        async with stream2:
            async for _ in stream2:
                count2 += 1

        assert count2 == 100


@pytest.mark.asyncio
async def test_regular_query_streams_then_materializes(test_config):
    """Verify regular query() uses streaming internally but materializes result."""
    async with await get_async_client(**make_client_config(test_config)) as client:
        result = await client.query("SELECT number FROM numbers(10000)")

        assert len(result.result_rows) == 10000
        assert result.result_rows[0][0] == 0
        assert result.result_rows[-1][0] == 9999

        expected_numbers = list(range(10000))
        actual_numbers = [row[0] for row in result.result_rows]
        assert actual_numbers == expected_numbers


@pytest.mark.asyncio
@pytest.mark.skipif(pd is None or arrow is None, reason="Pandas and PyArrow required")
@pytest.mark.http_only("Arrow queries")
async def test_async_query_df_arrow(test_config, table_context: Callable):
    """Test Arrow dtype backend for async query results."""
    with table_context("test_async_df_arrow_q", ["ui8 UInt8", "f32 Float32", "s String"]):
        async with await get_async_client(**make_client_config(test_config)) as client:
            await client.insert("test_async_df_arrow_q", [[1, 3.14, "val_1"], [2, 2.71, "val_2"]])
            result_df = await client.query_df_arrow("SELECT * FROM test_async_df_arrow_q")
            for dt in list(result_df.dtypes):
                assert isinstance(dt, pd.ArrowDtype)


@pytest.mark.asyncio
@pytest.mark.skipif(pd is None or arrow is None, reason="Pandas and PyArrow required")
@pytest.mark.http_only("Arrow streams")
async def test_async_query_df_arrow_stream(test_config, table_context: Callable):
    """Test streaming Arrow DataFrames via async client."""
    with table_context("test_async_df_arrow_s", ["id UInt32", "val String"]):
        async with await get_async_client(**make_client_config(test_config)) as client:
            await client.insert("test_async_df_arrow_s", [[i, f"v_{i}"] for i in range(100)])
            stream = await client.query_df_arrow_stream(
                "SELECT * FROM test_async_df_arrow_s",
                settings={"max_block_size": 25},
            )
            total_rows = 0
            async with stream:
                async for df_block in stream:
                    total_rows += len(df_block)
                    for dt in list(df_block.dtypes):
                        assert isinstance(dt, pd.ArrowDtype)
            assert total_rows == 100


@pytest.mark.asyncio
@pytest.mark.skipif(pd is None or arrow is None, reason="Pandas and PyArrow required")
@pytest.mark.http_only("Arrow inserts")
async def test_async_insert_df_arrow(test_config, table_context: Callable):
    """Test inserting a PyArrow-backed DataFrame via async client."""
    with table_context("test_async_df_arrow_i", ["i64 Int64", "ni64 Nullable(Int64)", "str String"]):
        async with await get_async_client(**make_client_config(test_config)) as client:
            data = [[78, pd.NA, "a"], [51, 421, "b"]]
            df = pd.DataFrame(data, columns=["i64", "ni64", "str"])
            df = df.convert_dtypes(dtype_backend="pyarrow")
            await client.insert_df_arrow("test_async_df_arrow_i", df)
            res = await client.query("SELECT * FROM test_async_df_arrow_i ORDER BY i64")
            assert res.result_rows == [(51, 421, "b"), (78, None, "a")]


@pytest.mark.asyncio
@pytest.mark.http_only("aiohttp session lifecycle")
async def test_close_connections_replaces_session_atomically(test_config):
    """Test close_connections() installs the new session before closing the old."""
    async with await get_async_client(**make_client_config(test_config)) as client:
        old_session = client._session
        await client.close_connections()
        assert client._session is not None
        assert not client._session.closed
        assert client._session is not old_session
        assert old_session.closed


@pytest.mark.asyncio
@pytest.mark.http_only("aiohttp session lifecycle")
async def test_close_clears_session_reference(test_config):
    """Test close() must clear self._session so post-close calls fail cleanly."""
    client = await get_async_client(**make_client_config(test_config))
    await client.query("SELECT 1")
    await client.close()
    assert client._session is None
    with pytest.raises(ProgrammingError):
        await client.query("SELECT 1")


@pytest.mark.asyncio
async def test_concurrent_queries_survive_pool_reset(test_config):
    """Test concurrent queries complete without errors across direct close_connections() calls."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
        stop = asyncio.Event()

        async def worker(idx: int) -> int:
            count = 0
            while not stop.is_set():
                result = await client.query(f"SELECT {idx}, {count}")
                assert result.result_rows[0] == (idx, count)
                count += 1
                await asyncio.sleep(0.01)
            return count

        async def pool_resetter() -> None:
            while not stop.is_set():
                await asyncio.sleep(0.3)
                await client.close_connections()

        workers = [asyncio.create_task(worker(i)) for i in range(6)]
        resetter = asyncio.create_task(pool_resetter())

        await asyncio.sleep(2.0)
        stop.set()

        worker_counts = await asyncio.gather(*workers)
        await resetter
        assert all(c > 0 for c in worker_counts)


@pytest.mark.asyncio
async def test_long_query_survives_pool_reset(test_config):
    """Test a SELECT sleep(1) on the old session completes even when close_connections() rotates the pool mid-flight."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:

        async def reset_after_delay():
            await asyncio.sleep(0.2)
            await client.close_connections()

        long_task = asyncio.create_task(client.query("SELECT sleep(1), 79"))
        reset_task = asyncio.create_task(reset_after_delay())

        result = await long_task
        await reset_task
        assert result.result_rows[0][1] == 79


@pytest.mark.asyncio
async def test_ping_survives_pool_reset(test_config):
    """Test ping() takes the lease and doesn't fail when close_connections() rotates the pool."""
    async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
        stop = asyncio.Event()

        async def pinger() -> int:
            count = 0
            while not stop.is_set():
                assert await client.ping() is True
                count += 1
                await asyncio.sleep(0.01)
            return count

        async def pool_resetter() -> None:
            while not stop.is_set():
                await asyncio.sleep(0.05)
                await client.close_connections()

        pingers = [asyncio.create_task(pinger()) for _ in range(4)]
        resetter = asyncio.create_task(pool_resetter())

        await asyncio.sleep(1.5)
        stop.set()

        counts = await asyncio.gather(*pingers)
        await resetter
        assert all(c > 0 for c in counts)


@pytest.mark.asyncio
@pytest.mark.http_only("aiohttp session rotation")
async def test_max_connection_age_trigger_path(test_config):
    """Test the max_connection_age auto-reset path."""
    from clickhouse_connect import common as cc_common

    original = cc_common.get_setting("max_connection_age")
    cc_common.set_setting("max_connection_age", 1)
    try:
        async with await get_async_client(**make_client_config(test_config, autogenerate_session_id=False)) as client:
            initial_session = client._session
            await client.query("SELECT 1")
            await asyncio.sleep(1.2)

            stop = asyncio.Event()

            async def worker(idx: int) -> int:
                count = 0
                while not stop.is_set():
                    result = await client.query(f"SELECT {idx}, {count}, sleep(0.1)")
                    assert result.result_rows[0][:2] == (idx, count)
                    count += 1
                return count

            workers = [asyncio.create_task(worker(i)) for i in range(4)]
            await asyncio.sleep(1.5)
            stop.set()
            counts = await asyncio.gather(*workers)
            assert all(c > 0 for c in counts)
            assert client._session is not initial_session
    finally:
        cc_common.set_setting("max_connection_age", original)
