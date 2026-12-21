import asyncio
import gc
import gzip
import logging
import queue
import subprocess
import sys
import threading
import time
import weakref
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from textwrap import dedent
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest
from aiohttp.base_protocol import BaseProtocol
from clickhouse_connect.driverc.buffer import ResponseBuffer as CResponseBuffer

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver._backend.http_async import SessionLease, _one_shot
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.asyncqueue import EOF_SENTINEL
from clickhouse_connect.driver.buffer import ResponseBuffer as PyResponseBuffer
from clickhouse_connect.driver.common import StreamContext
from clickhouse_connect.driver.compression import _lz4_frame, _zstd_compress
from clickhouse_connect.driver.exceptions import NotSupportedError, OperationalError, StreamClosedError, StreamFailureError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.streaming import (
    QueuedStreamSource,
    ReadAheadSource,
    StreamingInsertSource,
    StreamingResponseSource,
    _finalize_read_ahead_off_loop,
    _SyncStreamingInsertSource,
    _watch_stream,
)
from clickhouse_connect.driver.transform import NativeTransform
from tests.helpers import PROJECT_ROOT_DIR, TAGGED_EXCEPTION_BODY, TAGGED_EXCEPTION_TAG, run_in_new_loop


class MockAsyncIterator:
    """Mock async iterator for simulating aiohttp response content."""

    def __init__(self, chunks):
        self.chunks = chunks
        self.index = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.index >= len(self.chunks):
            raise StopAsyncIteration
        chunk = self.chunks[self.index]
        self.index += 1
        return chunk


class MockContent:
    """Mock aiohttp StreamReader content."""

    def __init__(self, chunks):
        self.chunks = chunks
        self.index = 0

    async def read(self, n=-1):
        """Mock read method that returns chunks sequentially."""
        if self.index >= len(self.chunks):
            return b""
        chunk = self.chunks[self.index]
        self.index += 1
        return chunk


class MockResponse:
    """Mock aiohttp ClientResponse."""

    def __init__(self, chunks, encoding=None):
        self.content = MockContent(chunks)
        self.headers = {"Content-Encoding": encoding} if encoding else {}
        self.status = 200
        self.closed = False

    def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_basic_streaming_no_compression():
    """Test basic streaming without compression."""
    chunks = [b"hello ", b"world", b"!"]
    response = MockResponse(chunks)

    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return result

    result = await loop.run_in_executor(None, consume)

    assert result == chunks
    assert b"".join(result) == b"hello world!"


@pytest.mark.asyncio
async def test_streaming_with_gzip_compression():
    """Test streaming with gzip decompression."""
    original_data = b"hello world! " * 1000
    compressed = gzip.compress(original_data)
    chunk_size = 100
    chunks = [compressed[i : i + chunk_size] for i in range(0, len(compressed), chunk_size)]

    response = MockResponse(chunks, encoding="gzip")
    source = StreamingResponseSource(response, encoding="gzip")
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return b"".join(result)

    decompressed = await loop.run_in_executor(None, consume)

    assert decompressed == original_data


@pytest.mark.asyncio
async def test_streaming_with_deflate_compression():
    """Test streaming with deflate decompression."""
    original_data = b"test data " * 500
    compressed = zlib.compress(original_data)

    chunks = [compressed[i : i + 50] for i in range(0, len(compressed), 50)]

    response = MockResponse(chunks, encoding="deflate")
    source = StreamingResponseSource(response, encoding="deflate")
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return b"".join(result)

    decompressed = await loop.run_in_executor(None, consume)

    assert decompressed == original_data


@pytest.mark.asyncio
async def test_streaming_with_zstd_compression():
    """Test streaming with zstd decompression."""
    original_data = b"zstd test data " * 500
    compressed = _zstd_compress(original_data)

    chunks = [compressed[i : i + 50] for i in range(0, len(compressed), 50)]

    response = MockResponse(chunks, encoding="zstd")
    source = StreamingResponseSource(response, encoding="zstd")
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return b"".join(result)

    decompressed = await loop.run_in_executor(None, consume)

    assert decompressed == original_data


@pytest.mark.skipif(_lz4_frame is None, reason="lz4 is not installed")
@pytest.mark.asyncio
async def test_streaming_with_lz4_compression():
    """Test streaming with lz4 decompression."""
    original_data = b"lz4 test data " * 500
    compressed = _lz4_frame.compress(original_data)

    chunks = [compressed[i : i + 50] for i in range(0, len(compressed), 50)]

    response = MockResponse(chunks, encoding="lz4")
    source = StreamingResponseSource(response, encoding="lz4")
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return b"".join(result)

    decompressed = await loop.run_in_executor(None, consume)

    assert decompressed == original_data


@pytest.mark.asyncio
async def test_empty_stream():
    """Test streaming with empty response."""
    response = MockResponse([])
    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return result

    result = await loop.run_in_executor(None, consume)

    assert result == []


@pytest.mark.asyncio
async def test_single_large_chunk():
    """Test streaming with single large chunk."""
    large_chunk = b"x" * 1000000
    response = MockResponse([large_chunk])
    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return result

    result = await loop.run_in_executor(None, consume)

    assert len(result) == 1
    assert result[0] == large_chunk


@pytest.mark.asyncio
async def test_many_small_chunks():
    """Test streaming with many small chunks."""
    chunks = [f"chunk{i}".encode() for i in range(1000)]
    response = MockResponse(chunks)
    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        result = []
        for chunk in source.gen:
            result.append(chunk)
        return result

    result = await loop.run_in_executor(None, consume)

    assert len(result) == 1000
    assert result == chunks


@pytest.mark.asyncio
async def test_generator_caching():
    """Test that .gen property returns cached generator."""
    response = MockResponse([b"test"])
    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    # Access .gen multiple times - should return same generator
    gen1 = source.gen
    gen2 = source.gen

    assert gen1 is gen2, "Generator should be cached"


@pytest.mark.asyncio
async def test_producer_error_propagation():
    """Test that producer errors are propagated to consumer."""

    class FailingContent:
        @staticmethod
        async def read(n=-1):
            raise ValueError("Producer error!")

    response = Mock()
    response.content = FailingContent()
    response.headers = {}
    response.closed = False

    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        try:
            for _ in source.gen:
                pass
        except OperationalError as e:
            return str(e)
        return "No error raised!"

    error_msg = await loop.run_in_executor(None, consume)

    assert error_msg == "Failed to read response data from server"


@pytest.mark.asyncio
async def test_gzip_with_incremental_decompression():
    """Test that gzip decompression works incrementally with streaming."""
    original_data = b"The quick brown fox jumps over the lazy dog. " * 100
    compressed = gzip.compress(original_data)

    # Split compressed data into very small chunks to force incremental decompression
    chunks = [compressed[i : i + 10] for i in range(0, len(compressed), 10)]

    response = MockResponse(chunks, encoding="gzip")
    source = StreamingResponseSource(response, encoding="gzip")
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    def consume():
        """Consume and verify we get multiple decompressed chunks."""
        chunks_received = []
        for chunk in source.gen:
            chunks_received.append(chunk)
        return chunks_received, b"".join(chunks_received)

    chunks_received, decompressed = await loop.run_in_executor(None, consume)

    assert decompressed == original_data
    assert len([c for c in chunks_received if c]) > 0


@pytest.mark.asyncio
async def test_backpressure_with_bounded_queue():
    """Test that bounded queue provides backpressure."""
    # Create many chunks to test backpressure
    chunks = [f"chunk{i}".encode() for i in range(100)]
    response = MockResponse(chunks)

    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()

    await source.start_producer(loop)

    # Slow consumer
    def slow_consume():
        result = []
        for chunk in source.gen:
            time.sleep(0.001)
            result.append(chunk)
        return result

    result = await loop.run_in_executor(None, slow_consume)

    # All chunks should still be received despite slow consumer
    assert len(result) == 100
    assert result == chunks


@pytest.mark.asyncio
async def test_sync_close_runs_on_event_loop_thread():
    """close() from an executor thread runs response teardown on the loop thread."""
    loop_thread = threading.current_thread()
    close_thread = None

    class StalledContent:
        @staticmethod
        async def read(n=-1):
            await asyncio.sleep(3600)

    class StalledResponse:
        def __init__(self):
            self.content = StalledContent()
            self.headers = {}
            self.closed = False

        def close(self):
            nonlocal close_thread
            close_thread = threading.current_thread()
            self.closed = True

    response = StalledResponse()

    source = StreamingResponseSource(response, encoding=None)
    loop = asyncio.get_running_loop()
    await source.start_producer(loop)

    await loop.run_in_executor(None, source.close)

    for _ in range(100):
        if response.closed:
            break
        await asyncio.sleep(0.01)

    assert response.closed
    assert close_thread is loop_thread

    if source._producer_task is not None:
        try:
            await source._producer_task
        except asyncio.CancelledError:
            pass


@pytest.mark.parametrize("discard_callback", [False, True])
def test_abandoned_queued_source_when_loop_closes(discard_callback):
    closed = threading.Event()
    released = threading.Event()
    response = Mock(closed=False, close=closed.set, _lease_release=Mock(side_effect=released.set))
    source = StreamingResponseSource(response)
    producer = Mock(done=Mock(return_value=False), cancel=Mock(side_effect=RuntimeError("Event loop is closed")))
    source._producer_task = producer
    queued = QueuedStreamSource(source)

    async def watch():
        source._loop = asyncio.get_running_loop()
        owner = StreamContext(queued, queued.items())
        owner._abandon = _watch_stream(owner, queued)
        return [owner]

    dropped = threading.Event()

    def run_and_close():
        loop = asyncio.new_event_loop()
        owners = loop.run_until_complete(watch())

        def drop():
            with queued.queue._lock:
                owners.clear()
            dropped.set()

        if discard_callback:
            loop.call_soon(drop)
            loop.call_soon(loop.stop)
            loop.run_forever()
            loop.close()
        else:
            loop.close()
            drop()

    threading.Thread(target=run_and_close, daemon=True).start()

    assert dropped.wait(3)
    assert closed.wait(3)
    assert released.wait(3)
    assert queued.queue.sync_q.get(timeout=3) is EOF_SENTINEL
    assert source.queue.sync_q.get(timeout=3) is EOF_SENTINEL
    producer.cancel.assert_not_called()
    response._lease_release.assert_called_once_with()


def test_abandoned_queued_source_on_stopped_loop_stops_producers():
    source = StreamingResponseSource(Mock(closed=True))
    queued = QueuedStreamSource(source)

    async def watch():
        source._loop = asyncio.get_running_loop()
        owner = StreamContext(queued, queued.items())
        owner._abandon = _watch_stream(owner, queued)
        return [owner]

    loop = asyncio.new_event_loop()
    try:
        owners = loop.run_until_complete(watch())
        owners.clear()
        # The loop does not run again.
        assert queued.queue.sync_q.get(timeout=3) is EOF_SENTINEL
        assert source.queue.sync_q.get(timeout=3) is EOF_SENTINEL
    finally:
        loop.close()


def test_abandoned_raw_stream_allows_interpreter_exit():
    code = dedent("""
        import asyncio
        from unittest.mock import Mock

        from clickhouse_connect.driver.asyncclient import AsyncClient

        async def abandon():
            stream = AsyncClient._raw_stream_context(Mock(), Mock())
            # Drop the stream in the loop's final iteration.
            asyncio.get_running_loop().call_soon([stream].clear)

        loop = asyncio.new_event_loop()
        loop.run_until_complete(abandon())
    """)
    result = subprocess.run([sys.executable, "-c", code], cwd=PROJECT_ROOT_DIR, capture_output=True, text=True, timeout=10, check=False)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.asyncio
@pytest.mark.parametrize("queued", [False, True])
async def test_stream_close_detaches_finalizer_after_read_error(queued):
    def retain_via_traceback(source, owner):
        try:
            raise ValueError("read failed")
        except ValueError as ex:
            source._producer_error = ex

    async def close_owner():
        source = StreamingResponseSource(Mock(closed=True))
        if queued:
            output = QueuedStreamSource(source)
            stream = StreamContext(output, output.items())
            stream._abandon = _watch_stream(stream, output)
            retain_via_traceback(source, stream)
            await stream.__aexit__(None, None, None)
            return weakref.ref(stream)

        result = QueryResult(source=source)
        source._watch_owner(result)
        retain_via_traceback(source, result)
        await result.aclose()
        return weakref.ref(result)

    owner = await asyncio.wait_for(close_owner(), 3)
    gc.collect()
    assert owner() is None


@pytest.mark.asyncio
async def test_sync_close_releases_session_lease_on_event_loop_thread():
    class FakeSession:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    class StalledContent:
        @staticmethod
        async def read(n=-1):
            await asyncio.Event().wait()

    class StalledResponse:
        def __init__(self, release):
            self.content = StalledContent()
            self.headers = {}
            self.closed = False
            self._lease_release = _one_shot(release)

        def close(self):
            self.closed = True

    loop = asyncio.get_running_loop()
    previous_debug = loop.get_debug()
    loop.set_debug(True)
    session = FakeSession()
    lease = SessionLease(session)
    lease.acquire()
    response = StalledResponse(lease.release)
    source = StreamingResponseSource(response)
    await source.start_producer(loop)
    close_started = asyncio.Event()

    async def close_session():
        close_started.set()
        await lease.wait_drained()
        await session.close()

    close_task = asyncio.create_task(close_session())
    await asyncio.wait_for(close_started.wait(), timeout=1)
    assert not close_task.done()
    try:
        await loop.run_in_executor(None, source.close)
        await asyncio.wait_for(close_task, timeout=1)
    finally:
        loop.set_debug(previous_debug)
        await source.aclose()
        if not close_task.done():
            close_task.cancel()
            with suppress(asyncio.CancelledError):
                await close_task

    assert lease._inflight == 0
    assert session.closed
    assert response.closed


def test_release_lease_queues_on_stopped_open_event_loop():
    release_threads = []
    worker_threads = []
    response = MockResponse([])
    response._lease_release = lambda: release_threads.append(threading.get_ident())
    source = StreamingResponseSource(response)
    loop = asyncio.new_event_loop()
    source._loop = loop

    def release_from_worker():
        worker_threads.append(threading.get_ident())
        source._release_lease()

    worker = threading.Thread(target=release_from_worker)
    try:
        worker.start()
        worker.join(timeout=1)
        assert not worker.is_alive()
        assert release_threads == []

        loop.run_until_complete(asyncio.sleep(0))

        assert release_threads == [threading.get_ident()]
        assert release_threads != worker_threads
    finally:
        loop.close()


@pytest.mark.parametrize("failure", ["queue", "response"])
def test_sync_close_releases_lease_when_cleanup_fails(failure):
    cleanup_error = RuntimeError(f"{failure} cleanup failed")
    release_lease = Mock()
    response = MockResponse([])
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)
    if failure == "queue":
        source.queue.shutdown = Mock(side_effect=cleanup_error)
    else:
        response.close = Mock(side_effect=cleanup_error)

    with pytest.raises(RuntimeError) as caught:
        source.close()

    assert caught.value is cleanup_error
    if failure == "queue":
        assert response.closed
    release_lease.assert_called_once_with()


@pytest.mark.asyncio
async def test_async_close_releases_lease_when_response_close_fails():
    close_error = RuntimeError("response close failed")
    release_lease = Mock()

    class FailingCloseResponse:
        content = MockContent([])
        headers = {}
        closed = False

        @staticmethod
        def close():
            raise close_error

    source = StreamingResponseSource(FailingCloseResponse())
    source.response._lease_release = _one_shot(release_lease)

    with pytest.raises(RuntimeError) as caught:
        await source.aclose()

    assert caught.value is close_error
    release_lease.assert_called_once_with()


@pytest.mark.asyncio
async def test_producer_releases_lease_when_queue_shutdown_fails():
    shutdown_error = RuntimeError("queue shutdown failed")
    release_lease = Mock()
    response = MockResponse([])
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)
    source.queue.shutdown = Mock(side_effect=shutdown_error)

    await source.start_producer(asyncio.get_running_loop())
    with pytest.raises(RuntimeError) as caught:
        await source._producer_task

    assert caught.value is shutdown_error
    release_lease.assert_called_once_with()


@pytest.mark.asyncio
async def test_cancelled_producer_closes_response_before_releasing_lease():
    read_started = asyncio.Event()
    cleanup_events = []
    release_lease = Mock(side_effect=lambda: cleanup_events.append("release"))

    class BlockingContent:
        async def read(self, _size):
            read_started.set()
            await asyncio.Event().wait()

    response = MockResponse([])

    def close_response():
        cleanup_events.append("close")
        response.closed = True

    response.content = BlockingContent()
    response.close = Mock(side_effect=close_response)
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)

    await source.start_producer(asyncio.get_running_loop())
    await asyncio.wait_for(read_started.wait(), timeout=1)
    source._producer_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await source._producer_task

    assert response.closed is True
    release_lease.assert_called_once_with()
    assert cleanup_events == ["close", "release"]


@pytest.mark.asyncio
async def test_async_close_releases_lease_when_queue_shutdown_fails():
    shutdown_error = RuntimeError("queue shutdown failed")
    release_lease = Mock()
    response = MockResponse([])
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)
    source.queue.shutdown = Mock(side_effect=shutdown_error)

    with pytest.raises(RuntimeError) as caught:
        await source.aclose()

    assert caught.value is shutdown_error
    assert response.closed
    release_lease.assert_called_once_with()


@pytest.mark.asyncio
async def test_async_close_releases_lease_when_cleanup_is_cancelled():
    close_started = asyncio.Event()
    release_lease = Mock()

    class SlowCloseResponse:
        content = MockContent([])
        headers = {}
        closed = False

        def close(self):
            self.closed = True
            close_started.set()

    response = SlowCloseResponse()
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)
    close_task = asyncio.create_task(source.aclose())
    await asyncio.wait_for(close_started.wait(), timeout=1)

    close_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close_task
    release_lease.assert_called_once_with()
    await source.aclose()

    release_lease.assert_called_once_with()


@pytest.mark.asyncio
async def test_async_close_tears_down_response_when_producer_wait_is_cancelled():
    release_lease = Mock()
    response = MockResponse([])
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)
    producer_cancelled = asyncio.Event()
    producer_release = asyncio.Event()

    async def slow_cancel_producer():
        try:
            await asyncio.Event().wait()
        finally:
            producer_cancelled.set()
            await producer_release.wait()

    producer_task = asyncio.create_task(slow_cancel_producer())
    source._producer_task = producer_task
    close_task = asyncio.create_task(source.aclose())
    await asyncio.wait_for(producer_cancelled.wait(), timeout=1)

    close_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert response.closed
    release_lease.assert_called_once_with()
    producer_release.set()
    with pytest.raises(asyncio.CancelledError):
        await producer_task


@pytest.mark.asyncio
async def test_async_close_suppresses_ordinary_producer_task_error(caplog):
    producer_started = asyncio.Event()
    producer_error = RuntimeError("producer cleanup failed")
    release_lease = Mock()
    response = MockResponse([])
    response._lease_release = _one_shot(release_lease)
    source = StreamingResponseSource(response)

    async def fail_on_cancel():
        producer_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise producer_error from None

    source._loop = asyncio.get_running_loop()
    source._producer_task = asyncio.create_task(fail_on_cancel())
    await asyncio.wait_for(producer_started.wait(), timeout=1)

    with caplog.at_level("DEBUG", logger="clickhouse_connect.driver.streaming"):
        await source.aclose()

    assert response.closed
    release_lease.assert_called_once_with()
    assert "Discarded producer error during streaming response cleanup" in caplog.messages


@pytest.mark.asyncio
async def test_async_close_retrieves_late_producer_error_when_wait_is_cancelled(caplog):
    producer_cancelled = asyncio.Event()
    producer_release = asyncio.Event()
    producer_error = RuntimeError("late producer cleanup failed")
    response = MockResponse([])
    source = StreamingResponseSource(response)

    async def fail_after_cancel():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            producer_cancelled.set()
            await producer_release.wait()
            raise producer_error from None

    producer_task = asyncio.create_task(fail_after_cancel())
    source._producer_task = producer_task
    with caplog.at_level("DEBUG", logger="clickhouse_connect.driver.streaming"):
        close_task = asyncio.create_task(source.aclose())
        await asyncio.wait_for(producer_cancelled.wait(), timeout=1)
        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_task

        producer_release.set()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 1
        while "Discarded producer error during streaming response cleanup" not in caplog.messages:
            if loop.time() >= deadline:
                raise TimeoutError("producer task result was not retrieved")
            await asyncio.sleep(0.001)

    assert producer_task.done()
    assert producer_task.exception() is producer_error
    assert response.closed


class MockTransform:
    """Mock NativeTransform."""

    def __init__(self, chunks=None):
        self.chunks = chunks or [b"chunk1", b"chunk2"]

    def build_insert(self, context, error_handler=None):
        yield from self.chunks


class FailingTransform:
    """Mock NativeTransform that raises error."""

    def __init__(self, error=None):
        self.error = error if error is not None else ValueError("Serialization error")

    def build_insert(self, context, error_handler=None):
        yield b"chunk1"
        raise self.error


class MockContext:
    """Mock InsertContext."""

    insert_exception = None


class ProducerAbort(BaseException):
    pass


class BackpressuredTransform:
    def __init__(self):
        self.blocked_put_started = threading.Event()
        self.finished = threading.Event()

    def build_insert(self, context, error_handler=None):
        try:
            yield b"chunk1"
            yield b"chunk2"
            self.blocked_put_started.set()
            yield b"chunk3"
        finally:
            self.finished.set()


@pytest.mark.asyncio
async def test_streaming_insert_basic():
    """Test basic streaming insert (reverse bridge)."""
    transform = MockTransform()
    context = MockContext()
    loop = asyncio.get_running_loop()

    source = StreamingInsertSource(transform, context, loop)
    source.start_producer()

    chunks = []
    async for chunk in source.async_generator():
        chunks.append(chunk)

    await source.close()

    assert chunks == [b"chunk1", b"chunk2"]


@pytest.mark.asyncio
async def test_streaming_insert_error_propagation():
    """Test that insert producer errors are propagated to async consumer."""
    transform = FailingTransform()
    context = MockContext()
    loop = asyncio.get_running_loop()

    source = StreamingInsertSource(transform, context, loop)
    source.start_producer()

    chunks = []
    with pytest.raises(ValueError, match="Serialization error"):
        async for chunk in source.async_generator():
            chunks.append(chunk)

    await source.close()

    # Should have received first chunk before error
    assert chunks == [b"chunk1"]
    assert isinstance(source.insert_exception, ValueError)
    assert str(source.insert_exception) == "Serialization error"
    assert getattr(context, "insert_exception", None) is None


@pytest.mark.asyncio
async def test_streaming_insert_wraps_producer_base_exception(caplog):
    error = ProducerAbort()
    context = MockContext()
    source = StreamingInsertSource(FailingTransform(error), context, asyncio.get_running_loop())
    caplog.set_level(logging.DEBUG, logger="clickhouse_connect.driver.streaming")
    source.start_producer()
    blocks = []

    async def consume():
        with pytest.raises(RuntimeError, match="Insert data raised BaseException") as caught:
            async for block in source.async_generator():
                blocks.append(block)
        assert caught.value.__cause__ is error

    future = source._producer_future
    await asyncio.wait_for(asyncio.wait([future]), timeout=5)
    try:
        await asyncio.wait_for(consume(), timeout=5)
        assert future.result() is None
    finally:
        future.exception()
        await source.close()

    assert blocks == [b"chunk1"]
    assert source.insert_exception is error
    assert context.insert_exception is None
    assert not any("Insert producer error" in message or "Insert consumer error" in message for message in caplog.messages)


def test_sync_streaming_insert_error_propagation():
    """Test that insert producer errors are propagated to sync consumer."""
    transform = FailingTransform()
    context = MockContext()

    source = _SyncStreamingInsertSource(transform, context)
    source.start_producer()

    chunks = []
    with pytest.raises(ValueError, match="Serialization error"):
        for chunk in source.gen:
            chunks.append(chunk)

    assert isinstance(context.insert_exception, ValueError)

    assert chunks == [b"chunk1"]


@pytest.mark.parametrize("error_type", [KeyboardInterrupt, ProducerAbort])
def test_sync_streaming_insert_producer_propagates_base_exception(error_type, caplog):
    error = error_type()
    context = MockContext()
    source = _SyncStreamingInsertSource(FailingTransform(error), context)
    caplog.set_level(logging.DEBUG, logger="clickhouse_connect.driver.streaming")
    blocks = []
    errors = []

    def consume():
        try:
            blocks.extend(source.gen)
        except BaseException as ex:
            errors.append(ex)

    consumer = threading.Thread(target=consume, daemon=True)
    source.start_producer()
    consumer.start()
    try:
        consumer.join(timeout=5)
        assert not consumer.is_alive(), "Insert consumer did not receive the producer error"
        assert blocks == [b"chunk1"]
        assert errors == [error]
        assert context.insert_exception is None
        producer = source._thread
        assert producer is not None
        producer.join(timeout=5)
        assert not producer.is_alive()
        assert not any("Insert producer error" in message for message in caplog.messages)
    finally:
        if consumer.is_alive():
            source.queue.put_nowait(EOF_SENTINEL)
            consumer.join(timeout=5)


class RefusingTransform:
    """Mock transform whose build_insert raises a deterministic driver refusal at call time."""

    @staticmethod
    def build_insert(context, error_handler=None):
        raise NotSupportedError("strict refusal")


def _streaming_error_records(caplog):
    records = [r for r in caplog.records if r.name == "clickhouse_connect.driver.streaming"]
    return [r for r in records if r.levelno >= logging.ERROR]


@pytest.mark.asyncio
async def test_streaming_insert_driver_error_logs_debug(caplog):
    """Deterministic driver refusals propagate without ERROR-level noise."""
    context = MockContext()
    loop = asyncio.get_running_loop()

    source = StreamingInsertSource(RefusingTransform(), context, loop)
    with caplog.at_level(logging.DEBUG, logger="clickhouse_connect.driver.streaming"):
        source.start_producer()
        with pytest.raises(NotSupportedError, match="strict refusal"):
            async for _chunk in source.async_generator():
                pass
    await source.close()

    assert isinstance(source.insert_exception, NotSupportedError)
    assert getattr(context, "insert_exception", None) is None
    assert not _streaming_error_records(caplog)
    assert any("Insert producer error" in r.getMessage() for r in caplog.records)


def test_sync_streaming_insert_driver_error_logs_debug(caplog):
    """Deterministic driver refusals propagate without ERROR-level noise."""
    context = MockContext()

    source = _SyncStreamingInsertSource(RefusingTransform(), context)
    with caplog.at_level(logging.DEBUG, logger="clickhouse_connect.driver.streaming"):
        source.start_producer()
        with pytest.raises(NotSupportedError, match="strict refusal"):
            for _chunk in source.gen:
                pass

    assert isinstance(context.insert_exception, NotSupportedError)
    assert not _streaming_error_records(caplog)
    assert any("Insert producer error" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_streaming_insert_backpressure():
    """Test backpressure in streaming insert."""
    chunks = [f"chunk{i}".encode() for i in range(100)]
    transform = MockTransform(chunks)
    context = MockContext()
    loop = asyncio.get_running_loop()

    # Small queue size to force backpressure
    source = StreamingInsertSource(transform, context, loop, maxsize=2)
    source.start_producer()

    received = []
    async for chunk in source.async_generator():
        received.append(chunk)
        # Yield to allow producer to run (since we're in same loop/process)
        await asyncio.sleep(0.001)

    await source.close()

    assert len(received) == 100
    assert received == chunks


@pytest.mark.asyncio
async def test_streaming_insert_generator_close_unblocks_backpressured_producer(caplog):
    transform = BackpressuredTransform()
    source = StreamingInsertSource(transform, MockContext(), asyncio.get_running_loop(), maxsize=1)
    source.start_producer()
    generator = source.async_generator()

    try:
        assert await generator.__anext__() == b"chunk1"
        assert await asyncio.get_running_loop().run_in_executor(None, transform.blocked_put_started.wait, 1)

        await asyncio.wait_for(generator.aclose(), timeout=1)

        assert transform.finished.is_set()
        assert source._producer_future.done()
        with pytest.raises(RuntimeError, match="shutdown"):
            source.queue.sync_q.put(b"late chunk")
        await source.close()
        assert "Insert producer error" not in caplog.messages
    finally:
        source.queue.shutdown()
        await source.close()


class MockByteSource:
    """Mock ByteSource for ReadAheadSource tests."""

    def __init__(self, chunks, exception_tag=None, error=None):
        self._chunks = list(chunks)
        self._error = error
        self.exception_tag = exception_tag
        self.closed = False

    @property
    def gen(self):
        yield from self._chunks
        if self._error is not None:
            raise self._error

    def close(self):
        self.closed = True


class AsyncCloseByteSource:
    def __init__(self, chunks=()):
        self.chunks = chunks
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.closed = False
        self.sync_close_called = False

    @property
    def gen(self):
        yield from self.chunks

    async def aclose(self):
        self.close_started.set()
        await self.close_release.wait()
        self.closed = True

    def close(self):
        self.sync_close_called = True
        self.closed = True
        self.close_release.set()


class ReadBlockedByteSource:
    def __init__(self, early_chunks=(b"early_1", b"early_2")):
        self.early_chunks = early_chunks
        self.read_started = threading.Event()
        self.release_read = threading.Event()
        self.closed = False
        self.close_thread_id = None

    @property
    def gen(self):
        # By default, two immediate chunks start the producer before the third read blocks.
        yield from self.early_chunks
        self.read_started.set()
        self.release_read.wait(timeout=5.0)
        yield b"late"

    def close(self):
        self.close_thread_id = threading.get_ident()
        self.closed = True
        self.release_read.set()


class AsyncCloseReadBlockedSource:
    def __init__(self, loop, close_delay=0.0):
        self.loop = loop
        self.close_delay = close_delay
        self.read_started = threading.Event()
        self.read_finished = threading.Event()
        self.release_read = threading.Event()
        self.async_close_calls = 0
        self.async_close_finished = False
        self.sync_close_calls = 0
        self.sync_close_finished = False

    @property
    def gen(self):
        yield b"early_1"
        yield b"early_2"
        self.read_started.set()
        try:
            self.release_read.wait(timeout=5)
            yield b"late"
        finally:
            self.read_finished.set()

    async def aclose(self):
        self.async_close_calls += 1
        self.release_read.set()
        closed = await asyncio.to_thread(self.read_finished.wait, 1)
        if not closed:
            raise TimeoutError("read-ahead producer did not finish")
        await asyncio.sleep(self.close_delay)
        self.async_close_finished = True

    def close(self):
        self.sync_close_calls += 1
        self.loop.call_soon_threadsafe(self._finish_sync_close)

    def _finish_sync_close(self):
        self.release_read.set()
        self.sync_close_finished = True


def test_interruptible_stream_context_close_raises_on_blocked_next():
    started, closed = threading.Event(), threading.Event()

    def blocks():
        started.set()
        assert closed.wait(5)
        yield from ()

    source = SimpleNamespace(_interrupt_on_close=True, close=closed.set)
    stream = StreamContext(source, blocks())
    with ThreadPoolExecutor() as threads:
        with stream:
            blocked = threads.submit(next, stream)
            assert started.wait(5)
        with pytest.raises(StreamClosedError) as error:
            blocked.result(timeout=5)
    assert type(error.value) is StreamClosedError


def test_read_ahead_chunk_order():
    src = MockByteSource([b"a", b"b", b"c"])
    read_source = ReadAheadSource(src)
    assert list(read_source.gen) == [b"a", b"b", b"c"]
    assert read_source._thread is not None
    read_source.close()
    assert read_source._thread.is_alive() is False
    assert src.closed is True


def test_read_ahead_gen_cached():
    read_source = ReadAheadSource(MockByteSource([b"a"]))
    assert read_source.gen is read_source.gen
    read_source.close()


def test_read_ahead_first_chunk_does_not_wait_for_second():
    src = ReadBlockedByteSource(early_chunks=(b"early_1",))
    read_source = ReadAheadSource(src)
    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(next, read_source.gen)
        try:
            assert first.result(timeout=1.0) == b"early_1"
            assert read_source._thread is None
            assert not src.read_started.is_set()
        finally:
            src.release_read.set()
            first.result(timeout=1.0)
            read_source.close()
    assert list(read_source.gen) == []
    assert not src.read_started.is_set()


def test_read_ahead_error_forwarded_verbatim():
    err = ValueError("boom")
    src = MockByteSource([b"a", b"b"], error=err)
    read_source = ReadAheadSource(src)
    collected = []
    with pytest.raises(ValueError, match="boom") as excinfo:
        for chunk in read_source.gen:
            collected.append(chunk)
    assert collected == [b"a", b"b"]  # forwarded in stream order, error last
    assert excinfo.value is err  # verbatim, not re-wrapped
    read_source.close()


def test_read_ahead_tagged_exception_chunk_unchanged():
    # exception_tag is delegated and the chunk passes through verbatim so the codec scanner can find it.
    src = MockByteSource([b"prefix __exception__T\r\nboom\r\n"], exception_tag="T")
    read_source = ReadAheadSource(src)
    assert read_source.exception_tag == "T"
    assert list(read_source.gen) == [b"prefix __exception__T\r\nboom\r\n"]
    read_source.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["close", "aclose"])
async def test_read_ahead_close_releases_pending_consumer(asynchronous):
    entered_get = threading.Event()

    class TrackedQueue(queue.Queue):
        def get(self, block=True, timeout=None):
            if block:
                entered_get.set()
            return super().get(block, timeout)

    source = ReadBlockedByteSource()
    read_source = ReadAheadSource(source, maxsize=2)
    read_source.queue = TrackedQueue(maxsize=2)
    consumer = read_source.gen
    results = []
    worker = threading.Thread(target=lambda: results.append(next(consumer, None)), daemon=True)
    try:
        assert next(consumer) == b"early_1"
        assert next(consumer) == b"early_2"
        assert source.read_started.wait(1)
        worker.start()
        assert entered_get.wait(1)
        if asynchronous:
            await read_source.aclose()
            await read_source.aclose()
        else:
            read_source.close()
            read_source.close()
        worker.join(1)
        read_source._thread.join(1)
        assert not worker.is_alive()
        assert not read_source._thread.is_alive()
        assert source.closed
        assert results == [None]
    finally:
        source.release_read.set()
        read_source._stop_event.set()
        read_source._drain()
        read_source.queue.put_nowait(("eof", None))
        if worker.ident is not None:
            worker.join(2)
        read_source.close()


def test_read_ahead_close_during_block_terminates_thread():
    # A large producer fills the bounded queue while the consumer reads nothing, so the producer blocks in _put.
    src = MockByteSource([bytes([i % 256]) for i in range(500)])
    read_source = ReadAheadSource(src, maxsize=2)
    assert next(read_source.gen) == b"\x00"
    assert next(read_source.gen) == b"\x01"
    read_source.close()
    assert src.closed is True
    assert read_source._thread.is_alive() is False


def test_read_ahead_closes_interruptible_source_before_join(monkeypatch):
    source = ReadBlockedByteSource()
    read_source = ReadAheadSource(source, close_source_first=True)
    try:
        assert next(read_source.gen) == b"early_1"
        assert next(read_source.gen) == b"early_2"
        assert source.read_started.wait(5)
        join = read_source._thread.join

        def check_join(*args, **kwargs):
            assert source.closed
            return join(*args, **kwargs)

        monkeypatch.setattr(read_source._thread, "join", check_join)
        read_source.close()
        assert not read_source._thread.is_alive()
    finally:
        source.close()
        read_source.close()


@pytest.mark.parametrize("async_close", [False, True])
@pytest.mark.asyncio
async def test_read_ahead_close_finalizes_retained_source_iterator(async_close):
    finalized = threading.Event()

    def chunks():
        try:
            yield from (b"first", b"second", b"third", b"fourth")
        finally:
            finalized.set()

    # Keep a reference so generator cleanup cannot depend on garbage collection.
    src = Mock(spec=["gen", "close"], gen=chunks())
    read_source = ReadAheadSource(src, maxsize=1)
    try:
        assert next(read_source.gen) == b"first"
        assert next(read_source.gen) == b"second"
        if async_close:
            await read_source.aclose()
        else:
            await asyncio.to_thread(read_source.close)

        assert read_source._thread.is_alive() is False
        assert finalized.is_set()
        src.close.assert_called_once_with()
    finally:
        read_source.close()
        src.gen.close()


@pytest.mark.parametrize("chunks", [[], [b"a"], [b"a", b"b", b"c"]])
def test_read_ahead_close_before_consumption_never_starts_thread(chunks):
    src = MockByteSource(chunks)
    read_source = ReadAheadSource(src)
    consumer = read_source.gen
    read_source.close()
    assert src.closed is True
    assert list(consumer) == []
    assert read_source._thread is None

    closed = ReadAheadSource(MockByteSource([b"a"]))
    closed.close()
    with pytest.raises(RuntimeError, match="closed"):
        _ = closed.gen


@pytest.mark.parametrize("async_close", [False, True], ids=["close", "aclose"])
@pytest.mark.parametrize("pause_at", ["construct", "start"])
def test_read_ahead_close_during_producer_start(monkeypatch, async_close, pause_at):
    startup_paused = threading.Event()
    release_startup = threading.Event()
    cleanup_ready = threading.Event()
    reads_after_close = []

    class PausedThread(threading.Thread):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            if self.name == "clickhouse-read-ahead" and pause_at == "construct":
                startup_paused.set()
                assert release_startup.wait(2)

        def start(self):
            if self.name == "clickhouse-read-ahead" and pause_at == "start":
                startup_paused.set()
                assert release_startup.wait(2)
            super().start()

    class TrackedLock:
        def __init__(self):
            self.lock = threading.Lock()

        def __enter__(self):
            if not self.lock.acquire(blocking=False):
                cleanup_ready.set()
                self.lock.acquire()

        def __exit__(self, *args):
            self.lock.release()

    class TrackedSource(MockByteSource):
        @property
        def gen(self):
            yield b"first"
            yield b"second"
            reads_after_close.append(self.closed)
            yield b"third"

        def close(self):
            super().close()
            cleanup_ready.set()

        async def aclose(self):
            self.close()

    src = TrackedSource([])
    read_source = ReadAheadSource(src)
    read_source._release_lock = TrackedLock()
    consumer = read_source.gen
    assert next(consumer) == b"first"
    monkeypatch.setattr(threading, "Thread", PausedThread)

    def close():
        if async_close:
            run_in_new_loop(read_source.aclose())
        else:
            read_source.close()

    with ThreadPoolExecutor(max_workers=2) as executor:
        consumer_future = executor.submit(next, consumer, None)
        close_future = None
        try:
            assert startup_paused.wait(1)
            close_future = executor.submit(close)
            assert cleanup_ready.wait(1)
        finally:
            release_startup.set()
            consumer_future.result(timeout=2)
            if close_future is not None:
                close_future.result(timeout=2)
            if read_source._thread is not None and read_source._thread.is_alive():
                read_source._thread.join(timeout=1)
            read_source.close()

    assert src.closed
    assert not any(reads_after_close)
    if pause_at == "construct":
        assert read_source._thread is None
    else:
        assert read_source._thread is not None
        assert not read_source._thread.is_alive()


def test_read_ahead_thread_start_failure_does_not_publish_producer(monkeypatch):
    src = MockByteSource([b"first", b"second", b"third"])
    read_source = ReadAheadSource(src)
    consumer = read_source.gen
    assert next(consumer) == b"first"
    start_error = RuntimeError("thread start failed")

    def fail_start(self):
        raise start_error

    monkeypatch.setattr(threading.Thread, "start", fail_start)
    try:
        with pytest.raises(RuntimeError, match="thread start failed") as excinfo:
            next(consumer)
        assert excinfo.value is start_error
        assert read_source._thread is None
    finally:
        read_source.close()
    assert src.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("chunks_consumed", [0, 1, 2])
@pytest.mark.parametrize("cancel_close", [False, True])
async def test_read_ahead_async_close_awaits_source_aclose(chunks_consumed, cancel_close):
    chunks = (b"a", b"b", b"c")
    src = AsyncCloseByteSource(chunks)
    read_source = ReadAheadSource(src)
    for chunk in chunks[:chunks_consumed]:
        assert next(read_source.gen) == chunk
    thread = read_source._thread
    assert (thread is not None) is (chunks_consumed == 2)

    close_task = asyncio.create_task(read_source.aclose())
    await asyncio.wait_for(src.close_started.wait(), timeout=1.0)

    assert close_task.done() is False
    assert src.sync_close_called is False
    if cancel_close:
        close_task.cancel()
        await asyncio.sleep(0)
        assert close_task.done() is False
    src.close_release.set()
    if cancel_close:
        with pytest.raises(asyncio.CancelledError):
            await close_task
    else:
        await close_task

    assert src.closed is True
    assert read_source.source is None
    if thread is not None:
        assert thread.is_alive() is False


@pytest.mark.asyncio
@pytest.mark.parametrize("worker_async_close", [False, True], ids=["close", "aclose"])
async def test_read_ahead_concurrent_close_releases_source_once(worker_async_close):
    source_read = threading.Event()
    competing_read = threading.Event()
    loop_thread = threading.get_ident()

    class ReleaseLock:
        def __init__(self):
            self.lock = threading.Lock()

        def __enter__(self):
            if source_read.is_set():
                competing_read.set()
            return self.lock.__enter__()

        def __exit__(self, *args):
            return self.lock.__exit__(*args)

    class PausedReadAheadSource(ReadAheadSource):
        @property
        def source(self):
            source = self._source
            if threading.get_ident() != loop_thread and not source_read.is_set():
                source_read.set()
                assert competing_read.wait(2)
            elif source_read.is_set():
                competing_read.set()
            return source

        @source.setter
        def source(self, source):
            self._source = source

    src = Mock(spec=["close", "aclose"], aclose=AsyncMock())
    read_source = PausedReadAheadSource(src)
    read_source._release_lock = ReleaseLock()

    def worker_close():
        if worker_async_close:
            run_in_new_loop(read_source.aclose())
        else:
            read_source.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        close_future = executor.submit(worker_close)
        try:
            assert await asyncio.to_thread(source_read.wait, 1)
            await read_source.aclose()
            close_future.result(timeout=1)
        finally:
            competing_read.set()
            close_future.result(timeout=2)

    assert read_source.source is None
    assert src.close.call_count + src.aclose.await_count == 1


@pytest.mark.asyncio
async def test_read_ahead_async_close_finishes_cleanup_before_propagating_cancellation():
    loop = asyncio.get_running_loop()
    src = AsyncCloseReadBlockedSource(loop)
    read_source = ReadAheadSource(src)
    try:
        assert next(read_source.gen) == b"early_1"
        assert next(read_source.gen) == b"early_2"
        assert await asyncio.to_thread(src.read_started.wait, 1)

        close_task = asyncio.create_task(read_source.aclose())
        await asyncio.sleep(0.01)
        close_task.cancel()

        with pytest.raises(asyncio.CancelledError) as excinfo:
            await close_task

        assert excinfo.value.__cause__ is None
        assert read_source.source is None
        assert read_source._thread.is_alive() is False
        assert src.async_close_calls == 1
        assert src.async_close_finished is True
        assert src.sync_close_calls == 0
    finally:
        src.release_read.set()
        await asyncio.to_thread(read_source._thread.join, 1)


@pytest.mark.asyncio
async def test_read_ahead_finalizer_schedules_source_close():
    src = AsyncCloseByteSource()
    read_source = ReadAheadSource(src)
    read_source_ref = weakref.ref(read_source)

    del read_source
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 1.0
    while not src.sync_close_called:
        if loop.time() >= deadline:
            raise TimeoutError("read-ahead source finalizer did not finish")
        await asyncio.sleep(0.001)

    assert read_source_ref() is None
    assert src.close_started.is_set() is False
    assert src.closed is True


def test_read_ahead_finalizer_completes_during_loop_shutdown(caplog):
    source_holder = []

    async def launch_owner() -> None:
        owner_ready = asyncio.Event()

        async def own_source() -> None:
            source = AsyncCloseReadBlockedSource(asyncio.get_running_loop(), close_delay=0.05)
            read_source = ReadAheadSource(source)
            source_holder.append(source)
            assert next(read_source.gen) == b"early_1"
            assert next(read_source.gen) == b"early_2"
            assert await asyncio.to_thread(source.read_started.wait, 1)
            owner_ready.set()
            try:
                await asyncio.Event().wait()
            finally:
                del read_source

        asyncio.create_task(own_source())
        await owner_ready.wait()

    with caplog.at_level("ERROR", logger="asyncio"):
        run_in_new_loop(launch_owner())
        gc.collect()

    source = source_holder[0]
    assert source.async_close_calls == 0
    assert source.async_close_finished is False
    assert source.sync_close_calls == 1
    assert source.sync_close_finished is True
    assert source.read_finished.is_set()
    assert not any("Task was destroyed but it is pending" in message for message in caplog.messages)


@pytest.mark.parametrize("chunks_consumed", [1, 2])
def test_read_ahead_abandoned_source_is_collected(chunks_consumed):
    gc_was_enabled = gc.isenabled()
    gc.disable()
    read_source_ref = None
    try:
        src = MockByteSource([bytes([i % 256]) for i in range(500)])
        read_source = ReadAheadSource(src, maxsize=2)
        read_source_ref = weakref.ref(read_source)

        for i in range(chunks_consumed):
            assert next(read_source.gen) == bytes([i])
        thread = read_source._thread
        assert (thread is not None) is (chunks_consumed == 2)
        if thread is not None:
            deadline = time.time() + 1.0
            while time.time() < deadline and not read_source.queue.full():
                time.sleep(0.01)
            assert read_source.queue.full()

        del read_source
        if thread is not None:
            thread.join(timeout=1.0)
            assert thread.is_alive() is False
        assert read_source_ref() is None
        assert src.closed is True
    finally:
        if read_source_ref is not None:
            leaked_source = read_source_ref()
            if leaked_source is not None:
                leaked_source.close()
        if gc_was_enabled:
            gc.enable()


@pytest.mark.asyncio
async def test_read_ahead_abandoned_source_does_not_block_event_loop():
    gc_was_enabled = gc.isenabled()
    gc.disable()
    read_source_ref = None
    source = ReadBlockedByteSource()
    thread = None
    try:
        read_source = ReadAheadSource(source)
        read_source_ref = weakref.ref(read_source)
        assert next(read_source.gen) == b"early_1"
        assert next(read_source.gen) == b"early_2"
        thread = read_source._thread
        assert await asyncio.to_thread(source.read_started.wait, 1.0)

        loop = asyncio.get_running_loop()
        loop_thread_id = threading.get_ident()
        loop_ticked = asyncio.Event()
        loop.call_soon(loop_ticked.set)
        started = time.monotonic()
        del read_source

        await asyncio.wait_for(loop_ticked.wait(), timeout=0.5)
        assert time.monotonic() - started < 0.5
        assert read_source_ref() is None

        deadline = loop.time() + 2.0
        while loop.time() < deadline and not source.closed:
            await asyncio.sleep(0.01)
        assert source.closed is True
        assert source.close_thread_id != loop_thread_id
        await asyncio.to_thread(thread.join, 1.0)
        assert thread.is_alive() is False
    finally:
        if read_source_ref is not None:
            leaked_source = read_source_ref()
            if leaked_source is not None:
                leaked_source.close()
        source.release_read.set()
        if thread is not None:
            await asyncio.to_thread(thread.join, 1.0)
        if gc_was_enabled:
            gc.enable()


def test_read_ahead_finalizer_off_loop_fallback_releases_source():
    src = MockByteSource([bytes([i % 256]) for i in range(500)])
    read_source = ReadAheadSource(src, maxsize=2)
    assert next(read_source.gen) == b"\x00"
    assert next(read_source.gen) == b"\x01"
    read_source._stop_event.set()
    source, read_source.source = read_source.source, None
    assert source is not None

    _finalize_read_ahead_off_loop(source, read_source.queue, read_source._thread)

    assert read_source._thread.is_alive() is False
    assert src.closed is True


@pytest.mark.parametrize("chunks", [[], [b"only"]])
def test_read_ahead_short_stream_no_thread(chunks):
    src = MockByteSource(chunks)
    read_source = ReadAheadSource(src)
    assert list(read_source.gen) == chunks
    assert read_source._thread is None
    read_source.close()
    assert src.closed is True


@pytest.mark.parametrize("chunk_count", [0, 1, 2, 3])
def test_read_ahead_error_at_any_position_forwarded_verbatim(chunk_count):
    # Errors before the handoff propagate directly from the consuming thread, later ones through the queue.
    err = ValueError("boom")
    chunks = [bytes([i]) for i in range(chunk_count)]
    src = MockByteSource(chunks, error=err)
    read_source = ReadAheadSource(src)
    collected = []
    with pytest.raises(ValueError, match="boom") as excinfo:
        for chunk in read_source.gen:
            collected.append(chunk)
    assert collected == chunks
    assert excinfo.value is err
    assert (read_source._thread is not None) is (chunk_count >= 2)
    read_source.close()
    assert src.closed is True


@pytest.mark.asyncio
async def test_read_ahead_aclose_after_multi_chunk_stream():
    src = MockByteSource([b"a", b"b", b"c", b"d"])
    read_source = ReadAheadSource(src, maxsize=2)
    assert await asyncio.to_thread(list, read_source.gen) == [b"a", b"b", b"c", b"d"]
    thread = read_source._thread
    assert thread is not None
    await read_source.aclose()
    assert thread.is_alive() is False
    assert src.closed is True


def _make_aiohttp_reader(
    loop: asyncio.AbstractEventLoop,
    chunks: list[bytes],
    error: BaseException | None = None,
) -> aiohttp.StreamReader:
    protocol = BaseProtocol(loop)
    protocol.transport = Mock()
    reader = aiohttp.StreamReader(protocol, 2**16, loop=loop)
    for chunk in chunks:
        reader.feed_data(chunk)
    if error is not None:
        reader.set_exception(error)
    return reader


def _make_native_int32_block(values: list[int]) -> bytes:
    ctx = InsertContext(
        table="t",
        column_names=["x"],
        column_types=[get_from_name("Int32")],
        data=[values],
        column_oriented=True,
    )
    return b"".join(NativeTransform().build_insert(ctx)).split(b"\n", 1)[1]


@pytest.mark.asyncio
async def test_payload_error_drains_buffered_chunks_in_order():
    loop = asyncio.get_running_loop()
    reader = _make_aiohttp_reader(loop, [b"chunk_1", b"chunk_2", b"chunk_3"])
    response = Mock()
    response.content = reader
    response.headers = {}
    response.closed = False

    first_read = await reader.read(len(b"chunk_1") + 3)
    assert first_read == b"chunk_1chu"
    assert reader._buffer_offset == 3
    reader.set_exception(aiohttp.ClientPayloadError("Response payload is not completed"))

    source = StreamingResponseSource(response, encoding=None)
    await source.start_producer(loop)

    collected: list[bytes] = []

    def consume() -> Exception | None:
        try:
            for chunk in source.gen:
                collected.append(chunk)
        except Exception as ex:
            return ex
        return None

    caught = await loop.run_in_executor(None, consume)

    assert isinstance(caught, aiohttp.ClientPayloadError)
    assert collected == [b"nk_2", b"chunk_3"]


def _lz4_frame_per_chunk(chunks: list[bytes]) -> list[bytes]:
    compressor = _lz4_frame.LZ4FrameCompressor(auto_flush=True)
    header = compressor.begin()
    parts = [compressor.compress(chunk) for chunk in chunks]
    parts[0] = header + parts[0]
    parts[-1] += compressor.flush()
    return parts


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "buffer_cls, encoding",
    [
        pytest.param(PyResponseBuffer, None, id="py"),
        pytest.param(CResponseBuffer, None, id="c"),
        pytest.param(
            PyResponseBuffer,
            "lz4",
            id="py-lz4",
            marks=pytest.mark.skipif(_lz4_frame is None, reason="lz4 is not installed"),
        ),
    ],
)
async def test_payload_error_preserves_preceding_blocks_and_tagged_exception(buffer_cls, encoding):
    loop = asyncio.get_running_loop()
    chunks = [_make_native_int32_block([13, 79]), _make_native_int32_block([130, 790]), TAGGED_EXCEPTION_BODY]
    if encoding == "lz4":
        chunks = _lz4_frame_per_chunk(chunks)
    reader = _make_aiohttp_reader(
        loop,
        chunks,
        error=aiohttp.ClientPayloadError("Response payload is not completed"),
    )
    response = Mock()
    response.content = reader
    response.headers = {}
    response.closed = False

    source = StreamingResponseSource(response, encoding=encoding, exception_tag=TAGGED_EXCEPTION_TAG)
    await source.start_producer(loop)

    rows: list[tuple[int, ...]] = []

    def consume() -> StreamFailureError:
        res = NativeTransform.parse_response(buffer_cls(source), QueryContext())
        with res.row_block_stream as stream:
            for block in stream:
                rows.extend(block)
        raise AssertionError("Expected StreamFailureError")

    with pytest.raises(StreamFailureError) as exc_info:
        await loop.run_in_executor(None, consume)

    assert rows == [(13,), (79,), (130,), (790,)]
    assert str(exc_info.value) == "Big bam occurred right while reading the data"


@pytest.mark.asyncio
async def test_async_client_raw_stream_drains_buffered_chunks_on_payload_error():
    loop = asyncio.get_running_loop()
    reader = _make_aiohttp_reader(
        loop,
        [b"row_1\n", b"row_2\n"],
        error=aiohttp.ClientPayloadError("Response payload is not completed"),
    )
    response = Mock(content=reader, headers={}, closed=False, close=Mock(), _lease_release=Mock())

    client = AsyncClient("http", "unit.invalid", 8123)
    client._backend.execute_raw_stream = AsyncMock(return_value=response)

    chunks: list[bytes] = []
    stream = await client.raw_stream("SELECT 13", fmt="TabSeparated")
    with pytest.raises(aiohttp.ClientPayloadError):
        async with stream:
            async for chunk in stream:
                chunks.append(chunk)

    assert chunks == [b"row_1\n", b"row_2\n"]


@pytest.mark.asyncio
async def test_async_client_raw_stream_reports_tagged_server_error():
    loop = asyncio.get_running_loop()
    tag = "osgtueedaufafzsj"
    message = "Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
    block = f"__exception__\r\n{tag}\r\n{message}\n{len(message)} {tag}\r\n__exception__\r\n".encode()
    reader = _make_aiohttp_reader(
        loop,
        [b"row_1\n", b"row_2\n" + block],
        error=aiohttp.ClientPayloadError("Response payload is not completed"),
    )
    response = Mock(content=reader, headers={"X-ClickHouse-Exception-Tag": tag}, closed=False, close=Mock(), _lease_release=Mock())

    client = AsyncClient("http", "unit.invalid", 8123)
    client._backend.execute_raw_stream = AsyncMock(return_value=response)

    chunks: list[bytes] = []
    stream = await client.raw_stream("SELECT 13", fmt="TabSeparated")
    with pytest.raises(StreamFailureError) as exc_info:
        async with stream:
            async for chunk in stream:
                chunks.append(chunk)

    assert b"".join(chunks) == b"row_1\nrow_2\n" + block
    assert exc_info.value.code == 395
    assert exc_info.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
    assert str(exc_info.value) == message
    assert isinstance(exc_info.value.__cause__, aiohttp.ClientPayloadError)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
