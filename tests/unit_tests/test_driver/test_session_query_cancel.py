import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiohttp
from urllib3 import Timeout
from urllib3.exceptions import ReadTimeoutError

from clickhouse_connect.driver._backend.http_async import HttpAsyncBackend, SessionLease
from clickhouse_connect.driver._backend.http_sync import HttpSyncBackend
from clickhouse_connect.driver._backend.httpcommon import build_kill_query
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.exceptions import OperationalError
from clickhouse_connect.driver.streaming import _cancel_query_tasks, start_streaming_response


def _make_sync_backend(pool_manager=None, *, autogenerate_query_id=True):
    return HttpSyncBackend(
        url="http://localhost:8123",
        pool_manager=pool_manager or Mock(),
        owns_pool_manager=False,
        headers={"X-ClickHouse-User": "default"},
        params={},
        timeout=Timeout(connect=10, read=1),
        server_host_name=None,
        token_provider=None,
        autogenerate_query_id=autogenerate_query_id,
    )


def _make_async_backend(*, autogenerate_query_id=True):
    return HttpAsyncBackend(
        url="http://localhost:8123",
        headers={"X-ClickHouse-User": "default"},
        client_settings={},
        timeout=aiohttp.ClientTimeout(total=10),
        connector_kwargs={},
        ssl_context=None,
        proxy_url=None,
        server_host_name=None,
        token_provider=None,
        autogenerate_query_id=autogenerate_query_id,
    )


class _FakeSyncStreamResponse:
    def __init__(self, *, closed=False):
        self.status = 200
        self.headers = {"Content-Type": "application/octet-stream"}
        self._closed = closed
        self.close_calls = 0

    def isclosed(self):
        return self._closed

    def close(self):
        self.close_calls += 1
        self._closed = True


class _FakeAsyncContent:
    def __init__(self, chunks, block_forever=False):
        self._chunks = list(chunks)
        self._block_forever = block_forever

    async def read(self, _size):
        if self._chunks:
            return self._chunks.pop(0)
        if self._block_forever:
            await asyncio.Future()
        return b""

    async def iter_any(self):
        while self._chunks:
            yield self._chunks.pop(0)
        if self._block_forever:
            await asyncio.Future()


class _FakeAsyncResponse:
    def __init__(self, chunks, *, block_forever=False):
        self.status = 200
        self.headers = {}
        self.closed = False
        self.content = _FakeAsyncContent(chunks, block_forever=block_forever)

    async def read(self):
        return b""

    def close(self):
        self.closed = True


class TestSessionQueryCancel(unittest.TestCase):
    def test_build_kill_query_escapes_quotes_and_backslashes(self):
        self.assertEqual(
            build_kill_query(r"q'1\2"),
            rb"KILL QUERY WHERE query_id = 'q\'1\\2' SYNC",
        )

    def test_sync_read_timeout_cancels_session_query(self):
        kill_response = Mock()
        pool = Mock()
        pool.request.side_effect = [
            ReadTimeoutError(pool, "http://localhost:8123/", "Read timed out."),
            kill_response,
        ]
        backend = _make_sync_backend(pool)

        with self.assertRaises(OperationalError):
            backend.request(b"SELECT 1", {"session_id": "sess-1", "query_id": "qid-1"})

        self.assertIsNone(backend._active_session)
        self.assertEqual(pool.request.call_count, 2)
        method, url = pool.request.call_args_list[1].args
        kwargs = pool.request.call_args_list[1].kwargs
        self.assertEqual(method, "POST")
        self.assertEqual(url, "http://localhost:8123/")
        self.assertNotIn("session_id", url)
        self.assertEqual(kwargs["body"], b"KILL QUERY WHERE query_id = 'qid-1' SYNC")
        self.assertFalse(kwargs["retries"])
        kill_response.close.assert_called_once()

    def test_sync_keyboard_interrupt_cancels_session_query(self):
        kill_response = Mock()
        pool = Mock()
        pool.request.side_effect = [KeyboardInterrupt(), kill_response]
        backend = _make_sync_backend(pool)

        with self.assertRaises(KeyboardInterrupt):
            backend.request(b"SELECT 1", {"session_id": "sess-2", "query_id": "qid-2"})

        self.assertIsNone(backend._active_session)
        self.assertEqual(pool.request.call_count, 2)
        self.assertEqual(
            pool.request.call_args_list[1].kwargs["body"],
            b"KILL QUERY WHERE query_id = 'qid-2' SYNC",
        )
        kill_response.close.assert_called_once()

    def test_sync_read_timeout_without_session_does_not_kill(self):
        pool = Mock()
        pool.request.side_effect = ReadTimeoutError(pool, "http://localhost:8123/", "Read timed out.")
        backend = _make_sync_backend(pool)

        with self.assertRaises(OperationalError):
            backend.request(b"SELECT 1", {"query_id": "qid-no-sess"})

        self.assertEqual(pool.request.call_count, 1)

    def test_sync_kill_failure_does_not_mask_timeout_error(self):
        pool = Mock()
        pool.request.side_effect = [
            ReadTimeoutError(pool, "http://localhost:8123/", "Read timed out."),
            RuntimeError("kill failed"),
        ]
        backend = _make_sync_backend(pool)

        with self.assertRaises(OperationalError):
            backend.request(b"SELECT 1", {"session_id": "sess-3", "query_id": "qid-3"})

        self.assertEqual(pool.request.call_count, 2)

    def test_sync_raw_stream_early_close_cancels_once_and_completed_does_not(self):
        early_resp = _FakeSyncStreamResponse(closed=False)
        done_resp = _FakeSyncStreamResponse(closed=True)
        kill_resp = Mock()
        pool = Mock()
        pool.request.side_effect = [early_resp, kill_resp, done_resp]
        backend = _make_sync_backend(pool)

        resp1 = backend.request(b"SELECT 1", {"session_id": "sess-4", "query_id": "qid-early"}, stream=True)
        resp1.close()
        resp1.close()  # second close must not re-send KILL QUERY

        self.assertEqual(early_resp.close_calls, 2)
        self.assertEqual(pool.request.call_count, 2)
        self.assertEqual(
            pool.request.call_args_list[1].kwargs["body"],
            b"KILL QUERY WHERE query_id = 'qid-early' SYNC",
        )
        kill_resp.close.assert_called_once()

        resp2 = backend.request(b"SELECT 1", {"session_id": "sess-4", "query_id": "qid-done"}, stream=True)
        resp2.close()
        self.assertEqual(pool.request.call_count, 3)

    def test_async_cancelled_query_cancels_session_query(self):
        async def run():
            backend = _make_async_backend()
            kill_resp = _FakeAsyncResponse([])
            started = asyncio.Event()

            async def fake_request(**kwargs):
                if kwargs.get("params") and "session_id" in kwargs["params"]:
                    started.set()
                    await asyncio.Future()
                return kill_resp

            session = SimpleNamespace(closed=False, request=AsyncMock(side_effect=fake_request))
            backend.session_lease = SessionLease(session)

            task = asyncio.create_task(backend.request(b"SELECT 1", {"session_id": "asess-1", "query_id": "aqid-1"}))
            await started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

            self.assertIsNone(backend._active_session)
            self.assertEqual(session.request.call_count, 2)
            kill_kwargs = session.request.call_args_list[1].kwargs
            self.assertNotIn("params", kill_kwargs)
            self.assertEqual(kill_kwargs["data"], b"KILL QUERY WHERE query_id = 'aqid-1' SYNC")
            self.assertTrue(kill_resp.closed)

        asyncio.run(run())

    def test_async_timeout_cancels_session_query(self):
        async def run():
            backend = _make_async_backend()
            kill_resp = _FakeAsyncResponse([])
            session = SimpleNamespace(
                closed=False,
                request=AsyncMock(side_effect=[asyncio.TimeoutError(), kill_resp]),
            )
            backend.session_lease = SessionLease(session)

            with self.assertRaises(OperationalError):
                await backend.request(b"SELECT 1", {"session_id": "asess-2", "query_id": "aqid-2"})

            self.assertIsNone(backend._active_session)
            self.assertEqual(session.request.call_count, 2)
            self.assertEqual(
                session.request.call_args_list[1].kwargs["data"],
                b"KILL QUERY WHERE query_id = 'aqid-2' SYNC",
            )

        asyncio.run(run())

    def test_async_cancel_without_session_does_not_kill(self):
        async def run():
            backend = _make_async_backend()
            started = asyncio.Event()

            async def fake_request(**_kwargs):
                started.set()
                await asyncio.Future()

            session = SimpleNamespace(closed=False, request=AsyncMock(side_effect=fake_request))
            backend.session_lease = SessionLease(session)

            task = asyncio.create_task(backend.request(b"SELECT 1", {"query_id": "aqid-no-sess"}))
            await started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

            self.assertEqual(session.request.call_count, 1)

        asyncio.run(run())

    def test_async_streaming_source_early_aclose_cancels_session_query(self):
        async def run():
            backend = _make_async_backend()
            stream_resp = _FakeAsyncResponse([b"chunk1"], block_forever=True)
            kill_resp = _FakeAsyncResponse([])
            session = SimpleNamespace(
                closed=False,
                request=AsyncMock(side_effect=[stream_resp, kill_resp]),
            )
            backend.session_lease = SessionLease(session)

            response = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-3", "query_id": "aqid-stream"},
                stream=True,
                server_wait=False,
            )
            source = await start_streaming_response(response)
            first = await source.queue.async_q.get()
            self.assertEqual(first, b"chunk1")

            await source.aclose()
            await source.aclose()  # idempotent: only one KILL QUERY

            self.assertEqual(session.request.call_count, 2)
            self.assertEqual(
                session.request.call_args_list[1].kwargs["data"],
                b"KILL QUERY WHERE query_id = 'aqid-stream' SYNC",
            )

        asyncio.run(run())

    def test_async_streaming_source_completed_aclose_does_not_kill(self):
        async def run():
            backend = _make_async_backend()
            stream_resp = _FakeAsyncResponse([b"done"], block_forever=False)
            session = SimpleNamespace(
                closed=False,
                request=AsyncMock(return_value=stream_resp),
            )
            backend.session_lease = SessionLease(session)

            response = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-4", "query_id": "aqid-done"},
                stream=True,
                server_wait=False,
            )
            source = await start_streaming_response(response)
            self.assertEqual(await source.queue.async_q.get(), b"done")
            # Wait for EOF sentinel so producer marks completed
            eof = await source.queue.async_q.get()
            self.assertIsNotNone(eof)

            await source.aclose()
            self.assertEqual(session.request.call_count, 1)

        asyncio.run(run())

    def test_async_socket_timeout_cancels_session_query(self):
        async def run():
            for error_cls in (aiohttp.SocketTimeoutError, aiohttp.ServerTimeoutError):
                backend = _make_async_backend()
                kill_resp = _FakeAsyncResponse([])
                session = SimpleNamespace(
                    closed=False,
                    request=AsyncMock(side_effect=[error_cls("read timed out"), kill_resp]),
                )
                backend.session_lease = SessionLease(session)

                with self.assertRaises(OperationalError):
                    await backend.request(b"SELECT 1", {"session_id": "asess-sock", "query_id": "aqid-sock"})

                self.assertIsNone(backend._active_session)
                self.assertEqual(session.request.call_count, 2)
                self.assertEqual(
                    session.request.call_args_list[1].kwargs["data"],
                    b"KILL QUERY WHERE query_id = 'aqid-sock' SYNC",
                )
                self.assertTrue(kill_resp.closed)

        asyncio.run(run())

    def test_async_connection_timeout_retries_and_does_not_kill(self):
        conn_timeout_cls = getattr(aiohttp, "ConnectionTimeoutError", None)
        if conn_timeout_cls is None:
            self.skipTest("aiohttp.ConnectionTimeoutError not available")

        async def run():
            # First attempt times out connecting, retry succeeds -> no KILL QUERY
            backend = _make_async_backend()
            ok_resp = _FakeAsyncResponse([b"ok"])
            session = SimpleNamespace(
                closed=False,
                request=AsyncMock(side_effect=[conn_timeout_cls("connect timed out"), ok_resp]),
            )
            backend.session_lease = SessionLease(session)

            resp = await backend.request(b"SELECT 1", {"session_id": "asess-conn", "query_id": "aqid-conn"})
            self.assertIs(resp, ok_resp)
            self.assertEqual(session.request.call_count, 2)

            # Both connect attempts time out -> raises OperationalError without KILL QUERY
            backend2 = _make_async_backend()
            session2 = SimpleNamespace(
                closed=False,
                request=AsyncMock(side_effect=[conn_timeout_cls("connect 1"), conn_timeout_cls("connect 2")]),
            )
            backend2.session_lease = SessionLease(session2)

            with self.assertRaises(OperationalError):
                await backend2.request(b"SELECT 1", {"session_id": "asess-conn2", "query_id": "aqid-conn2"})

            self.assertIsNone(backend2._active_session)
            self.assertEqual(session2.request.call_count, 2)

        asyncio.run(run())

    def test_async_streaming_source_sync_close_retains_task_and_cancels_once(self):
        async def run():
            backend = _make_async_backend()
            stream_resp = _FakeAsyncResponse([b"chunk1"], block_forever=True)
            kill_started = asyncio.Event()
            release_kill = asyncio.Event()
            kill_resp = _FakeAsyncResponse([])

            async def fake_request(**kwargs):
                if kwargs.get("params") and "session_id" in kwargs["params"]:
                    return stream_resp
                kill_started.set()
                await release_kill.wait()
                return kill_resp

            session = SimpleNamespace(closed=False, request=AsyncMock(side_effect=fake_request))
            backend.session_lease = SessionLease(session)

            response = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-sync-close", "query_id": "aqid-sync-close"},
                stream=True,
                server_wait=False,
            )
            source = await start_streaming_response(response)
            self.assertEqual(await source.queue.async_q.get(), b"chunk1")

            source.close()
            source.close()  # idempotent: only one KILL QUERY
            await kill_started.wait()
            self.assertGreaterEqual(len(_cancel_query_tasks), 1)
            release_kill.set()
            await asyncio.gather(*list(_cancel_query_tasks))
            await asyncio.sleep(0)

            self.assertEqual(len(_cancel_query_tasks), 0)
            self.assertEqual(session.request.call_count, 2)
            self.assertEqual(
                session.request.call_args_list[1].kwargs["data"],
                b"KILL QUERY WHERE query_id = 'aqid-sync-close' SYNC",
            )

        asyncio.run(run())

    def test_async_raw_stream_source_early_aclose_and_close_cancel_once(self):
        async def run():
            # Early aclose sends exactly one KILL QUERY
            backend = _make_async_backend()
            stream_resp = _FakeAsyncResponse([b"chunk1"], block_forever=True)
            kill_resp = _FakeAsyncResponse([])
            session = SimpleNamespace(
                closed=False,
                request=AsyncMock(side_effect=[stream_resp, kill_resp]),
            )
            backend.session_lease = SessionLease(session)

            response = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-raw-1", "query_id": "aqid-raw-aclose"},
                stream=True,
                server_wait=False,
            )
            client = AsyncClient.__new__(AsyncClient)
            stream = client._raw_stream_context(response)
            first = await stream.gen.__anext__()
            self.assertEqual(first, b"chunk1")

            await stream.source.aclose()
            await stream.source.aclose()  # idempotent
            self.assertTrue(stream_resp.closed)
            self.assertEqual(session.request.call_count, 2)
            self.assertEqual(
                session.request.call_args_list[1].kwargs["data"],
                b"KILL QUERY WHERE query_id = 'aqid-raw-aclose' SYNC",
            )

            # Early sync close schedules retained cancel task and sends exactly one KILL QUERY
            stream_resp2 = _FakeAsyncResponse([b"chunk1"], block_forever=True)
            kill_started = asyncio.Event()
            release_kill = asyncio.Event()
            kill_resp2 = _FakeAsyncResponse([])

            async def fake_request2(**kwargs):
                if kwargs.get("params") and "session_id" in kwargs["params"]:
                    return stream_resp2
                kill_started.set()
                await release_kill.wait()
                return kill_resp2

            session2 = SimpleNamespace(closed=False, request=AsyncMock(side_effect=fake_request2))
            backend.session_lease = SessionLease(session2)

            response2 = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-raw-2", "query_id": "aqid-raw-close"},
                stream=True,
                server_wait=False,
            )
            stream2 = client._raw_stream_context(response2)
            self.assertEqual(await stream2.gen.__anext__(), b"chunk1")

            stream2.source.close()
            stream2.source.close()  # idempotent
            await kill_started.wait()
            self.assertGreaterEqual(len(_cancel_query_tasks), 1)
            release_kill.set()
            await asyncio.gather(*list(_cancel_query_tasks))
            await asyncio.sleep(0)

            self.assertEqual(len(_cancel_query_tasks), 0)
            self.assertTrue(stream_resp2.closed)
            self.assertEqual(session2.request.call_count, 2)
            self.assertEqual(
                session2.request.call_args_list[1].kwargs["data"],
                b"KILL QUERY WHERE query_id = 'aqid-raw-close' SYNC",
            )

            # Completed raw stream does not send KILL QUERY
            done_resp = _FakeAsyncResponse([b"done"], block_forever=False)
            session3 = SimpleNamespace(closed=False, request=AsyncMock(return_value=done_resp))
            backend.session_lease = SessionLease(session3)

            response3 = await backend.request(
                b"SELECT 1",
                {"session_id": "asess-raw-3", "query_id": "aqid-raw-done"},
                stream=True,
                server_wait=False,
            )
            stream3 = client._raw_stream_context(response3)
            chunks = [chunk async for chunk in stream3.gen]
            self.assertEqual(chunks, [b"done"])
            await stream3.source.aclose()
            self.assertEqual(session3.request.call_count, 1)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
