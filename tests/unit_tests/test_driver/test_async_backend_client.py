import subprocess
import sys
from unittest.mock import Mock

import pytest

from clickhouse_connect.driver._backend.contracts import AsyncBackend
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution
from clickhouse_connect.driver.common import StreamContext
from clickhouse_connect.driver.transform import NativeTransform


@pytest.mark.asyncio
async def test_async_backend_client_executes_through_backend():
    from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient

    class Source:
        gen = iter([b"\x01\x01\x01n\x05UInt8\x0d"])

        def close(self):
            pass

        async def aclose(self):
            self.close()

    backend = Mock(spec=AsyncBackend, capabilities=Capabilities(native_async=True))
    backend.execute_command.side_effect = [CommandExecution(b"26.8.1.1\tUTC\n"), CommandExecution(b"79\n"), CommandExecution(b"")]
    backend.execute_query.side_effect = [QueryExecution(columns=[]), QueryExecution(source=Source())]
    backend.execute_raw_query.return_value = b""

    async def chunks():
        yield b"13\n"

    backend.execute_raw_stream.return_value = StreamContext(Source(), chunks())
    client = AsyncBackendClient(backend, NativeTransform(), uri="stub://local")

    async with client:
        assert await client.command("SELECT 79", data="") == 79
        assert backend.execute_command.await_args.args[4].retryable is True
        assert backend.execute_command.await_args.args[4].retries == client.query_retries > 0
        await client.command("INSERT INTO t VALUES (79)")
        assert backend.execute_command.await_args.args[4].retryable is False
        assert (await client.query("SELECT 13 AS n")).result_rows == [(13,)]
        async with await client.raw_stream("SELECT 13", fmt="TabSeparated") as stream:
            assert [chunk async for chunk in stream] == [b"13\n"]

    backend.close.assert_awaited_once()


def test_async_backend_client_import_without_aiohttp():
    script = """
import sys
sys.modules["aiohttp"] = None
from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient
"""
    subprocess.run([sys.executable, "-c", script], check=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("close_error", [None, OSError("close failed")])
async def test_async_backend_client_closes_backend_on_init_failure(close_error):
    from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient

    backend = Mock(spec=AsyncBackend, capabilities=Capabilities(native_async=True))
    backend.execute_command.side_effect = RuntimeError("handshake failed")
    backend.close.side_effect = close_error
    client = AsyncBackendClient(backend, NativeTransform(), uri="stub://local")

    with pytest.raises(RuntimeError, match="handshake failed"):
        async with client:
            pass

    backend.close.assert_awaited_once()
    assert client._initialized is False


@pytest.mark.asyncio
async def test_async_backend_client_closes_sync_source_on_parse_error():
    from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient

    class Source:
        gen = iter([])
        closed = False

        def close(self):
            self.closed = True

    source = Source()
    backend = Mock(spec=AsyncBackend, capabilities=Capabilities(native_async=True))
    backend.execute_command.side_effect = [CommandExecution(b"26.8.1.1\tUTC\n"), CommandExecution(b"")]
    backend.execute_query.side_effect = [QueryExecution(columns=[]), QueryExecution(source=source)]
    transform = Mock(spec=NativeTransform)
    transform.parse_response.side_effect = ValueError("parse failed")
    client = AsyncBackendClient(backend, transform, uri="stub://local")

    async with client:
        with pytest.raises(ValueError, match="parse failed"):
            await client.query("SELECT 1")

    assert source.closed
