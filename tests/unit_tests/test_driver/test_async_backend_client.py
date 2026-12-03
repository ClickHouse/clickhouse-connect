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
