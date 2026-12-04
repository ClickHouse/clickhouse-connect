from unittest.mock import AsyncMock, Mock

import pytest

from clickhouse_connect.driver._backend.contracts import AsyncBackend
from clickhouse_connect.driver._backend.httpcommon import parse_command_body
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution
from clickhouse_connect.driver.exceptions import OperationalError
from clickhouse_connect.driver.transform import NativeTransform

FULL_BODY = b"1234567\n"


@pytest.mark.parametrize(
    "body, expected",
    [
        (FULL_BODY, 1234567),
        (b"abc\n", "abc"),
        (b"abc\tdefgh\n", ["abc", "defgh"]),
        (b"\n", ""),
    ],
)
def test_parse_command_body_complete_row(body, expected):
    assert parse_command_body(body) == expected


@pytest.mark.parametrize("cut", range(1, len(FULL_BODY)))
def test_parse_command_body_rejects_cut_row(cut):
    with pytest.raises(OperationalError, match="Incomplete command response"):
        parse_command_body(FULL_BODY[:cut])


def test_parse_command_body_rejects_cut_multi_column_row():
    with pytest.raises(OperationalError):
        parse_command_body(b"abc\td")


def test_parse_command_body_keeps_binary_body():
    body = b"\xff\xfe\x00"
    assert parse_command_body(body) == str(body)


@pytest.mark.asyncio
async def test_async_command_rejects_cut_row():
    from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient

    backend = Mock(spec=AsyncBackend, capabilities=Capabilities(native_async=True))
    backend.execute_command = AsyncMock(side_effect=[CommandExecution(b"26.8.1.1\tUTC\n"), CommandExecution(b"1234")])
    client = AsyncBackendClient(backend, NativeTransform(), uri="stub://local")
    async with client:
        with pytest.raises(OperationalError, match="Incomplete command response"):
            await client.command("SELECT 1234567")
