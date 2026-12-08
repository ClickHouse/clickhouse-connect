import io
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pyarrow as pa
import pytest

from clickhouse_connect.driver import options
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import StreamFailureError
from clickhouse_connect.driver.query import ARROW_STREAM_END, ArrowStreamTail, arrow_stream_batches, to_arrow_batches

SCHEMA = pa.schema([("number", pa.uint64())])


def arrow_stream(batches: int = 5, rows: int = 10) -> tuple[bytes, list[int]]:
    """Build an ArrowStream body, as the server sends it, and return it with the offsets after the schema and each batch."""
    sink = pa.BufferOutputStream()
    offsets = []
    with pa.ipc.new_stream(sink, SCHEMA) as writer:
        for i in range(batches):
            writer.write_batch(pa.record_batch([pa.array(range(i * rows, (i + 1) * rows), pa.uint64())], schema=SCHEMA))
            offsets.append(sink.tell())
    return sink.getvalue().to_pybytes(), offsets


def chunked(data: bytes, size: int = 7):
    return (data[i : i + size] for i in range(0, len(data), size))


class FakeSource:
    """Stand-in for the streaming source of the async client."""

    def __init__(self, data: bytes):
        self.gen = chunked(data)
        self.aclose = AsyncMock()


def test_full_stream_is_read():
    body, _ = arrow_stream()
    assert body.endswith(ARROW_STREAM_END)
    batches = list(arrow_stream_batches(io.BytesIO(body)))
    assert sum(batch.num_rows for batch in batches) == 50


def test_stream_with_no_rows_is_read():
    body, _ = arrow_stream(batches=0)
    assert list(arrow_stream_batches(io.BytesIO(body))) == []


@pytest.mark.parametrize("keep", [0, 1, 2, 3, 4])
def test_cut_after_a_record_batch_raises(keep):
    body, offsets = arrow_stream()
    with pytest.raises(StreamFailureError, match="end-of-stream marker is missing"):
        list(arrow_stream_batches(io.BytesIO(body[: offsets[keep]])))


def test_empty_result_without_marker_raises():
    body, _ = arrow_stream(batches=0)
    with pytest.raises(StreamFailureError, match="end-of-stream marker is missing"):
        list(arrow_stream_batches(io.BytesIO(body[: -len(ARROW_STREAM_END)])))


def test_missing_marker_raises_after_all_batches():
    body, _ = arrow_stream()
    seen = []
    with pytest.raises(StreamFailureError):
        for batch in arrow_stream_batches(io.BytesIO(body[: -len(ARROW_STREAM_END)])):
            seen.append(batch.num_rows)
    assert sum(seen) == 50


def test_cut_inside_a_message_keeps_the_pyarrow_error():
    body, offsets = arrow_stream()
    with pytest.raises(pa.ArrowInvalid):
        list(arrow_stream_batches(io.BytesIO(body[: offsets[2] + 1])))


def test_tail_tracks_reads_of_any_size():
    tail = ArrowStreamTail(io.BytesIO(bytes(range(20))))
    assert tail.read(3) == bytes([0, 1, 2])
    assert tail.read() == bytes(range(3, 20))
    assert tail.read(5) == b""
    assert tail.last_reads == (bytes([0, 1, 2]), bytes(range(3, 20)))
    assert tail.closed is False


@pytest.mark.parametrize(
    "dtype,values",
    [(pa.int32(), [1, -1]), (pa.int32(), [-1, 0]), (pa.uint64(), [4294967295]), (pa.int64(), [-1, 0, 4294967295])],
)
def test_batch_that_ends_with_marker_bytes_is_not_the_marker(dtype, values):
    schema = pa.schema([("v", dtype)])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema) as writer:
        writer.write_batch(pa.record_batch([pa.array(values, dtype)], schema=schema))
        cut = sink.tell()
    body = sink.getvalue().to_pybytes()
    assert sum(b.num_rows for b in arrow_stream_batches(io.BytesIO(body))) == len(values)
    with pytest.raises(StreamFailureError):
        list(arrow_stream_batches(io.BytesIO(body[:cut])))


def test_to_arrow_batches_raises_on_cut_stream():
    body, offsets = arrow_stream()
    with pytest.raises(StreamFailureError), to_arrow_batches(io.BytesIO(body[: offsets[3]])) as stream:
        for _ in stream:
            pass
    with to_arrow_batches(io.BytesIO(body)) as stream:
        assert sum(b.num_rows for b in stream) == 50


def sync_client_double(body: bytes):
    return SimpleNamespace(
        tz_mode=None,
        _add_integration_tag=Mock(),
        _update_arrow_settings=lambda settings, use_strings: settings,
        raw_stream=lambda *args, **kwargs: io.BytesIO(body),
    )


def test_query_df_arrow_stream_raises_on_cut_stream(monkeypatch):
    monkeypatch.setattr("clickhouse_connect.driver.client.check_arrow", Mock())
    monkeypatch.setattr("clickhouse_connect.driver.client.check_pandas", Mock())
    monkeypatch.setattr("clickhouse_connect.driver.client._apply_arrow_tz_policy", lambda table, mode: table)
    body, offsets = arrow_stream()
    rows = []
    with Client.query_df_arrow_stream(sync_client_double(body), "SELECT number FROM numbers(50)") as stream:
        rows = [len(frame) for frame in stream]
    assert sum(rows) == 50
    rows = []
    with pytest.raises(StreamFailureError):
        with Client.query_df_arrow_stream(sync_client_double(body[: offsets[4]]), "SELECT number FROM numbers(50)") as stream:
            for frame in stream:
                rows.append(len(frame))
    assert sum(rows) == 50


@pytest.fixture
def async_client(monkeypatch):
    client = AsyncClient("http", "localhost", 8123)
    monkeypatch.setattr("clickhouse_connect.driver._asyncbackendclient.check_arrow", Mock())
    monkeypatch.setattr("clickhouse_connect.driver._asyncbackendclient._apply_arrow_tz_policy", lambda table, mode: table)
    monkeypatch.setattr(client, "_add_integration_tag", Mock())
    return client


def open_arrow_stream(client, monkeypatch, body: bytes) -> FakeSource:
    source = FakeSource(body)
    monkeypatch.setattr(client, "_open_arrow_stream", AsyncMock(return_value=source))
    return source


@pytest.mark.asyncio
async def test_async_query_arrow(async_client, monkeypatch):
    body, offsets = arrow_stream()
    source = open_arrow_stream(async_client, monkeypatch, body)
    table = await async_client.query_arrow("SELECT number FROM numbers(50)", settings={"max_block_size": 10})
    assert table.num_rows == 50
    source.aclose.assert_awaited_once()

    source = open_arrow_stream(async_client, monkeypatch, body[: offsets[4]])
    with pytest.raises(StreamFailureError, match="end-of-stream marker is missing"):
        await async_client.query_arrow("SELECT number FROM numbers(50)", settings={"max_block_size": 10})
    source.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_async_query_arrow_stream(async_client, monkeypatch):
    body, offsets = arrow_stream()
    open_arrow_stream(async_client, monkeypatch, body)
    stream = await async_client.query_arrow_stream("SELECT number FROM numbers(50)")
    async with stream:
        assert sum([batch.num_rows async for batch in stream]) == 50

    open_arrow_stream(async_client, monkeypatch, body[: offsets[2]])
    stream = await async_client.query_arrow_stream("SELECT number FROM numbers(50)")
    seen = []
    with pytest.raises(StreamFailureError, match="end-of-stream marker is missing"):
        async with stream:
            async for batch in stream:
                seen.append(batch.num_rows)
    assert sum(seen) == 30


def test_pyarrow_is_the_configured_arrow_module():
    assert options.arrow is None or options.arrow.ipc is pa.ipc
