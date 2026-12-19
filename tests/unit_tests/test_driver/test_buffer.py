import asyncio
import gc
import os
import subprocess
import sys
import threading

import pytest
from clickhouse_connect.driverc.buffer import ResponseBuffer as CResponseBuffer

from clickhouse_connect.driver.asyncqueue import AsyncSyncQueue
from clickhouse_connect.driver.buffer import ResponseBuffer as PyResponseBuffer
from clickhouse_connect.driver.exceptions import (
    GENERIC_CLICKHOUSE_ERROR,
    OperationalError,
    StreamCompleteException,
    StreamFailureError,
)
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.transform import NativeTransform
from tests.helpers import TAGGED_EXCEPTION_BODY, TAGGED_EXCEPTION_TAG, bytes_source, to_bytes

_STREAM_ERROR_MESSAGE = (
    "Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero. "
    "(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.2.4.23 (official build))"
)
_SCRUBBED_STREAM_ERROR_MESSAGE = (
    "Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
)


@pytest.mark.parametrize("cls", [PyResponseBuffer, CResponseBuffer])
@pytest.mark.parametrize("block_info", [False, True])
def test_native_block_header_eof(cls, block_info):
    context = QueryContext()
    context.block_info = block_info
    prefix = bytes.fromhex("01 00 02 ff ff ff ff 00") if block_info else b""
    # A complete block with a two-byte column count, one row, and 128 UInt8 columns.
    header = prefix + b"\x80\x01"
    block = header + b"\x01" + b"".join(b"\x01x\x05UInt8" + bytes([i]) for i in range(128))
    source = bytes_source(block, cls=cls)
    assert NativeTransform.parse_response(source, context).result_rows == [tuple(range(128))]

    # The next block has a two-byte column count (128). Only EOF before its first byte is clean.
    for cut in range(1, len(header)):
        source = bytes_source(block + header[:cut], chunk_size=1, cls=cls)
        with pytest.raises(StreamFailureError, match="Stream ended unexpectedly"):
            _ = NativeTransform.parse_response(source, context).result_rows


def test_gen_and_exception_tag_exposed():
    class Source:
        def __init__(self):
            self.gen = iter([b"chunk_1", b"chunk_2"])
            self.exception_tag = "TAG13"

        def close(self, ex: Exception | None = None):
            pass

    for cls in CResponseBuffer, PyResponseBuffer:
        buff = cls(Source())
        assert next(buff.gen) == b"chunk_1"
        assert buff.exception_tag == "TAG13"


def test_compiled_buffer_closes_source_during_cyclic_collection():
    closed = []

    class Source:
        def __init__(self):
            self.gen = iter(())
            self.ready = True

        def close(self):
            closed.append(self.ready)

    source = Source()
    source.buffer = CResponseBuffer(source)
    del source
    gc.collect()

    assert closed == [True]


def test_compiled_buffer_finalized_under_queue_lock_does_not_deadlock():
    queue: AsyncSyncQueue[bytes] = AsyncSyncQueue(maxsize=1)
    outcome = []

    class Source:
        def __init__(self):
            self.gen = iter(())
            self._loop = asyncio.get_running_loop()

        def close(self):
            queue.shutdown()

    async def put_while_collecting():
        loop = asyncio.get_running_loop()
        create_future = loop.create_future
        held = [CResponseBuffer(Source())]

        def collect_then_create():
            held.clear()
            return create_future()

        loop.create_future = collect_then_create  # type: ignore[method-assign]
        queue.sync_q.put(b"full")
        try:
            await queue.async_q.put(b"blocked")
        except RuntimeError as ex:
            outcome.append(str(ex))

    worker = threading.Thread(target=asyncio.run, args=(put_while_collecting(),), daemon=True)
    worker.start()
    worker.join(5)

    assert not worker.is_alive(), "GC close deadlocked on the queue lock"
    assert outcome == ["Queue is shutdown"]


def test_compiled_buffer_closes_sync_source_inline_on_loop_thread():
    closed = []

    class Source:
        def __init__(self):
            self.gen = iter(())

        def close(self):
            closed.append(True)

    async def drop():
        buffer = CResponseBuffer(Source())
        del buffer
        return list(closed)

    assert asyncio.run(drop()) == [True]


def test_compiled_buffer_closes_source_when_loop_closes_first():
    closed = threading.Event()

    class Source:
        def __init__(self):
            self.gen = iter(())
            self._loop = asyncio.get_running_loop()

        def close(self):
            closed.set()

    async def drop():
        asyncio.get_running_loop().stop()
        buffer = CResponseBuffer(Source())
        del buffer

    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(drop())
    finally:
        loop.close()

    assert closed.wait(5)


def test_read_ints():
    for cls in CResponseBuffer, PyResponseBuffer:
        buff = bytes_source("05 20 00 00 00 00 00 00 68 10 83 03 77", cls=cls)
        assert buff.read_uint64() == 8197
        assert buff.read_leb128() == 104
        assert buff.read_leb128() == 16
        assert buff.read_leb128() == 387
        assert buff.read_byte() == 0x77
        try:
            buff.read_byte()
        except StreamCompleteException:
            pass


def _encode_leb128(value: int) -> bytes:
    out = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


@pytest.mark.parametrize("value", [2**31, 2**32, 2**35, 2**63])
def test_read_leb128_large_values(value):
    data = _encode_leb128(value)
    c_result = bytes_source(data, cls=CResponseBuffer).read_leb128()
    py_result = bytes_source(data, cls=PyResponseBuffer).read_leb128()
    assert c_result == value
    assert py_result == value
    assert c_result == py_result


@pytest.mark.parametrize("reader", ["varint", "string", "nullable-string"])
def test_compiled_buffer_rejects_overflowing_leb128(reader):
    encoded = b"\x80" * 9 + b"\x02"
    if reader == "nullable-string":
        encoded = b"\x00" + encoded
    buff = bytes_source(encoded, cls=CResponseBuffer)
    with pytest.raises(OverflowError, match="LEB128"):
        if reader == "varint":
            buff.read_leb128()
        else:
            buff.read_str_col(1, "utf8", nullable=reader == "nullable-string")


@pytest.mark.parametrize(
    "method,args",
    [
        ("read_array", ("q", sys.maxsize // 8 + 1)),
        ("read_bytes_col", (sys.maxsize // 2 + 1, 2)),
        ("read_fixed_str_col", (sys.maxsize // 2 + 1, 2)),
    ],
)
def test_compiled_buffer_rejects_oversized_column(method, args):
    buff = bytes_source(b"", cls=CResponseBuffer)
    with pytest.raises(OverflowError, match="Byte count"):
        getattr(buff, method)(*args)


def test_compiled_buffer_handles_corrupt_shared_string_length():
    code = """
import sys
from clickhouse_connect.datatypes.binary_value import _decode_binary_value
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driverc.buffer import ResponseBuffer

assert RespBuffCls is ResponseBuffer
if sys.platform == "linux":
    import resource
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    limit = 2**30
    resource.setrlimit(resource.RLIMIT_AS, (limit if soft == resource.RLIM_INFINITY else min(soft, limit), hard))

data = bytes.fromhex("1e1501a4b1e1948ebc316a465521")
try:
    _decode_binary_value(data, QueryContext())
except (MemoryError, OverflowError):
    pass
else:
    raise AssertionError("Invalid shared String length was accepted")
"""
    result = subprocess.run(
        [sys.executable, "-c", code], env={**os.environ, "CLICKHOUSE_CONNECT_USE_C": "1"}, capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr


def test_read_strings():
    for cls in CResponseBuffer, PyResponseBuffer:
        buff = bytes_source("04 43 44 4d 41", cls=cls)
        assert buff.read_leb128_str() == "CDMA"
        try:
            buff.read_str_col(2, "utf8")
        except StreamCompleteException:
            pass


def test_read_bytes():
    for cls in (
        CResponseBuffer,
        PyResponseBuffer,
    ):
        buff = bytes_source("04 43 44 4d 41 22 44 66 88 AA", cls=cls)
        buff.read_byte()
        assert buff.read_bytes(5) == to_bytes("43 44 4d 41 22")
        try:
            buff.read_bytes(10)
        except StreamCompleteException:
            pass


def test_fixed_string_strips_padding():
    data = bytes.fromhex("41 00 00 00 42 43 00 00")
    expected = ["A", "BC"]
    for cls in CResponseBuffer, PyResponseBuffer:
        buff = bytes_source(data, cls=cls)
        assert list(buff.read_fixed_str_col(4, 2, "utf8")) == expected


def test_tagged_exception_extracts_clean_message():
    class TaggedSource:
        def __init__(self):
            self.gen = iter([TAGGED_EXCEPTION_BODY])
            self.exception_tag = TAGGED_EXCEPTION_TAG

        def close(self, ex: Exception | None = None):
            pass

    for cls in CResponseBuffer, PyResponseBuffer:
        with pytest.raises(StreamFailureError) as ex:
            NativeTransform.parse_response(cls(TaggedSource()))
        assert str(ex.value) == "Big bam occurred right while reading the data"


@pytest.mark.parametrize("split_point", ["closing_marker", "opening_marker"])
def test_tagged_exception_split_across_chunks(split_point):
    # The server can split the in-band exception block across transport chunks. Chunk it so that no
    # single chunk holds the whole block, which defeats the last-chunk fallback in
    # NativeTransform.parse_response: a clean error can only come from the cross-chunk scan in
    # ResponseBuffer._check_for_exception, which must reassemble the block from both chunks.
    body = TAGGED_EXCEPTION_BODY
    if split_point == "closing_marker":
        # Opening marker and message in the first chunk, closing marker alone in the last chunk. The
        # closing marker (tag then __exception__) only appears in the footer, so split at the footer tag.
        # Exercises the exception_buf accumulation branch.
        split = body.rfind(TAGGED_EXCEPTION_TAG.encode())
    else:
        # Split inside the opening __exception__ marker itself, so neither chunk contains the whole
        # marker. Exercises the _carryover branch, which must rejoin the marker across the two chunks.
        split = body.find(b"__exception__") + 7
    chunks = [body[:split], body[split:]]

    class ChunkedSource:
        def __init__(self):
            self.gen = iter(chunks)
            self.exception_tag = TAGGED_EXCEPTION_TAG

        def close(self, ex: Exception | None = None):
            pass

    for cls in CResponseBuffer, PyResponseBuffer:
        with pytest.raises(StreamFailureError) as ex:
            NativeTransform.parse_response(cls(ChunkedSource()))
        assert str(ex.value) == "Big bam occurred right while reading the data"


def _tagged_exception_body(message: str) -> bytes:
    encoded = message.encode()
    return (
        b"bodybody\r\n__exception__\r\n"
        + TAGGED_EXCEPTION_TAG.encode()
        + b"\r\n"
        + encoded
        + b"\n"
        + str(len(encoded)).encode()
        + b" "
        + TAGGED_EXCEPTION_TAG.encode()
        + b"\r\n__exception__\r\n"
    )


@pytest.mark.parametrize(
    "mode,expected,expected_name",
    [
        (True, _STREAM_ERROR_MESSAGE, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"),
        ("scrub", _SCRUBBED_STREAM_ERROR_MESSAGE, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"),
        (False, GENERIC_CLICKHOUSE_ERROR, None),
    ],
)
def test_tagged_exception_honors_show_clickhouse_errors(mode, expected, expected_name):
    class TaggedSource:
        def __init__(self):
            self.gen = iter([_tagged_exception_body(_STREAM_ERROR_MESSAGE)])
            self.exception_tag = TAGGED_EXCEPTION_TAG

        def close(self, ex: Exception | None = None):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = mode
    for cls in CResponseBuffer, PyResponseBuffer:
        with pytest.raises(StreamFailureError) as ex:
            NativeTransform.parse_response(cls(TaggedSource()), context)
        assert str(ex.value) == expected
        assert ex.value.code == 395
        assert ex.value.name == expected_name


def test_incomplete_block_server_error_exposes_metadata():
    class IncompleteSource:
        last_message = _STREAM_ERROR_MESSAGE.encode()

        def read_byte(self):
            return 1

        def read_leb128(self):
            raise StreamCompleteException

        def close(self):
            pass

    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(IncompleteSource())

    assert ex.value.code == 395
    assert ex.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"


def test_transport_failure_server_error_exposes_metadata():
    class FailedSource:
        last_message = _STREAM_ERROR_MESSAGE.encode()

        def read_byte(self):
            raise OperationalError("transport failed")

        def close(self):
            pass

    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource())

    assert ex.value.code == 395
    assert ex.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"


def test_transport_failure_malformed_server_metadata_stays_none():
    class FailedSource:
        last_message = b"Code: invalid. DB::Exception: malformed metadata"

        def read_byte(self):
            raise OperationalError("transport failed")

        def close(self):
            pass

    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource())

    assert ex.value.code is None
    assert ex.value.name is None


def test_transport_failure_with_native_last_message_does_not_leak_binary_data():
    class FailedSource:
        last_message = b"\xff" * 80

        def read_byte(self):
            raise OperationalError("transport failed")

        def close(self):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = "scrub"
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource(), context)
    assert str(ex.value) == "Stream failed during read (connection closed by server)"

    context.show_clickhouse_errors = True
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource(), context)
    assert str(ex.value) == "Stream failed during read (connection closed by server)"


@pytest.mark.parametrize("client_mode", ["sync", "async"])
@pytest.mark.parametrize("mode", [True, "scrub", False])
def test_transport_failure_after_result_data_uses_connection_drop_message(client_mode, mode):
    if client_mode == "sync":
        transport_error = OperationalError("transport failed")
    else:
        aiohttp = pytest.importorskip("aiohttp")
        transport_error = aiohttp.ClientPayloadError("Response payload is not completed")

    class FailedSource:
        # The buffered chunk holds Native result data received before the connection dropped.
        last_message = bytes(range(256)) * 4

        def read_byte(self):
            raise transport_error

        def close(self):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = mode
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource(), context)
    assert str(ex.value) == "Stream failed during read (connection closed by server)"
    assert ex.value.__cause__ is transport_error


def test_existing_stream_failure_preserves_identity_and_metadata():
    original = StreamFailureError(
        "original stream failure",
        code=395,
        name="FUNCTION_THROW_IF_VALUE_IS_NON_ZERO",
    )

    class FailedSource:
        last_message = b""

        def __init__(self):
            self.closed = False

        def read_byte(self):
            raise original

        def close(self):
            self.closed = True

    source = FailedSource()
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(source)

    assert ex.value is original
    assert str(ex.value) == "original stream failure"
    assert ex.value.code == 395
    assert ex.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
    assert source.closed is True


def test_scrub_mode_ignores_code_marker_outside_error_window():
    class FailedSource:
        last_message = b"Code: 395. " + (b"x" * 1100) + b"private_row=user_1"

        def read_byte(self):
            raise OperationalError("transport failed")

        def close(self):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = "scrub"
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource(), context)
    assert str(ex.value) == "Stream failed during read (connection closed by server)"
    assert "private_row" not in str(ex.value)


@pytest.mark.parametrize("mode", [True, "scrub", False])
def test_stream_complete_without_server_error_uses_connection_drop_message(mode):
    class ShortSource:
        last_message = b""

        def read_byte(self):
            return 1

        def read_leb128(self):
            raise StreamCompleteException

        def close(self):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = mode
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(ShortSource(), context)
    assert str(ex.value) == "Stream ended unexpectedly (connection closed by server)"
    assert ex.value.code is None
    assert ex.value.name is None


@pytest.mark.parametrize("mode", [True, "scrub", False])
def test_read_failure_without_server_error_uses_connection_drop_message(mode):
    class FailedSource:
        last_message = b""

        def read_byte(self):
            raise OperationalError("transport failed with no server message")

        def close(self):
            pass

    context = QueryContext()
    context.show_clickhouse_errors = mode
    with pytest.raises(StreamFailureError) as ex:
        NativeTransform.parse_response(FailedSource(), context)
    assert str(ex.value) == "Stream failed during read (connection closed by server)"
    assert ex.value.code is None
    assert ex.value.name is None
