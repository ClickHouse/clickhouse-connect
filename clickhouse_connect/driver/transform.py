import logging
from collections import deque
from collections.abc import Callable, Generator
from typing import Protocol

from clickhouse_connect.datatypes import registry
from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.container import Array, Map, Nested, Tuple
from clickhouse_connect.datatypes.dynamic import JSON, Dynamic, Variant
from clickhouse_connect.datatypes.special import SimpleAggregateFunction
from clickhouse_connect.driver.common import ShowClickHouseErrors, write_leb128
from clickhouse_connect.driver.compression import get_compressor
from clickhouse_connect.driver.exceptions import (
    GENERIC_CLICKHOUSE_ERROR,
    NotSupportedError,
    OperationalError,
    StreamCompleteException,
    StreamFailureError,
    _error_code_from_message,
    error_name_from_body,
    scrub_error_details,
)
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.npquery import NumpyResult
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.types import ByteSource

_EMPTY_CTX = QueryContext()
_BLOCK_INFO = b"\x01\x00\x02\xff\xff\xff\xff\x00"

logger: logging.Logger = logging.getLogger(__name__)


class Transform(Protocol):
    """Codec contract for FORMAT Native query decode and insert encode."""

    threaded_insert: bool

    def parse_response(self, source: ByteSource, context: QueryContext) -> NumpyResult | QueryResult: ...

    def build_insert(
        self,
        context: InsertContext,
        error_handler: Callable[[Exception], None] | None = None,
    ) -> Generator[bytes, None, None]: ...


class NativeTransform:
    threaded_insert: bool = False

    @staticmethod
    def parse_response(source: ByteSource, context: QueryContext = _EMPTY_CTX) -> NumpyResult | QueryResult:
        names = []
        col_types = []
        block_num = 0
        preserve_object_rows = False
        renamer = context.column_renamer
        show_clickhouse_errors = context.show_clickhouse_errors
        custom_serialization_flag = context.protocol_revision >= 54454

        def stream_failure(error_msg: str) -> StreamFailureError:
            return stream_failure_error(error_msg, show_clickhouse_errors)

        def extract_source_error(tagged_only: bool = False, require_error_code: bool = False) -> str | None:
            if not source.last_message:
                return None
            exception_tag = getattr(source, "exception_tag", None)
            if exception_tag:
                error_msg = extract_exception_with_tag(source.last_message, exception_tag)
                if error_msg:
                    return error_msg
            if tagged_only:
                return None
            if (require_error_code or show_clickhouse_errors is not True) and b"Code: " not in source.last_message[-1024:]:
                return None
            return extract_error_message(source.last_message)

        def get_block():
            nonlocal block_num, preserve_object_rows
            result_block = []
            try:
                try:
                    if context.block_info:
                        source.read_bytes(8)
                    num_cols = source.read_leb128()
                except StreamCompleteException:
                    error_msg = extract_source_error(tagged_only=True)
                    if error_msg:
                        raise stream_failure(error_msg) from None
                    return None
                num_rows = source.read_leb128()
                for col_num in range(num_cols):
                    orig_name = source.read_leb128_str()
                    type_name = source.read_leb128_str()
                    if custom_serialization_flag and source.read_byte():
                        raise NotSupportedError(f"Native custom serialization is not supported for column {orig_name!r}")
                    if block_num == 0:
                        disp_name = renamer(orig_name) if renamer is not None else orig_name
                        names.append(disp_name)
                        col_type = registry._get_from_server_name(type_name)
                        col_types.append(col_type)
                    else:
                        col_type = col_types[col_num]
                    context.start_column(orig_name)
                    if block_num == 0 and context.use_numpy and Map.read_format(context) == "pairs" and _contains_map(col_type):
                        preserve_object_rows = True
                    if num_rows == 0:
                        result_block.append(tuple())
                    else:
                        column = col_type.read_column(source, num_rows, context)
                        result_block.append(column)
            except Exception as ex:
                source.close()
                if isinstance(ex, StreamFailureError):
                    raise
                if isinstance(ex, StreamCompleteException):
                    # We ran out of data before it was expected, this could be ClickHouse reporting an error
                    # in the response
                    error_msg = extract_source_error()
                    if error_msg:
                        raise stream_failure(error_msg) from None
                    raise StreamFailureError("Stream ended unexpectedly (connection closed by server)") from ex

                # A read failure partway through the stream: OperationalError from the sync reader,
                # ClientPayloadError from aiohttp. ClickHouse may have written the real error into the
                # response body before the connection dropped, so prefer that over the transport error.
                # Without an error marker the buffered bytes are ordinary result data, not an error message.
                if not context.protocol_revision and (isinstance(ex, OperationalError) or ex.__class__.__name__ == "ClientPayloadError"):
                    error_msg = extract_source_error(require_error_code=True)
                    if error_msg:
                        raise stream_failure(error_msg) from None
                    raise StreamFailureError("Stream failed during read (connection closed by server)") from ex

                raise
            block_num += 1
            return result_block

        first_block = get_block()
        if first_block is None:
            return NumpyResult() if context.use_numpy else QueryResult([])

        def gen():
            yield first_block
            while True:
                next_block = get_block()
                if next_block is None:
                    return
                yield next_block

        if context.use_numpy:
            res_types = [col.dtype if hasattr(col, "dtype") else "O" for col in first_block]
            return NumpyResult(gen(), tuple(names), tuple(col_types), res_types, source, preserve_object_rows=preserve_object_rows)
        return QueryResult(None, gen(), tuple(names), tuple(col_types), context.column_oriented, source)

    @staticmethod
    def build_insert(
        context: InsertContext,
        error_handler: Callable[[Exception], None] | None = None,
    ) -> Generator[bytes, None, None]:
        revision = context.protocol_revision
        if revision > 54460:
            raise NotSupportedError(f"The Python codec cannot write Native blocks at protocol revision {revision}")
        compression = context.compression if not revision and isinstance(context.compression, str) else None
        compressor = get_compressor(compression)
        compress_block = bytes if revision else compressor.compress_block
        serialization_flag = b"\x00" if revision >= 54454 else b""

        def chunk_gen():
            for block in context.next_block():
                output = bytearray(_BLOCK_INFO if revision else block.prefix)
                write_leb128(block.column_count, output)
                write_leb128(block.row_count, output)
                for col_name, col_type, data in zip(block.column_names, block.column_types, block.column_data):
                    col_enc = col_name.encode()
                    write_leb128(len(col_enc), output)
                    output += col_enc
                    col_enc = col_type.insert_name.encode()
                    write_leb128(len(col_enc), output)
                    output += col_enc + serialization_flag
                    context.start_column(col_name)
                    try:
                        col_type.write_column(data, output, context)
                    except Exception as ex:
                        logger.error("Error serializing column `%s` into data type `%s`", col_name, col_type.name, exc_info=True)
                        if error_handler is None:
                            context.insert_exception = ex
                        else:
                            error_handler(ex)
                        if not revision:
                            # Send invalid data to reject the streamed HTTP insert.
                            yield b"INTERNAL EXCEPTION WHILE SERIALIZING"
                        return
                yield compress_block(output)
            footer = compressor.flush()
            if footer:
                yield footer

        return chunk_gen()


def _contains_map(ch_type: ClickHouseType) -> bool:
    if isinstance(ch_type, (Map, Dynamic, JSON)):
        return True
    if isinstance(ch_type, (Array, SimpleAggregateFunction)):
        return _contains_map(ch_type.element_type)
    if isinstance(ch_type, (Tuple, Nested, Variant)):
        return any(_contains_map(element) for element in ch_type.element_types)
    return False


def extract_exception_with_tag(message: bytes, exception_tag: str) -> str | None:
    """Extract exception message from the new format with exception tag. Server v25.11+.

    Format: __exception__\\r\\n<TAG>\\r\\n<error message>\\n<message_length> <TAG>\\r\\n__exception__\\r\\n
    The parsing below tolerates separator variations, but the tag is separated from __exception__ by a
    CRLF on both the opening and closing markers.
    """
    if not exception_tag:
        return None

    marker = b"__exception__"
    marker_pos = message.find(marker)
    if marker_pos == -1:
        return None

    pos = marker_pos + len(marker)
    while pos < len(message) and message[pos : pos + 1] in (b"\r", b"\n"):
        pos += 1

    tag_end = message.find(b"\r", pos)
    if tag_end == -1:
        tag_end = message.find(b"\n", pos)
    if tag_end == -1:
        return None

    found_tag = message[pos:tag_end].decode("ascii", errors="ignore").strip()
    if found_tag != exception_tag:
        return None

    pos = tag_end
    while pos < len(message) and message[pos : pos + 1] in (b"\r", b"\n"):
        pos += 1

    # Find the footer pattern: <message_length> <TAG>\r\n__exception__
    footer_pattern = f" {exception_tag}".encode()
    footer_pos = message.rfind(footer_pattern)
    if footer_pos == -1 or footer_pos < pos:
        return None

    suffix = message[footer_pos + len(footer_pattern) :]
    if b"__exception__" not in suffix:
        return None

    search_start = max(pos, footer_pos - 100)  # Search last 100 bytes for the newline
    last_newline = message.rfind(b"\n", search_start, footer_pos)
    if last_newline != -1:
        error_end = last_newline
        if error_end > 0 and message[error_end - 1 : error_end] == b"\r":
            error_end -= 1
    else:
        error_end = footer_pos

    error_message = message[pos:error_end]

    try:
        return error_message.decode("utf-8", errors="replace").strip()
    except Exception:
        return error_message.decode("latin-1", errors="replace").strip()


# The tagged exception block is a few hundred bytes. Keeping this much of the received tail
# also covers a long server message without holding a large response in memory.
TAGGED_EXCEPTION_TAIL_SIZE = 64 * 1024


def stream_failure_error(error_msg: str, show_clickhouse_errors: ShowClickHouseErrors) -> StreamFailureError:
    """Build the StreamFailureError for a server error that arrived after the response started."""
    name = error_name_from_body(error_msg) if show_clickhouse_errors else None
    return StreamFailureError(
        format_stream_error(error_msg, show_clickhouse_errors),
        code=_error_code_from_message(error_msg),
        name=name,
    )


def tagged_stream_error(
    received: bytes | bytearray,
    exception_tag: str | None,
    show_clickhouse_errors: ShowClickHouseErrors,
) -> StreamFailureError | None:
    """Return the server error if the received bytes end with the tagged exception block.

    ClickHouse 25.11+ writes this block into a response that already has HTTP 200 and then closes the
    connection, so the read fails with a transport error. Only the block that carries this response's
    X-ClickHouse-Exception-Tag counts, so row data that happens to contain the marker text is ignored.
    """
    if not exception_tag or not received:
        return None
    start = bytes(received).rfind(b"__exception__\r\n" + exception_tag.encode())
    if start == -1:
        return None
    error_msg = extract_exception_with_tag(bytes(received[start:]), exception_tag)
    if not error_msg:
        return None
    return stream_failure_error(error_msg, show_clickhouse_errors)


class ExceptionTail:
    """The last bytes of a response body, kept to find the tagged exception block when a read fails.

    Used by the raw stream and command reads, which hand bytes to the caller instead of parsing them.
    """

    def __init__(self, exception_tag: str | None, show_clickhouse_errors: ShowClickHouseErrors):
        self.exception_tag = exception_tag if isinstance(exception_tag, str) else None
        self.show_clickhouse_errors = show_clickhouse_errors
        # Received chunks, newest last, dropped from the left once the rest still cover the tail size.
        # Chunks are kept by reference and only joined when a read fails, so a stream is not copied.
        self._chunks: deque[bytes] = deque()
        self._size = 0

    def add(self, data: object) -> None:
        if not self.exception_tag or not isinstance(data, (bytes, bytearray)) or not data:
            return
        chunk = bytes(data[-TAGGED_EXCEPTION_TAIL_SIZE:])
        self._chunks.append(chunk)
        self._size += len(chunk)
        while self._size - len(self._chunks[0]) >= TAGGED_EXCEPTION_TAIL_SIZE:
            self._size -= len(self._chunks.popleft())

    def error(self) -> StreamFailureError | None:
        return tagged_stream_error(b"".join(self._chunks), self.exception_tag, self.show_clickhouse_errors)


def format_stream_error(error_msg: str, show_clickhouse_errors: ShowClickHouseErrors) -> str:
    """Apply the client's show_clickhouse_errors policy to a mid-stream server error message."""
    if show_clickhouse_errors is False:
        return GENERIC_CLICKHOUSE_ERROR
    if show_clickhouse_errors == "scrub":
        return scrub_error_details(error_msg)
    return error_msg


def extract_error_message(message: bytes) -> str:
    if len(message) > 1024:
        message = message[-1024:]
    error_start = message.find(b"Code: ")
    if error_start != -1:
        message = message[error_start:]
    try:
        message_str = message.decode()
    except UnicodeError:
        message_str = f"unrecognized data found in stream: `{message.hex()[128:]}`"
    return message_str
