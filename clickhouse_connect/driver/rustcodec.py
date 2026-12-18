import logging
import re
from collections.abc import Callable, Generator, Sequence
from typing import Any, Literal

from clickhouse_connect import common
from clickhouse_connect.datatypes import registry
from clickhouse_connect.datatypes.base import ClickHouseType, UnsupportedType, ch_read_formats, ch_write_formats
from clickhouse_connect.datatypes.container import Tuple
from clickhouse_connect.datatypes.network import IPv4
from clickhouse_connect.datatypes.special import UUID, SimpleAggregateFunction
from clickhouse_connect.datatypes.string import FixedString, String
from clickhouse_connect.datatypes.temporal import Date, DateTimeBase
from clickhouse_connect.driver.compression import get_compressor
from clickhouse_connect.driver.exceptions import (
    DataError,
    Error,
    NotSupportedError,
    ProgrammingError,
    StreamFailureError,
    _error_code_from_message,
    error_name_from_body,
)
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.npquery import NumpyResult
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.rustnumpy import (
    _build_converters,
    _contains_json_type,
    _convert_block,
    _normalize_json_shared_column,
)
from clickhouse_connect.driver.streaming import ReadAheadSource
from clickhouse_connect.driver.transform import (
    NativeTransform,
    Transform,
    extract_error_message,
    extract_exception_with_tag,
    format_stream_error,
)
from clickhouse_connect.driver.types import ByteSource, Closable

logger: logging.Logger = logging.getLogger(__name__)

_BINDING_ERROR_PREFIXES = ("Malformed payload:", "internal error:")

NativeCodec = Literal["python", "rust", "rust_strict"]

_VALID_CODECS = ("python", "rust", "rust_strict")
_FEED_SLICE_BYTES = 1 << 20

REQUIRED_BINDING_API_VERSION = 3
REQUIRED_COLUMN_BUFFER_API_VERSION = 1
# Optional capability: StreamDecoder(default_timezone=...) materializes timezone-less DateTime/DateTime64 in a
# named zone. Older cores lack it and keep routing ambient-timezone queries to Python.
DEFAULT_TIMEZONE_API_VERSION = 1
# Optional capability for NumPy and pandas leaf conversion.
LEAF_MATERIALIZER_API_VERSION = 1
# Optional capability for reporting columns that may need JSON shared-data decoding.
JSON_SHARED_COLUMNS_API_VERSION = 1
# Optional capability for preserving server-ordered Variant types during inserts.
VARIANT_WIRE_ORDER_API_VERSION = 1
TCP_BLOCK_API_VERSION = 1

_versions_logged = False


def _ch_core_module() -> Any:
    """Return the imported _ch_core module, or None if it is not available."""
    try:
        import _ch_core
    except ImportError:
        return None
    return _ch_core


def _log_versions_once(resolved: str, core: Any) -> None:
    global _versions_logged
    if _versions_logged:
        return
    _versions_logged = True
    logger.info(
        "native_codec=%s using clickhouse-connect-core %s (binding API %s, column buffer API %s, default timezone API %s, "
        "leaf materializer API %s, JSON shared columns API %s, Variant wire order API %s, TCP block API %s), clickhouse-connect %s",
        resolved,
        getattr(core, "__version__", "unknown"),
        getattr(core, "BINDING_API_VERSION", 0),
        getattr(core, "COLUMN_BUFFER_API_VERSION", 0),
        getattr(core, "DEFAULT_TIMEZONE_API_VERSION", 0),
        getattr(core, "LEAF_MATERIALIZER_API_VERSION", 0),
        getattr(core, "JSON_SHARED_COLUMNS_API_VERSION", 0),
        getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0),
        getattr(core, "TCP_BLOCK_API_VERSION", 0),
        common.version(),
    )


def resolve_native_codec(native_codec: str | None) -> str:
    """Resolve the effective codec name and verify a compatible compiled _ch_core module is available."""
    if native_codec is None:
        resolved = common.get_setting("native_codec")
    else:
        resolved = native_codec.strip().lower()
    if resolved not in _VALID_CODECS:
        raise ProgrammingError(f"Invalid native_codec {native_codec!r}; expected one of {', '.join(_VALID_CODECS)}")
    if resolved == "python":
        return resolved
    core = _ch_core_module()
    if core is None:
        raise NotSupportedError(
            f'native_codec="{resolved}" requires the compiled _ch_core extension module, which ships separately as '
            "the clickhouse-connect-core wheel and is not installed in this environment. Install it with "
            'pip install "clickhouse-connect[rust]", or use native_codec="python" to run without it.'
        )
    api_version = getattr(core, "BINDING_API_VERSION", 0)
    if api_version < REQUIRED_BINDING_API_VERSION:
        raise NotSupportedError(
            f"The installed clickhouse-connect-core version {getattr(core, '__version__', 'unknown')} provides "
            f"binding API {api_version}, but this version of clickhouse-connect requires binding API "
            f"{REQUIRED_BINDING_API_VERSION} or newer. Upgrade it with pip install --upgrade clickhouse-connect-core."
        )
    buffer_api_version = getattr(core, "COLUMN_BUFFER_API_VERSION", 0)
    if buffer_api_version < REQUIRED_COLUMN_BUFFER_API_VERSION:
        raise NotSupportedError(
            f"The installed clickhouse-connect-core version {getattr(core, '__version__', 'unknown')} provides "
            f"column buffer API {buffer_api_version}, but this version of clickhouse-connect requires column buffer API "
            f"{REQUIRED_COLUMN_BUFFER_API_VERSION} or newer. Upgrade it with pip install --upgrade clickhouse-connect-core."
        )
    _log_versions_once(resolved, core)
    return resolved


def _make_native_transform(native_codec: NativeCodec | None = None) -> Transform:
    """Build the Transform for the resolved codec."""
    resolved = resolve_native_codec(native_codec)
    if resolved == "python":
        return NativeTransform()
    return _RustNativeTransform(strict=(resolved == "rust_strict"))


def _ambient_timezone_name(context: QueryContext) -> str | None:
    """Return the IANA name of the zone bare DateTime renders in, or None when it renders naive-UTC.

    Only meaningful once the earlier eligibility checks pass, so active_tz(None) is the ambient zone
    (server or local), not a query, column, or response override.
    """
    ambient_tz = context.active_tz(None)
    # zoneinfo.ZoneInfo exposes its IANA key. Fixed offsets have no key the decoder can resolve.
    return getattr(ambient_tz, "key", None) if ambient_tz is not None else None


def _core_supports_default_timezone() -> bool:
    core = _ch_core_module()
    return getattr(core, "DEFAULT_TIMEZONE_API_VERSION", 0) >= DEFAULT_TIMEZONE_API_VERSION


def _core_supports_tcp_blocks(core: Any) -> bool:
    return getattr(core, "TCP_BLOCK_API_VERSION", 0) >= TCP_BLOCK_API_VERSION


def _rust_query_ineligible_reason(context: QueryContext) -> str | None:
    """Return a short reason the rust decoder cannot serve this query, or None if it can.

    column_oriented, streaming, block_info, column_renamer, numpy/pandas output, and
    settings/transport_settings/external_data are honored and not listed here. The columns-only LIMIT 0 branch is
    answered from FORMAT JSON metadata in both clients before any transform runs.
    """
    if context.query_formats:
        return "query_formats"
    if context.column_formats:
        return "column_formats"
    if ch_read_formats:
        return "global read format override"
    if not context.use_none:
        return "use_none=False"
    if context.encoding:
        return "custom encoding"
    if context.query_tz is not None:
        return "query_tz"
    if context.column_tzs:
        return "column_tzs"
    if context.response_tz is not None:
        return "server timezone header"
    if context.tz_mode != "naive_utc":
        return "tz_mode"
    # With the checks above excluded, active_tz(None) is None exactly when bare DateTime renders naive-UTC
    # (query.py active_tz). Any other ambient zone needs a core that applies it by IANA name, and only
    # Python row/column exits are eligible; numpy/pandas queries keep routing to the Python codec.
    if context.active_tz(None) is not None and (
        context.use_numpy or _ambient_timezone_name(context) is None or not _core_supports_default_timezone()
    ):
        return "ambient timezone"
    if context.use_numpy and getattr(_ch_core_module(), "LEAF_MATERIALIZER_API_VERSION", 0) < LEAF_MATERIALIZER_API_VERSION:
        return "NumPy/pandas leaf materialization capability"
    return None


class _ExceptionTagScanner:
    """Scans raw stream chunks for a complete tagged exception block, mirroring ResponseBuffer._check_for_exception."""

    def __init__(self, exception_tag: str):
        tag_bytes = exception_tag.encode()
        self._open_marker = b"__exception__\r\n" + tag_bytes
        self._close_marker = tag_bytes + b"\r\n__exception__"
        self._carryover = b""
        self._exception_buf: bytearray | None = None

    def push(self, chunk: bytes) -> bytes | None:
        if self._exception_buf is not None:
            self._exception_buf += chunk
            if self._close_marker in self._exception_buf:
                return bytes(self._exception_buf)
            return None
        search_data = self._carryover + chunk
        marker_pos = search_data.find(self._open_marker)
        if marker_pos != -1:
            self._exception_buf = bytearray(search_data[marker_pos:])
            if self._close_marker in self._exception_buf:
                return bytes(self._exception_buf)
            return None
        carry_size = len(self._open_marker) - 1
        if len(search_data) >= carry_size:
            self._carryover = search_data[-carry_size:]
        else:
            self._carryover = search_data
        return None


_UNSUPPORTED_DECODE_TYPE = re.compile(r"Unsupported ClickHouse type '(.*)' for column '")
_NO_CODEC_HINT = (
    "The Python codec cannot read this type either. "
    "For an AggregateFunction column, select finalizeAggregation(column) or the matching -Merge function instead"
)


def _contains_unsupported_type(ch_type: object) -> bool:
    """Return whether a ClickHouse type contains a type that the Python codec cannot read or write."""
    if not isinstance(ch_type, ClickHouseType):
        return False
    if isinstance(ch_type, UnsupportedType):
        return True
    for attr in ("element_type", "key_type", "value_type"):
        child = getattr(ch_type, attr, None)
        if child is not None and _contains_unsupported_type(child):
            return True
    return any(_contains_unsupported_type(child) for child in getattr(ch_type, "element_types", ()))


def _decode_error_type_unsupported(ex: Exception) -> bool:
    """Whether the type named in a rust decoder error is one the Python codec cannot read either."""
    match = _UNSUPPORTED_DECODE_TYPE.search(str(ex))
    if match is None:
        return False
    try:
        ch_type = registry.get_from_name(match.group(1))
    except Exception:  # pylint: disable=broad-exception-caught
        return False
    return _contains_unsupported_type(ch_type)


def _unsupported_decode_error(ex: Exception) -> NotSupportedError:
    if _decode_error_type_unsupported(ex):
        return NotSupportedError(f"The rust native codec cannot decode this response: {ex}. {_NO_CODEC_HINT}")
    return NotSupportedError(
        f'The rust native codec cannot decode this response: {ex}. Use native_codec="python" to fall back to the Python codec'
    )


def _binding_value_error(ex: ValueError) -> Error:
    return DataError(str(ex))


def _contains_datetime_type(ch_type: object) -> bool:
    """Return whether a ClickHouse type contains DateTime or DateTime64."""
    if not isinstance(ch_type, ClickHouseType):
        return False
    if isinstance(ch_type, DateTimeBase):
        return True
    for attr in ("element_type", "key_type", "value_type"):
        child = getattr(ch_type, attr, None)
        if child is not None and _contains_datetime_type(child):
            return True
    return any(_contains_datetime_type(child) for child in getattr(ch_type, "element_types", ()))


def _python_codec_tuple_container(ch_type: ClickHouseType) -> bool:
    """Whether the Python codec's C-accelerated column readers return this column as a tuple.

    Streamed column blocks match those containers exactly: read_str_col renders String (nullable
    included) and FixedString as tuples, the dataconv date/datetime/uuid/ipv4 readers render their
    non-nullable columns as tuples, and non-nullable unnamed Tuple columns are tuples of row tuples.
    """
    if isinstance(ch_type, SimpleAggregateFunction):
        ch_type = ch_type.element_type
    if ch_type.low_card:
        return False
    if isinstance(ch_type, String):
        return True
    if isinstance(ch_type, Tuple):
        return not ch_type.element_names and not ch_type.nullable
    if ch_type.nullable:
        return False
    return isinstance(ch_type, (FixedString, Date, DateTimeBase, UUID, IPv4))


def _chunk_has_server_error(chunk: bytes, exception_tag: str | None) -> bool:
    if not chunk:
        return False
    # On tag-capable servers (v25.11+) a real server error is caught by the scanner before decoding, so a
    # tagged block reaching here has no error. Only apply the byte heuristic for untagged servers, otherwise
    # block data containing b"Code: " would misclassify an unsupported-type error as a stream failure.
    if exception_tag:
        return bool(extract_exception_with_tag(chunk, exception_tag))
    return b"Code: " in chunk


class _BufferedQueryResult(QueryResult):
    """QueryResult over per-batch Python column lists materialized at parse time.

    The stream is fully consumed, decoded, and closed inside parse_response, so decode errors raise from
    the query call itself. result_rows chains zip(*batch) per batch, exactly how the Python codec generates
    rows from its column blocks, and result_columns concatenates per column across batches.
    """

    def __init__(self, batch_columns: list, names: tuple, col_types: tuple, column_oriented: bool, source: Closable):
        super().__init__(None, None, names, col_types, column_oriented, source)
        self._block_gen = None
        self._batch_columns = batch_columns

    @property
    def result_rows(self) -> Any:
        if self._result_rows is None:
            rows: list = []
            for columns in self._batch_columns:
                rows.extend(zip(*columns))
            self._result_rows = rows
        return self._result_rows

    @property
    def result_columns(self) -> Any:
        if self._result_columns is None:
            columns = self._batch_columns[0]
            for batch in self._batch_columns[1:]:
                for base, added in zip(columns, batch):
                    base.extend(added)
            # The first batch now holds the concatenated columns; collapse so a later
            # result_rows access does not see the trailing batches twice.
            self._batch_columns = [columns]
            self._result_columns = columns
        return self._result_columns


class _RustNativeTransform:
    """FORMAT Native codec backed by the compiled _ch_core module."""

    threaded_insert = True

    def __init__(self, strict: bool = False):
        self.strict = strict

    def parse_response(self, source: ByteSource, context: QueryContext, *, read_ahead: bool = True) -> NumpyResult | QueryResult:
        if context.internal:
            # Driver-internal metadata queries pin read formats and always use the Python codec, even under strict.
            return NativeTransform.parse_response(source, context)
        reason = _rust_query_ineligible_reason(context)
        if reason is not None:
            if self.strict:
                source.close()
                if reason == "NumPy/pandas leaf materialization capability":
                    raise NotSupportedError(
                        'native_codec="rust_strict" requires a newer clickhouse-connect-core with the '
                        "NumPy/pandas leaf materialization capability. "
                        "Upgrade it with pip install --upgrade clickhouse-connect-core, "
                        'or use native_codec="python" or "rust"'
                    )
                raise NotSupportedError(f'native_codec="rust_strict" does not support {reason}; use native_codec="python" or "rust"')
            logger.info("Native codec fallback to Python for query: %s", reason)
            return NativeTransform.parse_response(source, context)

        core = _ch_core_module()
        if core is None:
            source.close()
            raise NotSupportedError('The rust native codec is unavailable (_ch_core not importable); use native_codec="python"')

        # Read-ahead: a daemon thread pulls transport chunks into a bounded queue so the network read overlaps
        # decode. The consumer generator re-raises producer errors verbatim, in stream order, so the exception
        # mapping, tag scanning, and last-chunk heuristics below run unchanged on the consuming thread.
        read_source: ByteSource | ReadAheadSource = source
        if read_ahead:
            read_source = ReadAheadSource(source, close_source_first=True) if context.protocol_revision else ReadAheadSource(source)
        ambient_tz_name = _ambient_timezone_name(context)
        decoder_options: dict[str, Any] = {"has_block_info": context.block_info}
        if ambient_tz_name is not None:
            decoder_options["default_timezone"] = ambient_tz_name
        decode_blocks = context._tcp_decode_blocks = bool(context.protocol_revision)
        if decode_blocks:
            decoder = core.TcpBlockDecoder(context.protocol_revision, ambient_tz_name)
        else:
            decoder = core.StreamDecoder(**decoder_options)
        exception_tag = read_source.exception_tag
        scanner = _ExceptionTagScanner(exception_tag) if exception_tag else None
        last_chunk = b""
        show_clickhouse_errors = context.show_clickhouse_errors
        scan_http_errors = not context.protocol_revision

        def server_error(chunk: bytes) -> StreamFailureError:
            # Tagged text first, as in the Python codec, then the client's show_clickhouse_errors policy.
            message = extract_exception_with_tag(chunk, exception_tag or "") or extract_error_message(chunk)
            name = error_name_from_body(message) if show_clickhouse_errors else None
            return StreamFailureError(
                format_stream_error(message, show_clickhouse_errors),
                code=_error_code_from_message(message),
                name=name,
            )

        def raw_blocks() -> Generator[Any, None, None]:
            # Decode blocks lazily so streaming queries keep bounded memory. Errors surface here on the
            # consuming thread with the same mapping the Python codec uses; the source is closed before every raise.
            nonlocal last_chunk
            try:
                if decode_blocks:
                    for block in read_source.gen:
                        yield decoder.decode(block)
                    return
                for chunk in read_source.gen:
                    last_chunk = chunk
                    if scanner is not None:
                        hit = scanner.push(chunk)
                        if hit is not None:
                            read_source.close()
                            raise server_error(hit)
                    if len(chunk) > _FEED_SLICE_BYTES:
                        # Bound the decoder's copies and the blocks returned by each feed.
                        with memoryview(chunk) as view:
                            for start in range(0, len(view), _FEED_SLICE_BYTES):
                                yield from decoder.feed(view[start : start + _FEED_SLICE_BYTES])
                    else:
                        yield from decoder.feed(chunk)
                yield from decoder.finish()
            except StreamFailureError:
                raise
            except EOFError as ex:
                read_source.close()
                if scan_http_errors and _chunk_has_server_error(last_chunk, exception_tag):
                    raise server_error(last_chunk) from ex
                raise StreamFailureError("Stream ended unexpectedly (connection closed by server)") from ex
            except NotImplementedError as ex:
                read_source.close()
                if scan_http_errors and _chunk_has_server_error(last_chunk, exception_tag):
                    raise server_error(last_chunk) from ex
                raise _unsupported_decode_error(ex) from ex
            except ValueError as ex:
                read_source.close()
                if scan_http_errors and _chunk_has_server_error(last_chunk, exception_tag):
                    raise server_error(last_chunk) from ex
                raise _binding_value_error(ex) from ex
            except Exception as ex:
                read_source.close()
                if scan_http_errors and _chunk_has_server_error(last_chunk, exception_tag):
                    raise server_error(last_chunk) from ex
                if ex.__class__.__name__ == "ClientPayloadError":
                    raise StreamFailureError("Stream failed during read (connection closed by server)") from ex
                raise

        blocks = raw_blocks()
        try:
            first = next(blocks)
        except StopIteration:
            read_source.close()
            return NumpyResult() if context.use_numpy else QueryResult([])

        renamer = context.column_renamer
        try:
            names = tuple(renamer(name) if renamer is not None else name for name in first.column_names)
            col_types = tuple(registry._get_from_server_name(type_name) for type_name in first.column_type_names)
        except Exception:
            read_source.close()
            raise

        json_flags = [] if context.use_numpy else [_contains_json_type(col_type) for col_type in col_types]
        has_json = any(json_flags)
        track_json = has_json and getattr(core, "JSON_SHARED_COLUMNS_API_VERSION", 0) >= JSON_SHARED_COLUMNS_API_VERSION
        typed_numeric = context.streaming
        tuple_flags = [_python_codec_tuple_container(col_type) for col_type in col_types] if typed_numeric and not context.use_numpy else []
        # Older cores leave tuple wrapping to the Python walk for JSON-containing columns.
        flags = [tf and not jf for tf, jf in zip(tuple_flags, json_flags)] if has_json and not track_json else tuple_flags
        # None skips the binding's per-call flag extraction when no flag is set.
        rust_tuple_flags = flags if any(flags) else None

        def materialize_columns(batch: Any) -> list[Sequence[Any]]:
            if track_json:
                columns, json_indices = batch.to_python_columns_with_json_shared(
                    typed_numeric=typed_numeric, tuple_columns=rust_tuple_flags
                )
            elif typed_numeric:
                columns = batch.to_python_columns(typed_numeric=True, tuple_columns=rust_tuple_flags)
                if not has_json:
                    return columns
                json_indices = (i for i, flag in enumerate(json_flags) if flag)
            else:
                columns = batch.to_python_columns()
                if has_json:
                    return [_normalize_json_shared_column(col_type, column, context) for col_type, column in zip(col_types, columns)]
                return columns
            for i in json_indices:
                normalized = _normalize_json_shared_column(col_types[i], columns[i], context)
                columns[i] = tuple(normalized) if tuple_flags and tuple_flags[i] else normalized
            return columns

        if not context.use_numpy and not context.streaming:
            # Buffered query: materialize each batch to Python columns as it arrives so object building
            # on this thread overlaps the producer's transport drain, and any decode error surfaces here
            # rather than on a later result access.
            try:
                batch_columns = [materialize_columns(first)]
                for batch in blocks:
                    batch_columns.append(materialize_columns(batch))
            except NotImplementedError as ex:
                read_source.close()
                raise _unsupported_decode_error(ex) from ex
            except ValueError as ex:
                read_source.close()
                raise _binding_value_error(ex) from ex
            except Exception:
                read_source.close()
                raise
            read_source.close()
            return _BufferedQueryResult(batch_columns, names, col_types, context.column_oriented, read_source)

        try:
            if context.use_numpy:
                converters = _build_converters(col_types, context)
                first_columns = _convert_block(first, converters)
            else:
                first_columns = materialize_columns(first)
        except NotImplementedError as ex:
            read_source.close()
            raise _unsupported_decode_error(ex) from ex
        except ValueError as ex:
            read_source.close()
            if context.use_numpy and not str(ex).startswith(_BINDING_ERROR_PREFIXES):
                raise
            raise _binding_value_error(ex) from ex
        except Exception:
            read_source.close()
            raise

        if context.use_numpy:
            d_types = [col.dtype if hasattr(col, "dtype") else "O" for col in first_columns]

            def np_block_gen() -> Generator[list, None, None]:
                yield first_columns
                for batch in blocks:
                    try:
                        columns = _convert_block(batch, converters)
                    except NotImplementedError as ex:
                        read_source.close()
                        raise _unsupported_decode_error(ex) from ex
                    except ValueError as ex:
                        read_source.close()
                        if str(ex).startswith(_BINDING_ERROR_PREFIXES):
                            raise _binding_value_error(ex) from ex
                        raise
                    except Exception:
                        read_source.close()
                        raise
                    yield columns

            return NumpyResult(np_block_gen(), names, col_types, d_types, read_source)

        def block_gen() -> Generator[list, None, None]:
            yield first_columns
            for batch in blocks:
                try:
                    columns = materialize_columns(batch)
                except NotImplementedError as ex:
                    read_source.close()
                    raise _unsupported_decode_error(ex) from ex
                except ValueError as ex:
                    read_source.close()
                    raise _binding_value_error(ex) from ex
                except Exception:
                    read_source.close()
                    raise
                yield columns

        return QueryResult(None, block_gen(), names, col_types, context.column_oriented, read_source)

    def build_insert(
        self,
        context: InsertContext,
        error_handler: Callable[[Exception], None] | None = None,
    ) -> Generator[bytes, None, None]:
        core = _ch_core_module()
        if core is None:
            raise NotSupportedError('The rust native codec is unavailable (_ch_core not importable); use native_codec="python"')

        if common.get_setting("naive_datetime_insert") == "server" and any(
            _contains_datetime_type(ch_type) for ch_type in context.column_types
        ):
            if self.strict:
                raise NotSupportedError(
                    'native_codec="rust_strict" does not support naive_datetime_insert="server" for DateTime inserts; '
                    'use native_codec="python" or "rust"'
                )
            logger.info('Native codec fallback to Python for insert: naive_datetime_insert="server"')
            return NativeTransform.build_insert(context, error_handler)

        if ch_write_formats:
            # The rust encoder does not consult the global write-format registry, so per-value conversions
            # (e.g. set_write_format) would be ignored. Route these to the Python encoder.
            if self.strict:
                raise NotSupportedError(
                    'native_codec="rust_strict" does not support global write format overrides; use native_codec="python" or "rust"'
                )
            logger.info("Native codec fallback to Python for insert: global write format override")
            return NativeTransform.build_insert(context, error_handler)

        if context.col_simple_formats or context.col_type_formats or context.type_formats:
            # The rust encoder ignores user column/query formats. Gate on the compiled format dicts, which are
            # built from the user dict at init. _convert_pandas injects a harmless column_formats["int"] hint
            # for datetime columns post-init, and the rust encoder already accepts the raw int values it feeds.
            if self.strict:
                raise NotSupportedError(
                    'native_codec="rust_strict" does not support per-column or per-type write formats; use native_codec="python" or "rust"'
                )
            logger.info("Native codec fallback to Python for insert: column/type write format")
            return NativeTransform.build_insert(context, error_handler)

        column_names = list(context.column_names)
        type_names = [col_type.name for col_type in context.column_types]
        server_names = [col_type._server_type_name for col_type in context.column_types]
        type_options: dict[str, Any] = {}
        if any(server_names):
            if getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0) >= VARIANT_WIRE_ORDER_API_VERSION:
                type_names = [server_name or name for server_name, name in zip(server_names, type_names)]
                type_options["type_names_from_server"] = [name is not None for name in server_names]
            elif any(
                server_name is not None and registry.get_from_name(server_name).name != name
                for server_name, name in zip(server_names, type_names)
            ):
                if self.strict:
                    raise NotSupportedError(
                        'native_codec="rust_strict" requires a newer clickhouse-connect-core to insert server-ordered Variant types'
                    )
                logger.info("Native codec fallback to Python for insert: server-ordered Variant type")
                return NativeTransform.build_insert(context, error_handler)
        revision = context.protocol_revision
        try:
            core.encode_native_block(column_names, type_names, [[] for _ in column_names], 0, None, **type_options)
        except NotImplementedError as ex:
            if self.strict:
                if any(_contains_unsupported_type(col_type) for col_type in context.column_types):
                    raise NotSupportedError(
                        f'native_codec="rust_strict" cannot insert unsupported column type: {ex}; '
                        "no native codec can insert this column type"
                    ) from ex
                raise NotSupportedError(
                    f'native_codec="rust_strict" cannot insert unsupported column type: {ex}; use native_codec="python" or "rust"'
                ) from ex
            logger.info("Native codec fallback to Python for insert: unsupported type (%s)", ex)
            return NativeTransform.build_insert(context, error_handler)

        compression = context.compression if not revision and isinstance(context.compression, str) else None
        compressor = get_compressor(compression)

        def chunk_gen():
            for block in context.next_block():
                try:
                    names = list(block.column_names)
                    columns = list(block.column_data)
                    if revision:
                        output = core.encode_native_block(
                            names, type_names, columns, block.row_count, prefix=None, protocol_revision=revision, **type_options
                        )
                    else:
                        output = core.encode_native_block(names, type_names, columns, block.row_count, block.prefix, **type_options)
                except Exception as ex:
                    logger.error("Error serializing insert with Rust Native encoder", exc_info=True)
                    if not isinstance(ex, Error):
                        wrapped = DataError(str(ex))
                        wrapped.__cause__ = ex
                        ex = wrapped
                    if error_handler is None:
                        context.insert_exception = ex
                    else:
                        error_handler(ex)
                    if not revision:
                        yield b"INTERNAL EXCEPTION WHILE SERIALIZING"
                    return
                yield compressor.compress_block(output)
            footer = compressor.flush()
            if footer:
                yield footer

        return chunk_gen()
