"""Shared request, response, and session logic for the native TCP transport."""

from __future__ import annotations

import getpass
import logging
import socket
import struct
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Context, Decimal, localcontext
from functools import partial
from math import copysign, isfinite
from typing import TYPE_CHECKING, Any, Literal, Protocol
from uuid import uuid4

from clickhouse_connect import common
from clickhouse_connect.datatypes import geometric
from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.container import Array, Map, Nested, Tuple
from clickhouse_connect.datatypes.dynamic import JSON, TypedVariant, _nest_value
from clickhouse_connect.datatypes.numeric import BFloat16, Float32
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.datatypes.special import SimpleAggregateFunction
from clickhouse_connect.driver._backend.models import QueryRuntime
from clickhouse_connect.driver.binding import (
    _SQL_TOKEN_CLOSE_PAREN,
    _SQL_TOKEN_INVALID,
    _SQL_TOKEN_OPEN_PAREN,
    _SQL_TOKEN_QUOTED_IDENTIFIER,
    _SQL_TOKEN_SEMICOLON,
    _SQL_TOKEN_WORD,
    _SQL_TRIVIA,
    _format_identifier,
    _next_sql_token,
    _SqlScanState,
    external_bind_re,
    format_str,
)
from clickhouse_connect.driver.bytesource import ByteArraySource
from clickhouse_connect.driver.common import ShowClickHouseErrors, coerce_bool
from clickhouse_connect.driver.exceptions import (
    DatabaseError,
    DataError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    StreamFailureError,
)
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.rustcodec import _ch_core_module, _core_supports_tcp_blocks
from clickhouse_connect.driver.transform import format_stream_error

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

TCP_TRANSPORT_SETTINGS = frozenset(
    {
        "database",
        "buffer_size",
        "session_id",
        "session_timeout",
        "session_check",
        "query_id",
        "quota_key",
        "compress",
        "decompress",
        "wait_end_of_query",
        "client_protocol_version",
        "role",
        "send_progress_in_http_headers",
        "http_headers_progress_interval_ms",
        "enable_http_compression",
        "cancel_http_readonly_queries_on_client_close",
    }
)

_CLIENT_SET_EXCLUSIONS = TCP_TRANSPORT_SETTINGS | {"readonly"}
_PROGRESS_KEYS = ("read_rows", "read_bytes", "total_rows_to_read", "written_rows", "written_bytes", "elapsed_ns")
_PROTOCOL_REVISION = 54460
_BLOCK_INFO_SIZE = 8
_BLOCK_COUNT_PREFIX_SIZE = _BLOCK_INFO_SIZE + 2 * 10  # Two UInt64 varints.
_BINARY_TYPE_SETTING = "output_format_native_encode_types_in_binary_format"
_NETWORK_COMPRESSION_METHOD = "network_compression_method"


class _TcpBlock(Protocol):
    def __len__(self) -> int: ...

    def __bytes__(self) -> bytes: ...


_DataBlock = tuple[bytes | _TcpBlock, ByteArraySource | None, int, int]
_WireSetting = tuple[str, str, Literal["important", "custom"]]
_TSV_ESCAPES = (
    (b"\\", b"\\\\"),
    (b"\b", b"\\b"),
    (b"\f", b"\\f"),
    (b"\n", b"\\n"),
    (b"\r", b"\\r"),
    (b"\t", b"\\t"),
    (b"\0", b"\\0"),
    (b"'", b"\\'"),
)
_JSON_ESCAPES = str.maketrans(
    {
        **{chr(code): f"\\u{code:04X}" for code in range(32)},
        '"': '\\"',
        "\\": "\\\\",
        "/": "\\/",
        "\b": "\\b",
        "\f": "\\f",
        "\n": "\\n",
        "\r": "\\r",
        "\t": "\\t",
        "\u2028": "\\u2028",
        "\u2029": "\\u2029",
    }
)


class _TransportError(Exception):
    """A socket error that can be retried before the response starts."""


@dataclass(frozen=True)
class _UseTarget:
    identifier: str
    parameter: tuple[str, str] | None = None


@dataclass(eq=False)
class ConnectionState:
    engine: Any
    database: _UseTarget | None
    revision: int = 0
    timezone: str | None = None
    default_database: _UseTarget | None = None
    session_timezone: str | None = None
    pending_settings: dict[str, str] = field(default_factory=dict)
    quota_key: str = ""


@dataclass(eq=False)
class _Exchange:
    streaming: bool = False
    completed: bool = False
    response_started: bool = False
    data_seen: bool = False
    summary: dict[str, str] = field(default_factory=dict)
    retire: bool = False


def _unsupported(feature: str) -> NotSupportedError:
    return NotSupportedError(f"The TCP interface does not support {feature}. Use the HTTP interface.")


def _setting_text(value: Any) -> str:
    return str(int(value)) if isinstance(value, bool) else str(value)


def _sql_text(sql: str | bytes) -> str:
    if isinstance(sql, str):
        return sql
    try:
        return sql.decode()
    except UnicodeDecodeError as ex:
        raise _unsupported("SQL that is not valid UTF-8") from ex


def _use_target(sql: str, parameters: list[tuple[str, str]]) -> _UseTarget | None:
    start = 0
    use_statement = False
    target = None
    scan_state = _SqlScanState({})
    while start < len(sql):
        token, end = _next_sql_token(sql, start, scan_state)
        if token not in _SQL_TRIVIA:
            text = sql[start:end]
            if use_statement:
                if token == _SQL_TOKEN_SEMICOLON:
                    return target
                if target is None and token == _SQL_TOKEN_WORD and text.upper() == "DATABASE":
                    target = _UseTarget(_format_identifier(text))
                else:
                    bind = external_bind_re.fullmatch(text)
                    if bind is not None:
                        name = bind.group(1)
                        for pair in parameters:
                            if pair[0] == name:
                                return _UseTarget(text, pair)
                        raise _unsupported("USE with a session query parameter")
                    # Preserve escapes in quoted identifiers.
                    return _UseTarget(_format_identifier(text) if token == _SQL_TOKEN_WORD else text)
            elif text.upper() != "USE":
                return None
            else:
                use_statement = True
        start = end
    return target


_OPERAND_KEYWORDS = frozenset(
    {"SELECT", "DISTINCT", "FROM", "JOIN", "BY", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "THEN", "ELSE", "INTERVAL"}
)
_NO_RESULT_STATEMENTS = frozenset({"ALTER", "DROP", "DETACH", "TRUNCATE", "OPTIMIZE"})


def _output_clause(sql: str) -> str | None:
    """Return a top-level FORMAT or INTO OUTFILE clause of the first statement."""
    tokens: list[tuple[int, str]] = []
    depth = 0
    start = 0
    scan_state = _SqlScanState()
    while start < len(sql):
        token, end = _next_sql_token(sql, start, scan_state)
        if token == _SQL_TOKEN_SEMICOLON:
            break
        if token == _SQL_TOKEN_OPEN_PAREN:
            depth += 1
        elif token == _SQL_TOKEN_CLOSE_PAREN:
            depth -= 1
        if token not in _SQL_TRIVIA and depth == 0:
            tokens.append((token, sql[start:end].upper() if token == _SQL_TOKEN_WORD else sql[start:end]))
        start = end
    check_format = bool(tokens) and tokens[0][1] not in _NO_RESULT_STATEMENTS
    for index, (token, word) in enumerate(tokens):
        if token != _SQL_TOKEN_WORD:
            continue
        following = tokens[index + 1 : index + 3]
        if (
            word == "INTO"
            and len(following) == 2
            and following[0] == (_SQL_TOKEN_WORD, "OUTFILE")
            and following[1][0] != _SQL_TOKEN_INVALID
            and following[1][1][0] in "'$"
        ):
            return "INTO OUTFILE"
        if word != "FORMAT" or not check_format or not index or not following:
            continue
        next_token, next_text = following[0]
        if next_token != _SQL_TOKEN_WORD and not (next_token == _SQL_TOKEN_QUOTED_IDENTIFIER and next_text[0] in '"`'):
            continue
        if len(following) == 2 and following[1] != (_SQL_TOKEN_WORD, "SETTINGS"):
            continue
        previous_token, previous_text = tokens[index - 1]
        if previous_token == _SQL_TOKEN_WORD:
            # FORMAT after a name start is an identifier. SELECT ALL starts one, GROUP BY ALL ends one.
            can_end = previous_text not in _OPERAND_KEYWORDS and not (
                previous_text == "ALL" and index >= 2 and tokens[index - 2][1] == "SELECT"
            )
        elif previous_text == "*":
            can_end = index >= 2 and tokens[index - 2][1] in {"SELECT", "DISTINCT", "ALL", ",", "."}
        else:
            can_end = previous_token == _SQL_TOKEN_CLOSE_PAREN or previous_text[0] in "'\"`0123456789${]"
        if can_end:
            return "FORMAT"
    return None


def _block_counts(block: Any) -> tuple[ByteArraySource | None, int, int]:
    source = ByteArraySource(bytes(memoryview(block)[:_BLOCK_COUNT_PREFIX_SIZE]))
    source.pos = _BLOCK_INFO_SIZE
    column_count = source.read_leb128()
    row_count = source.read_leb128()
    header = None
    if not row_count and column_count:
        header = ByteArraySource(bytes(block))
        header.pos = source.pos
    return header, column_count, row_count


def _float_text(value: float, single: bool) -> str:
    if value == 0:
        return "-0" if copysign(1.0, value) < 0 else "0"
    if not isfinite(value):
        return str(value)
    text = repr(value)
    if single:
        packed = struct.pack("<f", value)
        for digits in range(1, 10):
            text = format(value, f".{digits}g")
            with suppress(OverflowError):
                if struct.pack("<f", float(text)) == packed:
                    break
            if digits == 8:
                with localcontext(Context(prec=10)):
                    nearest = Decimal(text)
                    step = Decimal(1).scaleb(nearest.adjusted() - 7)
                    neighbors = (nearest - step, nearest + step)
                for neighbor in neighbors:
                    with suppress(OverflowError):
                        if struct.pack("<f", float(neighbor)) == packed:
                            return _format_float_decimal(neighbor)
    return _format_float_decimal(Decimal(text))


def _decimal_text(value: Decimal) -> str:
    fixed = format(value, "f")
    return fixed.rstrip("0").rstrip(".") if "." in fixed else fixed


def _format_float_decimal(decimal: Decimal) -> str:
    if -6 <= decimal.adjusted() < 21:
        return _decimal_text(decimal)
    coefficient, exponent = format(decimal, "e").split("e")
    if "." in coefficient:
        coefficient = coefficient.rstrip("0").rstrip(".")
    return f"{coefficient}e{int(exponent)}"


def _json_text(value: Any, kind: ClickHouseType | dict[str, Any] | None = None) -> str:
    if isinstance(value, TypedVariant):
        return _json_text(value.value, get_from_name(value.type_name))
    if isinstance(kind, SimpleAggregateFunction):
        kind = kind.element_type
    if isinstance(value, dict):
        fields: dict[str, Any] = {}
        if isinstance(kind, JSON):
            for path, path_type in zip(kind.typed_paths, kind.typed_types):
                _nest_value(fields, path, path_type)
        elif isinstance(kind, dict):
            fields = kind
        sorted_fields = sorted(value.items(), key=lambda pair: f"{pair[0]}." if isinstance(pair[1], dict) else pair[0])
        return "{" + ",".join(f"{_json_text(key)}:{_json_text(item, fields.get(key))}" for key, item in sorted_fields) + "}"
    if isinstance(value, (list, tuple)):
        if isinstance(kind, Array):
            return "[" + ",".join(_json_text(item, kind.element_type) for item in value) + "]"
        if isinstance(kind, Map):
            pairs = (f"{_json_text(key)}:{_json_text(item, kind.value_type)}" for key, item in value)
            return "{" + ",".join(pairs) + "}"
        if isinstance(kind, Tuple):
            items = (_json_text(item, item_type) for item, item_type in zip(value, kind.element_types))
            if kind.element_names:
                return "{" + ",".join(f"{_json_text(key)}:{item}" for key, item in zip(kind.element_names, items)) + "}"
            return "[" + ",".join(items) + "]"
        return "[" + ",".join(map(_json_text, value)) + "]"
    if isinstance(value, float):
        return _float_text(value, isinstance(kind, (Float32, BFloat16))) if isfinite(value) else "null"
    if isinstance(value, Decimal):
        return _decimal_text(value)
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, bytes):
        value = value.decode(errors="replace")
    elif isinstance(value, datetime):
        value = str(value.replace(tzinfo=None))
    elif not isinstance(value, str):
        value = str(value)
    return '"' + value.translate(_JSON_ESCAPES) + '"'


def _tsv_cell(value: Any, column_type: ClickHouseType, *, nested: bool = False) -> bytes:
    if value is None:
        return b"NULL" if nested else b"\\N"
    if isinstance(value, bool):
        return b"true" if value else b"false"
    if isinstance(column_type, SimpleAggregateFunction):
        return _tsv_cell(value, column_type.element_type, nested=nested)
    if isinstance(value, TypedVariant):
        return _tsv_cell(value.value, get_from_name(value.type_name), nested=nested)
    if isinstance(column_type, Nested):
        names = column_type.element_names
        value = [tuple(row[name] for name in names) for row in value]
        column_type = column_type.tuple_array
    elif isinstance(column_type, geometric.Point):
        column_type = geometric.POINT_DATA_TYPE
    elif isinstance(column_type, geometric.Ring):
        column_type = geometric.RING_DATA_TYPE
    elif isinstance(column_type, geometric.Polygon):
        column_type = geometric.POLYGON_DATA_TYPE
    elif isinstance(column_type, geometric.MultiPolygon):
        column_type = geometric.MULTI_POLYGON_DATA_TYPE
    if isinstance(column_type, Array):
        return b"[" + b",".join(_tsv_cell(item, column_type.element_type, nested=True) for item in value) + b"]"
    if isinstance(column_type, Tuple):
        return b"(" + b",".join(_tsv_cell(item, kind, nested=True) for item, kind in zip(value, column_type.element_types)) + b")"
    if isinstance(column_type, Map):
        pairs = (
            _tsv_cell(key, column_type.key_type, nested=True) + b":" + _tsv_cell(item, column_type.value_type, nested=True)
            for key, item in value
        )
        return b"{" + b",".join(pairs) + b"}"
    if isinstance(value, float):
        return _float_text(value, isinstance(column_type, (Float32, BFloat16))).encode()
    if isinstance(value, Decimal):
        return _decimal_text(value).encode()
    if isinstance(value, int):
        return str(value).encode()
    if isinstance(value, datetime):
        value = value.replace(tzinfo=None)
    if isinstance(column_type, JSON):
        text = _json_text(value, column_type).encode()
    else:
        text = value if isinstance(value, bytes) else str(value).encode()
    for raw, escaped in _TSV_ESCAPES:
        text = text.replace(raw, escaped)
    return b"'" + text + b"'" if nested else text


def command_context(bind_params: dict[str, str], *, geometry_collection: bool = False) -> QueryContext:
    context = QueryContext(
        use_none=True,
        query_formats={
            "String": "bytes",
            "FixedString": "bytes",
            "Tuple": "tuple",
            "Map": "pairs",
            "Variant": "typed",
            "Geometry": "typed",
        },
    )
    context.bind_params = bind_params
    # TcpConnection.feed still uses clickhouse-connect-core's block parser, so this only prepares Python decoding.
    context._has_geometry_collection = geometry_collection
    return context


def render_command(result: QueryResult) -> bytes:
    return b"".join(
        b"\t".join(_tsv_cell(value, kind) for value, kind in zip(row, result.column_types)) + b"\n" for row in result.result_rows
    )


def engine_factory() -> Callable[..., Any]:
    core = _ch_core_module()
    if core is None or getattr(core, "TCP_API_VERSION", None) != 1 or not _core_supports_tcp_blocks(core):
        raise ImportError('The TCP interface requires clickhouse-connect-core 0.3.0 or later. Run pip install "clickhouse-connect[tcp]".')
    return partial(core.TcpConnection, owned_blocks=True)


def negotiate_tcp_compression(compress: bool | str | None) -> tuple[bool, str | None, bool]:
    """Resolve compression to (enabled, response method, explicit method)."""
    if compress in ("lz4", "zstd"):
        return True, compress.upper(), True
    if coerce_bool(compress):
        return True, "ZSTD", False
    if not compress or compress in ("False", "false", "0"):
        return False, None, False
    raise ProgrammingError(f"Unsupported TCP compression method {compress!r}. Supported methods: lz4, zstd")


def tcp_response_method_override(client: Client, response_method: str | None, logger: logging.Logger, *, explicit: bool) -> str | None:
    name = _NETWORK_COMPRESSION_METHOD
    setting = client.server_settings.get(name)
    if response_method and name not in (client._initial_settings or {}) and (setting is None or setting.value.upper() != response_method):
        if client._setting_status(name).is_writable:
            return response_method
        logger.log(
            logging.WARNING if explicit else logging.DEBUG,
            "Cannot select %s for TCP responses. The server controls network_compression_method.",
            response_method,
        )
    return None


def is_compression_setting_rejection(error: DatabaseError) -> bool:
    return type(error) is DatabaseError and error.code in (164, 452)  # READONLY, SETTING_CONSTRAINT_VIOLATION


def socket_read_state(data: bytes | None) -> Literal["dead", "alive", "pending"]:
    """Classify a nonblocking read. None means it would block."""
    if data is None:
        return "alive"
    return "pending" if data else "dead"


def validate_client_setting(key: str, value: str) -> None:
    if key == "role":
        raise _unsupported("the role setting")
    if key.startswith("param_"):
        raise ProgrammingError(f"{key} is a query parameter and cannot be sent as a client setting")
    if key == _BINARY_TYPE_SETTING and value.lower() not in ("0", "false"):
        raise ProgrammingError(f'{_BINARY_TYPE_SETTING} accepts only "0"')


def response_timezone(conn: ConnectionState, settings: list[_WireSetting]) -> str | None:
    session_timezone = next((value for name, value, _ in settings if name == "session_timezone"), conn.session_timezone)
    return session_timezone or conn.timezone


def client_hello(
    client_name: str | None,
    username: str,
    password: str,
    quota_key: str,
    *,
    compression: bool,
    mode: Literal["sync", "async"] = "sync",
) -> dict[str, str | int]:
    major, minor, *_ = common.version().split(".")
    hello: dict[str, str | int] = {
        "client_name": common.build_client_name(client_name, mode=mode, protocol="tcp"),
        "user": username,
        "password": password,
        "database": "",
        "quota_key": quota_key,
        "compression": compression,
        "client_version_major": int(major),
        "client_version_minor": int(minor),
        "client_hostname": socket.gethostname(),
    }
    if common.get_setting("send_os_user"):
        with suppress(OSError, KeyError):
            hello["os_user"] = getpass.getuser()
    return hello


def create_engine(factory: Callable[..., Any], hello: dict[str, str | int]) -> Any:
    try:
        return factory(**hello)
    except ValueError as ex:
        raise ProgrammingError(str(ex)) from ex


def apply_server_hello(conn: ConnectionState, payload: Mapping[str, Any]) -> None:
    revision = conn.engine.revision
    if revision != _PROTOCOL_REVISION:
        raise OperationalError(f"The TCP interface requires protocol revision {_PROTOCOL_REVISION}, got {revision}")
    conn.revision = revision
    conn.timezone = payload["timezone"] or None


def reusable_after_exception(conn: ConnectionState, parameters: list[tuple[str, str]] | None, builtin_settings: frozenset[str]) -> bool:
    if not conn.engine.reusable:
        return False
    if not parameters or not any(name in builtin_settings for name, _ in parameters):
        return True
    # Before 26.7, parsing a parameter as a setting can leave the terminator unread.
    hello = conn.engine.server_hello
    return (hello["version_major"], hello["version_minor"]) >= (26, 7)


def server_error(payload: Any, show_clickhouse_errors: ShowClickHouseErrors, *, streaming: bool = False) -> DatabaseError:
    code, _, message, *_ = payload
    cls = StreamFailureError if streaming else DatabaseError
    message = format_stream_error(message, show_clickhouse_errors)
    if show_clickhouse_errors:
        message = common.format_error(f"Code: {code}. {message}")
    return cls(message, code=code)


def check_feed_error(error: BaseException | None) -> None:
    if error is None:
        return
    if isinstance(error, NotImplementedError):
        raise NotSupportedError(str(error)) from error
    if isinstance(error, ValueError):
        raise DataError(str(error)) from error
    if isinstance(error, (EOFError, RuntimeError)):
        raise OperationalError(str(error)) from error
    raise error


def fold_event(kind: str, payload: Any, exchange: _Exchange, *, insert_text: bool) -> _DataBlock | None:
    if kind == "Data":
        header, column_count, row_count = _block_counts(payload)
        if row_count:
            exchange.data_seen = True
        return payload, header, column_count, row_count
    if kind == "Progress":
        for key, increment in zip(_PROGRESS_KEYS, payload):
            exchange.summary[key] = str(int(exchange.summary.get(key, "0")) + increment)
    elif kind == "InsertSchema" and insert_text:
        raise ProgrammingError("The INSERT statement requires data. Supply data through insert().")
    return None


def client_set_statement(settings: Mapping[str, str]) -> str:
    assignments = ", ".join(f"{_format_identifier(key)} = {format_str(value)}" for key, value in settings.items())
    return f"SET {assignments}"


def select_database_target(database: str | None, fallback: _UseTarget | None) -> _UseTarget | None:
    return _UseTarget(_format_identifier(database)) if database else fallback


def request_defaults(
    settings: Mapping[str, str], runtime: QueryRuntime, client_settings: Mapping[str, str]
) -> tuple[str | None, str, str | None]:
    database = settings.get("database")
    if database is None:
        database = runtime.database or client_settings.get("database")
    query_id = settings.get("query_id", client_settings.get("query_id", ""))
    readonly = client_settings.get("readonly")
    return database, query_id, readonly


def request_settings(
    settings: Mapping[str, str], database: str | None, query_id: str, readonly: str | None, builtin_settings: frozenset[str]
) -> tuple[str | None, str, list[_WireSetting]]:
    if "role" in settings:
        raise _unsupported("the role setting")
    if "quota_key" in settings:
        raise _unsupported("a per-call quota_key setting")
    if readonly is not None and "readonly" not in settings:
        settings = {"readonly": readonly, **settings}
    if _setting_text(settings.get(_BINARY_TYPE_SETTING, "")).lower() == "false":
        settings = {**settings, _BINARY_TYPE_SETTING: "0"}
    wire: list[_WireSetting] = [
        (key, _setting_text(value), "important" if key in builtin_settings else "custom")
        for key, value in settings.items()
        if key not in TCP_TRANSPORT_SETTINGS
    ]
    return _setting_text(database) if database is not None else None, _setting_text(query_id) or str(uuid4()), wire


def queue_query(send_request: Callable[..., None], *args: Any) -> None:
    try:
        send_request(*args)
    except ValueError as ex:
        raise ProgrammingError(str(ex)) from ex
    except (EOFError, RuntimeError) as ex:
        raise OperationalError(str(ex)) from ex


def can_retry(runtime: QueryRuntime, exchange: _Exchange, *, insert_text: bool, sent: bool, attempt: int, retries: int) -> bool:
    return not insert_text and runtime.retryable and not (sent and exchange.response_started) and attempt < retries


def read_columns(header: ByteArraySource, column_count: int) -> list[dict[str, Any]]:
    columns: list[dict[str, Any]] = []
    for _ in range(column_count):
        columns.append({"name": header.read_leb128_str(), "type": header.read_leb128_str()})
        header.read_byte()
    return columns
