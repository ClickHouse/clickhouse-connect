"""Synchronous, uncompressed ClickHouse native TCP transport."""

from __future__ import annotations

import getpass
import logging
import socket
import ssl
import struct
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Context, Decimal, localcontext
from math import copysign, isfinite
from threading import Condition, RLock
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4
from weakref import finalize
from zoneinfo import ZoneInfoNotFoundError

from clickhouse_connect import common
from clickhouse_connect.datatypes import geometric
from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.container import Array, Map, Nested, Tuple
from clickhouse_connect.datatypes.dynamic import JSON, TypedVariant, _nest_value
from clickhouse_connect.datatypes.numeric import BFloat16, Float32
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.datatypes.special import SimpleAggregateFunction
from clickhouse_connect.driver import tzutil
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution, QueryRuntime
from clickhouse_connect.driver.binding import (
    _SQL_TOKEN_CLOSE_PAREN,
    _SQL_TOKEN_OPEN_PAREN,
    _SQL_TOKEN_OTHER,
    _SQL_TOKEN_SEMICOLON,
    _SQL_TOKEN_TRIVIA,
    _SQL_TOKEN_WORD,
    _format_identifier,
    _heredoc_start_re,
    _next_sql_token,
    _query_is_insert,
    external_bind_re,
    format_str,
)
from clickhouse_connect.driver.bytesource import ByteArraySource
from clickhouse_connect.driver.common import ShowClickHouseErrors
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.exceptions import (
    DatabaseError,
    DataError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    StreamFailureError,
)
from clickhouse_connect.driver.httputil import _socket_options
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.rustcodec import _ch_core_module
from clickhouse_connect.driver.transform import NativeTransform, format_stream_error

if TYPE_CHECKING:
    import io

    from clickhouse_connect.driver._backend.contracts import SyncBackend
    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext

logger = logging.getLogger(__name__)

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
_READ_SIZE = 64 * 1024
_BINARY_TYPE_SETTING = "output_format_native_encode_types_in_binary_format"
_DataBlock = tuple[bytes, ByteArraySource, int, int]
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
class _Connection:
    sock: socket.socket
    engine: Any
    database: _UseTarget | None
    revision: int = 0
    timezone: str | None = None
    default_database: _UseTarget | None = None
    session_timezone: str | None = None
    pending_settings: dict[str, str] = field(default_factory=dict)
    quota_key: str = ""
    _lock: RLock = field(default_factory=RLock)
    _in_io: bool = False
    _closing: bool = False

    @contextmanager
    def socket_io(self) -> Iterator[socket.socket]:
        with self._lock:
            if self._closing:
                raise OSError("The TCP socket was closed")
            self._in_io = True
        try:
            yield self.sock
        finally:
            with self._lock:
                self._in_io = False
                if self._closing:
                    with suppress(OSError):
                        self.sock.close()

    def close(self) -> None:
        with self._lock:
            if self._closing:
                return
            self._closing = True
            with suppress(OSError):
                if isinstance(self.sock, ssl.SSLSocket):
                    # Wake blocked I/O without clearing the TLS state.
                    socket.socket.shutdown(self.sock, socket.SHUT_RDWR)
                else:
                    self.sock.shutdown(socket.SHUT_RDWR)
            # Keep the descriptor open until the blocked socket call wakes.
            if not self._in_io:
                with suppress(OSError):
                    self.sock.close()


@dataclass(eq=False)
class _Exchange:
    streaming: bool = False
    completed: bool = False
    response_started: bool = False
    data_seen: bool = False
    summary: dict[str, str] = field(default_factory=dict)


class _TcpSource:
    def __init__(self, gen: Iterator[bytes]):
        self.gen = gen

    def close(self) -> None:
        self.gen = iter(())


class _TcpStreamSource(_TcpSource):
    def __init__(self, backend: TcpSyncBackend, exchange: _Exchange, gen: Iterator[bytes]):
        super().__init__(gen)
        self._release = finalize(self, backend._release, exchange)

    def close(self) -> None:
        self._release()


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
    while start < len(sql):
        token, end = _next_sql_token(sql, start, {})
        if token != _SQL_TOKEN_TRIVIA:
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
    heredoc_ends = {match.group(1): match.start() for match in _heredoc_start_re.finditer(sql)} if "$" in sql else {}
    while start < len(sql):
        token, end = _next_sql_token(sql, start, heredoc_ends)
        if token == _SQL_TOKEN_SEMICOLON:
            break
        if token == _SQL_TOKEN_OPEN_PAREN:
            depth += 1
        elif token == _SQL_TOKEN_CLOSE_PAREN:
            depth -= 1
        if token != _SQL_TOKEN_TRIVIA and depth == 0:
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
            and following[1][0] == _SQL_TOKEN_OTHER
            and following[1][1][0] in "'$"
        ):
            return "INTO OUTFILE"
        if word != "FORMAT" or not check_format or not index or not following:
            continue
        next_token, next_text = following[0]
        if next_token != _SQL_TOKEN_WORD and not (next_token == _SQL_TOKEN_OTHER and next_text[0] in '"`'):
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


def _block_counts(block: bytes) -> tuple[ByteArraySource, int, int]:
    source = ByteArraySource(block)
    source.pos = _BLOCK_INFO_SIZE
    return source, source.read_leb128(), source.read_leb128()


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


class TcpSyncBackend:
    capabilities = Capabilities()
    show_clickhouse_errors: ShowClickHouseErrors = True

    def __init__(
        self,
        *,
        host: str,
        port: int,
        username: str,
        password: str,
        connect_timeout: float,
        send_receive_timeout: float,
        client_name: str | None,
        quota_key: str,
        ssl_context: ssl.SSLContext | None = None,
        server_host_name: str | None = None,
    ) -> None:
        core = _ch_core_module()
        if core is None or getattr(core, "TCP_API_VERSION", None) != 1:
            raise ImportError(
                'The TCP interface requires clickhouse-connect-core 0.3.0 or later. Run pip install "clickhouse-connect[tcp]".'
            )
        self._engine = core.TcpConnection
        self._address = (host, port)
        self._ssl_context = ssl_context
        self._server_host_name = server_host_name or host
        self._connect_timeout = connect_timeout
        self._io_timeout = send_receive_timeout
        major, minor, *_ = common.version().split(".")
        self._hello = {
            "client_name": common.build_client_name(client_name),
            "user": username,
            "password": password,
            "database": "",
            "quota_key": quota_key,
            "client_version_major": int(major),
            "client_version_minor": int(minor),
            "client_hostname": socket.gethostname(),
        }
        if common.get_setting("send_os_user"):
            with suppress(OSError, KeyError):
                self._hello["os_user"] = getpass.getuser()
        self._state = Condition()
        self._active: _Exchange | None = None
        self._connection: _Connection | None = None
        self._settings: dict[str, str] = {}
        self._session_database: _UseTarget | None = None

    def _acquire(self) -> _Exchange:
        with self._state:
            while self._active is not None:
                if self._active.streaming:
                    raise ProgrammingError("A TCP query result is still open. Consume or close it before starting another operation.")
                self._state.wait()
            exchange = _Exchange()
            self._active = exchange
            return exchange

    def _check_active(self, exchange: _Exchange) -> None:
        if self._active is not exchange:
            raise OperationalError("The TCP connection was closed")

    def _release(self, exchange: _Exchange) -> None:
        conn = None
        with self._state:
            if self._active is not exchange:
                return
            if not exchange.completed:
                conn, self._connection = self._connection, None
            self._active = None
            self._state.notify_all()
        if conn is not None:
            logger.debug("Closing TCP connection after an incomplete exchange")
            conn.close()

    def _discard(self, exchange: _Exchange) -> None:
        with self._state:
            self._check_active(exchange)
            conn, self._connection = self._connection, None
        if conn is not None:
            conn.close()

    def _open_socket(self, timeout: float) -> socket.socket:
        sock = socket.create_connection(self._address, timeout=timeout)
        try:
            for level, opt, value in _socket_options():
                sock.setsockopt(level, opt, value)
            if self._ssl_context is not None:
                return self._ssl_context.wrap_socket(sock, server_hostname=self._server_host_name)
            return sock
        except BaseException:
            sock.close()
            raise

    @staticmethod
    def _send(conn: _Connection) -> None:
        try:
            output = conn.engine.take_output()
        except (EOFError, RuntimeError) as ex:
            raise OperationalError(str(ex)) from ex
        if output:
            try:
                with conn.socket_io() as sock:
                    sock.sendall(output)
            except TimeoutError as ex:
                raise OperationalError(f"TCP write timed out: {ex}") from ex
            except ssl.SSLEOFError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS write failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex

    def _server_error(self, payload: Any, *, streaming: bool = False) -> DatabaseError:
        code, _, message, *_ = payload
        cls = StreamFailureError if streaming else DatabaseError
        message = format_stream_error(message, self.show_clickhouse_errors)
        if self.show_clickhouse_errors:
            message = common.format_error(f"Code: {code}. {message}")
        return cls(message, code=code)

    @staticmethod
    def _check_feed_error(error: BaseException | None) -> None:
        if error is None:
            return
        if isinstance(error, NotImplementedError):
            raise NotSupportedError(str(error)) from error
        if isinstance(error, ValueError):
            raise DataError(str(error)) from error
        if isinstance(error, (EOFError, RuntimeError)):
            raise OperationalError(str(error)) from error
        raise error

    def _read_packets(self, exchange: _Exchange, conn: _Connection) -> Iterator[tuple[str, Any]]:
        while True:
            try:
                with conn.socket_io() as sock:
                    data = sock.recv(_READ_SIZE)
            except TimeoutError as ex:
                raise OperationalError(f"TCP read timed out: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS read failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP read failed: {ex}") from ex
            try:
                if data:
                    exchange.response_started = True
                    events, error = conn.engine.feed(data)
                else:
                    events, error = conn.engine.finish()
            except (EOFError, RuntimeError) as ex:
                raise OperationalError(str(ex)) from ex
            if not data and not exchange.response_started and isinstance(error, EOFError):
                raise _TransportError("The TCP connection closed before a response") from error
            # A terminal packet and a parse error can arrive in the same read.
            terminal = None
            for kind, payload in events:
                if kind in ("EndOfStream", "Pong", "ServerHello"):
                    terminal = (kind, payload)
                else:
                    if kind == "Exception":
                        self._check_feed_error(error)
                    yield kind, payload
            self._check_feed_error(error)
            if terminal is not None:
                yield terminal

    def _probe(self, conn: _Connection, timeout: float) -> bool:
        try:
            with conn.socket_io() as sock:
                sock.setblocking(False)
                try:
                    data = sock.recv(_READ_SIZE)
                finally:
                    sock.settimeout(timeout)
        except (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError):
            return True
        except OSError:
            return False
        if data:
            try:
                events, _ = conn.engine.feed(data)
            except (EOFError, RuntimeError) as ex:
                raise OperationalError(str(ex)) from ex
            for kind, payload in events:
                if kind == "Exception":
                    raise self._server_error(payload)
        return False

    def _ensure_connection(self, exchange: _Exchange, timeout: float | None = None) -> _Connection:
        io_timeout = self._io_timeout if timeout is None else timeout
        with self._state:
            self._check_active(exchange)
            conn = self._connection
        if conn is not None and conn.quota_key != self._hello["quota_key"]:
            self._discard(exchange)
            conn = None
        if conn is not None:
            if self._probe(conn, io_timeout):
                exchange.completed = True
                self._apply_client_settings(exchange, conn)
                return conn
            logger.warning("TCP connection closed or failed during the liveness check")
            self._discard(exchange)
        hello = dict(self._hello)
        try:
            engine = self._engine(**hello)
        except ValueError as ex:
            raise ProgrammingError(str(ex)) from ex
        connect_timeout = self._connect_timeout if timeout is None else min(self._connect_timeout, timeout)
        try:
            sock = self._open_socket(connect_timeout)
        except TimeoutError as ex:
            raise OperationalError(f"TCP connect timed out: {ex}") from ex
        except ssl.SSLEOFError as ex:
            raise _TransportError(f"TCP connect failed: {ex}") from ex
        except ssl.SSLError as ex:
            raise OperationalError(f"TCP TLS handshake failed: {ex}") from ex
        except OSError as ex:
            raise _TransportError(f"TCP connect failed: {ex}") from ex
        conn = _Connection(sock, engine, None, quota_key=str(hello["quota_key"]))
        try:
            with self._state:
                self._check_active(exchange)
                conn.pending_settings = {key: value for key, value in self._settings.items() if key not in _CLIENT_SET_EXCLUSIONS}
                self._connection = conn
            sock.settimeout(connect_timeout)
            self._send(conn)
            for kind, payload in self._read_packets(exchange, conn):
                if kind == "Exception":
                    raise self._server_error(payload)
                if kind == "ServerHello":
                    revision = engine.revision
                    if revision != _PROTOCOL_REVISION:
                        raise OperationalError(f"The TCP interface requires protocol revision {_PROTOCOL_REVISION}, got {revision}")
                    conn.revision = revision
                    conn.timezone = payload["timezone"] or None
                    break
            self._send(conn)
            with conn.socket_io() as active_socket:
                active_socket.settimeout(io_timeout)
            exchange.completed = bool(conn.engine.reusable)
            self._apply_client_settings(exchange, conn)
            return conn
        except OSError as ex:
            conn.close()
            raise _TransportError(f"TCP socket setup failed: {ex}") from ex
        except BaseException:
            conn.close()
            raise

    def connect(self) -> int:
        exchange = self._acquire()
        try:
            return self._ensure_connection(exchange).revision
        except _TransportError as ex:
            raise OperationalError(str(ex)) from ex.__cause__
        finally:
            self._release(exchange)

    def _events(
        self, exchange: _Exchange, conn: _Connection, *, insert_text: bool = False, use_target: _UseTarget | None = None
    ) -> Iterator[_DataBlock]:
        for kind, payload in self._read_packets(exchange, conn):
            if kind == "Data":
                header, column_count, row_count = _block_counts(payload)
                if row_count:
                    exchange.data_seen = True
                yield payload, header, column_count, row_count
            elif kind == "Progress":
                for key, increment in zip(_PROGRESS_KEYS, payload):
                    exchange.summary[key] = str(int(exchange.summary.get(key, "0")) + increment)
            elif kind == "InsertSchema" and insert_text:
                raise ProgrammingError("The INSERT statement requires data. Supply data through insert().")
            elif kind == "Exception":
                with self._state:
                    exchange.completed = bool(conn.engine.reusable)
                raise self._server_error(payload, streaming=exchange.data_seen and exchange.streaming)
            elif kind == "EndOfStream":
                with self._state:
                    if use_target is not None:
                        self._check_active(exchange)
                        conn.database = self._session_database = use_target
                    exchange.completed = bool(conn.engine.reusable)
                return

    def _apply_client_settings(self, exchange: _Exchange, conn: _Connection) -> None:
        with self._state:
            self._check_active(exchange)
            if not conn.pending_settings:
                return
            exchange.completed = False
            settings, conn.pending_settings = conn.pending_settings, {}
        try:
            if conn.default_database is None and conn.database is None:
                self._learn_default_database(exchange, conn)
            assignments = ", ".join(f"{_format_identifier(key)} = {format_str(value)}" for key, value in settings.items())
            self._queue_query(conn.engine.query, f"SET {assignments}")
            exchange.completed = exchange.response_started = False
            self._send(conn)
            for _ in self._events(exchange, conn):
                pass
        except BaseException:
            exchange.completed = False
            raise
        if "session_timezone" in settings:
            conn.session_timezone = settings["session_timezone"]

    def _select_database(self, exchange: _Exchange, conn: _Connection, database: str | None) -> None:
        with self._state:
            self._check_active(exchange)
            fallback = self._session_database
        target = _UseTarget(_format_identifier(database)) if database else fallback
        if target is not None and conn.default_database is None and conn.database is None:
            self._learn_default_database(exchange, conn)
        if target is None:
            target = conn.default_database
        if target is None or conn.database == target:
            return
        try:
            self._use_database(exchange, conn, target)
        except DatabaseError as ex:
            if target == fallback and type(ex) is DatabaseError:
                with self._state:
                    if self._active is exchange:
                        self._session_database = None
                name = target.parameter[1] if target.parameter else target.identifier
                logger.warning("Lost TCP session database %s", name)
            raise

    def _use_database(self, exchange: _Exchange, conn: _Connection, target: _UseTarget) -> None:
        parameters = [target.parameter] if target.parameter is not None else None
        self._queue_query(conn.engine.query, f"USE {target.identifier}", "", None, parameters)
        exchange.completed = exchange.response_started = False
        self._send(conn)
        for _ in self._events(exchange, conn):
            pass
        conn.database = target

    def _learn_default_database(self, exchange: _Exchange, conn: _Connection) -> None:
        self._queue_query(conn.engine.query, "SELECT currentDatabase()")
        exchange.completed = exchange.response_started = False
        self._send(conn)
        blocks = (block for block, _, _, row_count in self._events(exchange, conn) if row_count)
        context = QueryContext(query_formats={"String": "native"})
        context.block_info = True
        context.protocol_revision = conn.revision
        source = RespBuffCls(_TcpSource(blocks))
        result = cast(QueryResult, NativeTransform.parse_response(source, context))
        row = result.first_row
        exchange.data_seen = False
        if not row or not row[0]:
            raise OperationalError("TCP server did not report the default database")
        conn.default_database = conn.database = _UseTarget(_format_identifier(row[0]))

    def _request_settings(self, runtime: QueryRuntime) -> tuple[str | None, str, list[tuple[str, str]]]:
        settings = runtime.settings
        with self._state:
            database: str | None = settings.get("database")
            if database is None:
                database = runtime.database or self._settings.get("database")
            query_id = settings.get("query_id", self._settings.get("query_id", ""))
            readonly = self._settings.get("readonly")
        if "role" in settings:
            raise _unsupported("the role setting")
        if "quota_key" in settings:
            raise _unsupported("a per-call quota_key setting")
        if readonly is not None and "readonly" not in settings:
            settings = {"readonly": readonly, **settings}
        if _setting_text(settings.get(_BINARY_TYPE_SETTING, "")).lower() == "false":
            settings = {**settings, _BINARY_TYPE_SETTING: "0"}
        wire = [(key, _setting_text(value)) for key, value in settings.items() if key not in TCP_TRANSPORT_SETTINGS]
        return _setting_text(database) if database is not None else None, _setting_text(query_id) or str(uuid4()), wire

    @staticmethod
    def _queue_query(send_request: Callable[..., None], *args: Any) -> None:
        try:
            send_request(*args)
        except ValueError as ex:
            raise ProgrammingError(str(ex)) from ex
        except (EOFError, RuntimeError) as ex:
            raise OperationalError(str(ex)) from ex

    def _start_query(
        self,
        exchange: _Exchange,
        sql: str,
        runtime: QueryRuntime,
        database: str | None,
        query_id: str,
        settings: list[tuple[str, str]],
        parameters: list[tuple[str, str]],
        use_target: _UseTarget | None,
    ) -> tuple[_Connection, Iterator[_DataBlock], _DataBlock | None]:
        insert_text = _query_is_insert(sql)
        retries = max(0, runtime.retries)
        for attempt in range(retries + 1):
            sent = False
            try:
                exchange.response_started = False
                conn = self._ensure_connection(exchange)
                self._select_database(exchange, conn, database)
                send_request = conn.engine.insert if insert_text else conn.engine.query
                self._queue_query(send_request, sql, query_id, settings, parameters)
                exchange.completed = exchange.response_started = exchange.data_seen = False
                exchange.summary.clear()
                exchange.summary["query_id"] = query_id
                sent = True
                self._send(conn)
                blocks = self._events(exchange, conn, insert_text=insert_text, use_target=use_target)
                first = next(blocks, None)
                return conn, blocks, first
            except _TransportError as ex:
                if insert_text or not runtime.retryable or (sent and exchange.response_started) or attempt >= retries:
                    raise OperationalError(str(ex)) from ex.__cause__
                self._discard(exchange)
        raise AssertionError("unreachable")

    def _query(
        self,
        context: QueryContext,
        runtime: QueryRuntime,
        sql: str | bytes,
    ) -> QueryExecution:
        sql = _sql_text(sql)
        database, query_id, settings = self._request_settings(runtime)
        parameters = [(key.removeprefix("param_"), value) for key, value in context.bind_params.items()]
        use_target = _use_target(sql, parameters)
        exchange = self._acquire()
        transferred = False
        try:
            conn, blocks, first = self._start_query(exchange, sql, runtime, database, query_id, settings, parameters, use_target)
            context.block_info = True
            context.protocol_revision = conn.revision
            context.show_clickhouse_errors = self.show_clickhouse_errors
            timezone = dict(settings).get("session_timezone", conn.session_timezone) or conn.timezone
            columns: list[dict[str, Any]] | None = None
            while first is not None:
                _, header, column_count, row_count = first
                if row_count:
                    break
                if column_count and columns is None:
                    columns = []
                    for _ in range(column_count):
                        columns.append({"name": header.read_leb128_str(), "type": header.read_leb128_str()})
                        header.read_byte()
                first = next(blocks, None)
            if first is None:
                return QueryExecution(columns=columns or [], summary=exchange.summary, response_tz_name=timezone)

            streaming = context.streaming
            first_block = first[0]

            def data_blocks() -> Iterator[bytes]:
                try:
                    self._check_active(exchange)
                    yield first_block
                    for block, _, _, row_count in blocks:
                        self._check_active(exchange)
                        if row_count:
                            yield block
                    self._check_active(exchange)
                except _TransportError as ex:
                    self._release(exchange)
                    raise OperationalError(str(ex)) from ex.__cause__
                except BaseException:
                    self._release(exchange)
                    raise
                if not streaming:
                    self._release(exchange)

            if streaming:
                with self._state:
                    self._check_active(exchange)
                    exchange.streaming = True
                    self._state.notify_all()
            source = _TcpStreamSource(self, exchange, data_blocks())
            transferred = True
            return QueryExecution(source=source, summary=exchange.summary, response_tz_name=timezone)
        except _TransportError as ex:
            raise OperationalError(str(ex)) from ex.__cause__
        finally:
            if not transferred:
                self._release(exchange)

    def execute_query(self, context: QueryContext, runtime: QueryRuntime, prepped_query: str | bytes) -> QueryExecution:
        if context.external_data is not None:
            raise _unsupported("external data")
        return self._query(context, runtime, prepped_query)

    def execute_command(
        self,
        bound_cmd: str | bytes,
        bind_params: dict[str, str],
        data: str | bytes | None,
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> CommandExecution:
        if external_data is not None:
            raise _unsupported("external data")
        if data is not None:
            raise _unsupported("command body data")
        sql = _sql_text(bound_cmd)
        if not _query_is_insert(sql):
            clause = _output_clause(sql)
            if clause is not None:
                raise _unsupported(f"{clause} in command()")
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
        result = self._query(context, runtime, sql)
        if result.source is None:
            return CommandExecution(b"", result.summary, "TabSeparated" if result.columns else None)
        try:
            if result.response_tz_name:
                with suppress(ZoneInfoNotFoundError):
                    context.query_tz = tzutil.resolve_zone(result.response_tz_name)
            query_result = cast(QueryResult, NativeTransform.parse_response(RespBuffCls(result.source), context))
            body = b"".join(
                b"\t".join(_tsv_cell(value, kind) for value, kind in zip(row, query_result.column_types)) + b"\n"
                for row in query_result.result_rows
            )
            return CommandExecution(body, result.summary, "TabSeparated")
        finally:
            result.source.close()

    def execute_data_insert(
        self, context: InsertContext, runtime: QueryRuntime, body: Any, retry_body: Callable[[], Any]
    ) -> dict[str, Any]:
        raise _unsupported("native block inserts")

    def execute_raw_insert(
        self,
        table: str | None,
        column_names: Sequence[str] | None,
        insert_block: Any,
        fmt: str,
        compression: str | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> dict[str, Any]:
        raise _unsupported("raw inserts")

    def execute_raw_query(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> bytes:
        raise _unsupported("raw queries")

    def execute_raw_stream(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> io.IOBase:
        raise _unsupported("raw streams")

    def set_client_setting(self, key: str, value: str) -> None:
        if key == "role":
            raise _unsupported("the role setting")
        if key.startswith("param_"):
            raise ProgrammingError(f"{key} is a query parameter and cannot be sent as a client setting")
        if key == _BINARY_TYPE_SETTING and value.lower() not in ("0", "false"):
            raise ProgrammingError(f'{_BINARY_TYPE_SETTING} accepts only "0"')
        with self._state:
            self._settings[key] = value
            if key == "quota_key":
                self._hello["quota_key"] = value
            if self._connection is not None and key not in _CLIENT_SET_EXCLUSIONS:
                self._connection.pending_settings[key] = value

    def get_client_setting(self, key: str) -> str | None:
        with self._state:
            return self._settings.get(key)

    def ping(self, timeout: float | None = None) -> bool:
        if timeout is not None and not timeout > 0:
            return False
        try:
            exchange = self._acquire()
        except ProgrammingError:
            return False
        try:
            conn = self._ensure_connection(exchange, 3 if timeout is None else timeout)
            exchange.response_started = False
            self._queue_query(conn.engine.ping)
            exchange.completed = False
            self._send(conn)
            for kind, payload in self._read_packets(exchange, conn):
                if kind == "Exception":
                    raise self._server_error(payload)
                if kind == "Pong":
                    exchange.completed = bool(conn.engine.reusable)
                    return exchange.completed
        except (DatabaseError, _TransportError):
            logger.debug("TCP ping failed", exc_info=True)
        finally:
            self._release(exchange)
        return False

    def close_connections(self) -> None:
        self._close_connection(end_session=False)

    def close(self) -> None:
        self._close_connection(end_session=True)

    def _close_connection(self, *, end_session: bool) -> None:
        with self._state:
            if end_session:
                self._session_database = None
            conn, self._connection = self._connection, None
            self._active = None
            self._state.notify_all()
        if conn is not None:
            logger.debug("Closing TCP connection")
            conn.close()


if TYPE_CHECKING:

    def _contract_conformance(backend: TcpSyncBackend) -> SyncBackend:
        return backend
