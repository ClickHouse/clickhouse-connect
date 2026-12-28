"""Synchronous ClickHouse native TCP transport."""

from __future__ import annotations

import logging
import selectors
import socket
import ssl
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from threading import Condition, RLock
from time import monotonic
from typing import TYPE_CHECKING, Any, cast
from weakref import finalize
from zoneinfo import ZoneInfoNotFoundError

from clickhouse_connect.driver import tzutil
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution, QueryRuntime
from clickhouse_connect.driver._backend.tcpcommon import (
    _CLIENT_SET_EXCLUSIONS,
    _NETWORK_COMPRESSION_METHOD,
    ConnectionState,
    _DataBlock,
    _Exchange,
    _output_clause,
    _sql_text,
    _TcpBlock,
    _TransportError,
    _unsupported,
    _use_target,
    _UseTarget,
    _WireSetting,
    apply_server_hello,
    can_retry,
    check_feed_error,
    client_hello,
    client_set_statement,
    command_context,
    create_engine,
    engine_factory,
    fold_event,
    is_compression_setting_rejection,
    queue_query,
    read_columns,
    render_command,
    request_defaults,
    request_settings,
    response_timezone,
    reusable_after_exception,
    select_database_target,
    server_error,
    socket_read_state,
    validate_client_setting,
)
from clickhouse_connect.driver._backend.tcpinsert import (
    check_geometry_insert,
    insert_statement,
    queue_insert_write,
    validate_insert_schema,
)
from clickhouse_connect.driver.binding import _format_identifier, _query_is_insert
from clickhouse_connect.driver.common import ShowClickHouseErrors
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError, ProgrammingError
from clickhouse_connect.driver.httputil import _socket_options
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.transform import NativeTransform

if TYPE_CHECKING:
    import io

    from clickhouse_connect.driver._backend.contracts import SyncBackend
    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext

logger = logging.getLogger(__name__)

_READ_SIZE = 1024 * 1024
_PROBE_READ_SIZE = 64 * 1024
_TLS_WRITE_SIZE = 256 * 1024
_IDLE_PING_AFTER = 30
_PING_TIMEOUT = 3


@dataclass(eq=False)
class _InsertExchange(_Exchange):
    pipelined: bool = False
    schema_seen: bool = False


@dataclass(eq=False)
class _Connection(ConnectionState):
    sock: socket.socket = field(kw_only=True)
    last_used: float = 0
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


class _TcpSource:
    def __init__(self, gen: Iterator[bytes | _TcpBlock]):
        self.gen = gen

    def close(self) -> None:
        self.gen = iter(())


class _TcpStreamSource(_TcpSource):
    def __init__(self, backend: TcpSyncBackend, exchange: _Exchange, gen: Iterator[bytes | _TcpBlock]):
        super().__init__(gen)
        self._release = finalize(self, backend._release, exchange)

    def close(self) -> None:
        self._release()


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
        compression: bool,
        ssl_context: ssl.SSLContext | None = None,
        server_host_name: str | None = None,
    ) -> None:
        self._engine = engine_factory()
        self._address = (host, port)
        self._ssl_context = ssl_context
        self._server_host_name = server_host_name or host
        self._connect_timeout = connect_timeout
        self._io_timeout = send_receive_timeout
        self._hello = client_hello(client_name, username, password, quota_key, compression=compression)
        self._state = Condition()
        self._active: _Exchange | None = None
        self._connection: _Connection | None = None
        self._settings: dict[str, str] = {}
        self._automatic_response_method = False
        self._builtin_settings: frozenset[str] = frozenset()
        self._geometry_collection = False
        self._session_database: _UseTarget | None = None

    def _acquire(self, exchange: _Exchange | None = None) -> _Exchange:
        with self._state:
            while self._active is not None:
                if self._active.streaming:
                    raise ProgrammingError("A TCP query result is still open. Consume or close it before starting another operation.")
                self._state.wait()
            if exchange is None:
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
            completed = exchange.completed
            if not completed or exchange.retire:
                conn, self._connection = self._connection, None
            elif self._connection is not None:
                self._connection.last_used = monotonic()
            self._active = None
            self._state.notify_all()
        if conn is not None:
            logger.debug(
                "Closing TCP connection after a retired exchange" if completed else "Closing TCP connection after an incomplete exchange"
            )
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
                    remaining = memoryview(output)
                    tls = isinstance(sock, ssl.SSLSocket)
                    while remaining:
                        # SSLSocket.send can wait for every record in its input.
                        sent = sock.send(remaining[:_TLS_WRITE_SIZE] if tls else remaining)
                        remaining = remaining[sent:]
            except TimeoutError as ex:
                raise OperationalError(f"TCP write timed out: {ex}") from ex
            except ssl.SSLEOFError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS write failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex

    def _server_error(self, payload: Any, *, streaming: bool = False) -> DatabaseError:
        return server_error(payload, self.show_clickhouse_errors, streaming=streaming)

    @staticmethod
    def _recv_nowait(sock: socket.socket, timeout: float) -> bytes | None:
        sock.setblocking(False)
        try:
            return sock.recv(_PROBE_READ_SIZE)
        except (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError):
            return None
        finally:
            sock.settimeout(timeout)

    def _read_packets(
        self, exchange: _Exchange, conn: _Connection, *, nonblocking: bool = False, once: bool = False
    ) -> Iterator[tuple[str, Any]]:
        read_size = _READ_SIZE if conn.revision else _PROBE_READ_SIZE
        while True:
            try:
                with conn.socket_io() as sock:
                    data = self._recv_nowait(sock, self._io_timeout) if nonblocking else sock.recv(read_size)
            except TimeoutError as ex:
                raise OperationalError(f"TCP read timed out: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS read failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP read failed: {ex}") from ex
            if data is None:
                return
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
                        check_feed_error(error)
                    yield kind, payload
            check_feed_error(error)
            if terminal is not None:
                yield terminal
            if once:
                return

    def _probe(self, conn: _Connection, timeout: float) -> bool:
        try:
            with conn.socket_io() as sock:
                data = self._recv_nowait(sock, timeout)
        except OSError:
            return False
        state = socket_read_state(data)
        if state == "alive":
            return True
        if state == "pending":
            assert data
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
            if self._probe(conn, io_timeout) and (
                timeout is not None
                or monotonic() - conn.last_used <= _IDLE_PING_AFTER
                or self._ping_connection(exchange, conn, timeout=min(io_timeout, _PING_TIMEOUT))
            ):
                exchange.completed = True
                self._apply_client_settings(exchange, conn)
                return conn
            logger.warning("TCP connection closed or failed during the liveness check")
            self._discard(exchange)
        hello = dict(self._hello)
        engine = create_engine(self._engine, hello)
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
        conn = _Connection(engine, None, quota_key=str(hello["quota_key"]), sock=sock)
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
                    apply_server_hello(conn, payload)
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
        self,
        exchange: _Exchange,
        conn: _Connection,
        *,
        insert_text: bool = False,
        use_target: _UseTarget | None = None,
        parameters: list[tuple[str, str]] | None = None,
    ) -> Iterator[_DataBlock]:
        for kind, payload in self._read_packets(exchange, conn):
            if kind == "Exception":
                with self._state:
                    exchange.completed = reusable_after_exception(conn, parameters, self._builtin_settings)
                raise self._server_error(payload, streaming=exchange.data_seen and exchange.streaming)
            elif kind == "EndOfStream":
                with self._state:
                    if use_target is not None:
                        self._check_active(exchange)
                        conn.database = self._session_database = use_target
                    exchange.completed = bool(conn.engine.reusable)
                return
            block = fold_event(kind, payload, exchange, insert_text=insert_text)
            if block is not None:
                yield block

    def _apply_client_settings(self, exchange: _Exchange, conn: _Connection) -> None:
        with self._state:
            self._check_active(exchange)
            if not conn.pending_settings:
                return
            exchange.completed = False
            settings, conn.pending_settings = conn.pending_settings, {}
            automatic = settings.pop(_NETWORK_COMPRESSION_METHOD, None) if self._automatic_response_method else None
        try:
            if conn.default_database is None and conn.database is None:
                self._learn_default_database(exchange, conn)
            if automatic is not None:
                try:
                    self._set_client_settings(exchange, conn, {_NETWORK_COMPRESSION_METHOD: automatic})
                except DatabaseError as ex:
                    if not is_compression_setting_rejection(ex):
                        raise
                    logger.debug("ClickHouse rejected the automatic network_compression_method setting (code %s).", ex.code)
                    with self._state:
                        self._check_active(exchange)
                        if self._automatic_response_method:
                            del self._settings[_NETWORK_COMPRESSION_METHOD]
                            self._automatic_response_method = False
                    if not exchange.completed:
                        raise
            if settings:
                self._set_client_settings(exchange, conn, settings)
        except BaseException:
            exchange.completed = False
            raise
        if "session_timezone" in settings:
            conn.session_timezone = settings["session_timezone"]

    def _set_client_settings(self, exchange: _Exchange, conn: _Connection, settings: dict[str, str]) -> None:
        queue_query(conn.engine.query, client_set_statement(settings))
        exchange.completed = exchange.response_started = False
        self._send(conn)
        for _ in self._events(exchange, conn):
            pass

    def _select_database(self, exchange: _Exchange, conn: _Connection, database: str | None) -> None:
        with self._state:
            self._check_active(exchange)
            fallback = self._session_database
        target = select_database_target(database, fallback)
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
        queue_query(conn.engine.query, f"USE {target.identifier}", "", None, parameters)
        exchange.completed = exchange.response_started = False
        self._send(conn)
        for _ in self._events(exchange, conn, parameters=parameters):
            pass
        conn.database = target

    def _learn_default_database(self, exchange: _Exchange, conn: _Connection) -> None:
        queue_query(conn.engine.query, "SELECT currentDatabase()")
        exchange.completed = exchange.response_started = False
        self._send(conn)
        blocks = (bytes(block) for block, _, _, row_count in self._events(exchange, conn) if row_count)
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

    def _request_settings(self, runtime: QueryRuntime) -> tuple[str | None, str, list[_WireSetting]]:
        settings = runtime.settings
        with self._state:
            database, query_id, readonly = request_defaults(settings, runtime, self._settings)
        return request_settings(settings, database, query_id, readonly, self._builtin_settings)

    def _start_query(
        self,
        exchange: _Exchange,
        sql: str,
        runtime: QueryRuntime,
        database: str | None,
        query_id: str,
        settings: list[_WireSetting],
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
                queue_query(send_request, sql, query_id, settings, parameters)
                exchange.completed = exchange.response_started = exchange.data_seen = False
                exchange.summary.clear()
                exchange.summary["query_id"] = query_id
                sent = True
                self._send(conn)
                blocks = self._events(exchange, conn, insert_text=insert_text, use_target=use_target, parameters=parameters)
                first = next(blocks, None)
                return conn, blocks, first
            except _TransportError as ex:
                if not can_retry(runtime, exchange, insert_text=insert_text, sent=sent, attempt=attempt, retries=retries):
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
            context._tcp_decode_blocks = False
            context.show_clickhouse_errors = self.show_clickhouse_errors
            timezone = response_timezone(conn, settings)
            columns: list[dict[str, Any]] | None = None
            while first is not None:
                _, header, column_count, row_count = first
                if row_count:
                    break
                if header is not None and columns is None:
                    columns = read_columns(header, column_count)
                first = next(blocks, None)
            if first is None:
                return QueryExecution(columns=columns or [], summary=exchange.summary, response_tz_name=timezone)

            streaming = context.streaming
            first_block = first[0]

            def data_blocks() -> Iterator[bytes | _TcpBlock]:
                try:
                    decode_blocks = context._tcp_decode_blocks
                    self._check_active(exchange)
                    yield first_block if decode_blocks else bytes(first_block)
                    for block, _, _, row_count in blocks:
                        self._check_active(exchange)
                        if row_count:
                            yield block if decode_blocks else bytes(block)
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
        context = command_context(bind_params, geometry_collection=self._geometry_collection)
        result = self._query(context, runtime, sql)
        if result.source is None:
            return CommandExecution(b"", result.summary, "TabSeparated" if result.columns else None)
        try:
            if result.response_tz_name:
                with suppress(ZoneInfoNotFoundError):
                    context.query_tz = tzutil.resolve_zone(result.response_tz_name)
            query_result = cast(QueryResult, NativeTransform.parse_response(RespBuffCls(result.source), context))
            body = render_command(query_result)
            return CommandExecution(body, result.summary, "TabSeparated")
        finally:
            result.source.close()

    def execute_data_insert(
        self, context: InsertContext, runtime: QueryRuntime, body: Iterator[bytes], retry_body: Callable[[], Any]
    ) -> dict[str, Any]:
        check_geometry_insert(context, geometry_collection=self._geometry_collection)
        sql = insert_statement(context)
        database, query_id, wire = self._request_settings(runtime)
        parameters = [(key.removeprefix("param_"), value) for key, value, _ in wire if key.startswith("param_")]
        settings = [setting for setting in wire if not setting[0].startswith("param_")]
        exchange = _InsertExchange(pipelined=context._fresh_insert_schema)
        self._acquire(exchange)
        try:
            conn = self._ensure_connection(exchange)
            self._select_database(exchange, conn, database)
            queue_query(conn.engine.insert, sql, query_id, settings, parameters)
            exchange.completed = exchange.response_started = False
            if exchange.pipelined:
                self._write_insert_output(exchange, conn)
            else:
                self._send(conn)
                schema = None
                while schema is None:
                    for kind, payload in self._insert_events(exchange, conn, once=True, parameters=parameters):
                        if kind == "InsertSchema":
                            schema = payload[1]
                        elif kind == "EndOfStream":
                            raise OperationalError("TCP insert ended before the server sent a schema")  # noqa: TRY301
                validate_insert_schema(context, schema)

            for block in body:
                self._send_insert_write(exchange, conn, conn.engine.insert_data, block)
            if context.insert_exception is not None:
                raise context.insert_exception  # noqa: TRY301

            summary = {"written_rows": str(context.row_count), "query_id": query_id}
            if self._send_insert_write(exchange, conn, conn.engine.finish_insert, final=True):
                return summary
            for kind, _ in self._insert_events(exchange, conn):
                if kind == "EndOfStream":
                    exchange.completed = bool(conn.engine.reusable)
                    return summary
            raise AssertionError("unreachable")  # noqa: TRY301
        except BaseException as ex:
            if type(ex) is not DatabaseError or (exchange.pipelined and not exchange.schema_seen):
                exchange.completed = False
            recorded, context.insert_exception = context.insert_exception, None
            if isinstance(ex, (OperationalError, _TransportError)) and recorded is not None and recorded is not ex:
                raise recorded from None
            if isinstance(ex, _TransportError):
                raise OperationalError(str(ex)) from ex.__cause__
            raise
        finally:
            self._release(exchange)

    def _send_insert_write(
        self, exchange: _InsertExchange, conn: _Connection, write: Callable[..., None], *args: bytes, final: bool = False
    ) -> bool:
        """Returns True when a failed final write is followed by the server's EndOfStream."""
        for kind, _ in self._insert_events(exchange, conn, nonblocking=True):
            if kind == "EndOfStream":
                raise OperationalError("TCP insert ended before the client finished the upload")
        while not queue_insert_write(write, *args):
            for kind, _ in self._insert_events(exchange, conn, once=True):
                if kind == "EndOfStream":
                    raise OperationalError("TCP insert ended before the client finished the upload")
        return self._write_insert_output(exchange, conn, final=final)

    def _write_insert_output(self, exchange: _InsertExchange, conn: _Connection, *, final: bool = False) -> bool:
        try:
            if exchange.pipelined:
                return self._send_pipelined_insert(exchange, conn, final=final)
            self._send(conn)
        except _TransportError as ex:
            if not isinstance(ex.__cause__, (ConnectionError, ssl.SSLEOFError)):
                raise
            try:
                for kind, _ in self._insert_events(exchange, conn):
                    if kind == "EndOfStream":
                        if final:
                            return True
                        break
            except _TransportError:
                pass
            except OperationalError:
                if exchange.pipelined and conn.engine.state == "Failed(InsertEndedBeforeSchema)":
                    raise
            raise
        except (EOFError, RuntimeError) as ex:
            raise OperationalError(str(ex)) from ex
        return False

    def _send_pipelined_insert(self, exchange: _InsertExchange, conn: _Connection, *, final: bool) -> bool:
        """Drain the response if the socket cannot accept the rest of the write."""
        remaining = memoryview(conn.engine.take_output())
        deadline = monotonic() + self._io_timeout
        tls = isinstance(conn.sock, ssl.SSLSocket)
        while remaining:
            try:
                with conn.socket_io() as sock:
                    sock.setblocking(False)
                    try:
                        while remaining:
                            sent = sock.send(remaining[:_TLS_WRITE_SIZE] if tls else remaining)
                            if sent == 0:
                                raise BrokenPipeError("socket wrote zero bytes")
                            remaining = remaining[sent:]
                    finally:
                        sock.settimeout(self._io_timeout)
            except (BlockingIOError, ssl.SSLWantReadError, ssl.SSLWantWriteError) as ex:
                try:
                    events = selectors.EVENT_READ
                    if not isinstance(ex, ssl.SSLWantReadError):
                        events |= selectors.EVENT_WRITE
                    with conn.socket_io() as sock, selectors.DefaultSelector() as selector:
                        selector.register(sock, events)
                        ready = selector.select(max(0, deadline - monotonic()))
                except OSError as select_error:
                    raise _TransportError(f"TCP write failed: {select_error}") from select_error
                if not ready or monotonic() >= deadline:
                    raise OperationalError("TCP write timed out: timed out") from ex
                if ready[0][1] & selectors.EVENT_READ:
                    for kind, _ in self._insert_events(exchange, conn, nonblocking=True, once=True):
                        if kind == "EndOfStream":
                            if not final:
                                raise OperationalError("TCP insert ended before the client finished the upload") from None
                            return True
            except ssl.SSLEOFError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS write failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex
        return False

    def _insert_events(
        self,
        exchange: _InsertExchange,
        conn: _Connection,
        *,
        nonblocking: bool = False,
        once: bool = False,
        parameters: list[tuple[str, str]] | None = None,
    ) -> Iterator[tuple[str, Any]]:
        for kind, payload in self._read_packets(exchange, conn, nonblocking=nonblocking, once=once):
            if kind == "Exception":
                with self._state:
                    exchange.completed = reusable_after_exception(conn, parameters, self._builtin_settings)
                raise self._server_error(payload)
            if kind == "InsertSchema":
                exchange.schema_seen = True
            elif kind == "EndOfStream" and exchange.pipelined and not exchange.schema_seen:
                raise OperationalError("TCP insert ended before the server sent a schema")
            yield kind, payload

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

    def set_client_setting(self, key: str, value: str, *, automatic: bool = False) -> None:
        validate_client_setting(key, value)
        with self._state:
            self._settings[key] = value
            if key == _NETWORK_COMPRESSION_METHOD:
                self._automatic_response_method = automatic
            if key == "quota_key":
                self._hello["quota_key"] = value
            if self._connection is not None and key not in _CLIENT_SET_EXCLUSIONS:
                self._connection.pending_settings[key] = value

    def get_client_setting(self, key: str) -> str | None:
        with self._state:
            return self._settings.get(key)

    def ping(self, timeout: float | None = None) -> bool:
        try:
            exchange = self._acquire()
        except ProgrammingError:
            return False
        try:
            conn = self._ensure_connection(exchange, _PING_TIMEOUT if timeout is None else timeout)
            return self._ping_connection(exchange, conn)
        except (DatabaseError, _TransportError):
            logger.debug("TCP ping failed", exc_info=True)
        finally:
            self._release(exchange)
        return False

    def _ping_connection(self, exchange: _Exchange, conn: _Connection, *, timeout: float | None = None) -> bool:
        exchange.completed = exchange.response_started = False
        try:
            if timeout is not None:
                with conn.socket_io() as sock:
                    sock.settimeout(timeout)
            queue_query(conn.engine.ping)
            self._send(conn)
            for kind, payload in self._read_packets(exchange, conn):
                if kind == "Exception":
                    raise self._server_error(payload)
                if kind == "Pong":
                    exchange.completed = bool(conn.engine.reusable)
                    return exchange.completed
        except (DatabaseError, _TransportError, OSError):
            logger.debug("TCP ping failed", exc_info=True)
        finally:
            if timeout is not None:
                with suppress(OSError), conn.socket_io() as sock:
                    sock.settimeout(self._io_timeout)
        return False

    def close_connections(self) -> None:
        self._close_connection(end_session=False)

    def close(self) -> None:
        self._close_connection(end_session=True)

    def _close_connection(self, *, end_session: bool) -> None:
        with self._state:
            if end_session:
                self._session_database = None
            elif self._active is not None:
                self._active.retire = True
                return
            conn, self._connection = self._connection, None
            self._active = None
            self._state.notify_all()
        if conn is not None:
            logger.debug("Closing TCP connection")
            conn.close()


if TYPE_CHECKING:

    def _contract_conformance(backend: TcpSyncBackend) -> SyncBackend:
        return backend
