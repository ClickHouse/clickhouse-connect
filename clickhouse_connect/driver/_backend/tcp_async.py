"""Asynchronous ClickHouse native TCP transport."""

from __future__ import annotations

import asyncio
import gc
import logging
import os
import socket
import ssl
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from time import monotonic
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast
from weakref import finalize
from zoneinfo import ZoneInfoNotFoundError

from clickhouse_connect.driver import tzutil
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution, QueryRuntime
from clickhouse_connect.driver._backend.tcpcommon import (
    _CLIENT_SET_EXCLUSIONS,
    _NETWORK_COMPRESSION_METHOD,
    ConnectionState,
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
from clickhouse_connect.driver.asyncqueue import EOF_SENTINEL, AsyncSyncQueue
from clickhouse_connect.driver.binding import _format_identifier, _query_is_insert
from clickhouse_connect.driver.common import ShowClickHouseErrors
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError, ProgrammingError
from clickhouse_connect.driver.httputil import _socket_options
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.streaming import _run_on_loop, _watch_stream
from clickhouse_connect.driver.transform import NativeTransform
from clickhouse_connect.driver.types import Closable

if TYPE_CHECKING:
    import io

    from clickhouse_connect.driver._backend.contracts import AsyncBackend
    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext

logger = logging.getLogger(__name__)
_READ_SIZE = 256 * 1024
_IDLE_PING_AFTER = 30
_PING_TIMEOUT = 3.0
_CLOSED = "The TCP connection was closed"
_LOOP_ERROR = (
    "This TCP client belongs to a different event loop. Use it on that loop or call close_connections() on that loop before using it here."
)
_STREAM_OPEN = "A TCP query result is still open. Consume or close it before starting another operation."
_TERMINAL = frozenset({"EndOfStream", "Pong", "ServerHello"})

_BlockQueue = AsyncSyncQueue[bytes | _TcpBlock]
_Event = tuple[str, Any]
_T = TypeVar("_T")


async def _wait_io(operation: Awaitable[_T], timeout: float, *, on_cancel: Callable[[_T], None] | None = None) -> _T:
    if sys.version_info >= (3, 11):
        async with asyncio.timeout(timeout):
            return await operation
    # Python 3.10 wait_for can swallow cancellation when the operation finishes.
    task = asyncio.ensure_future(operation)
    try:
        done, _ = await asyncio.wait((task,), timeout=timeout)
        if done:
            return task.result()
        raise asyncio.TimeoutError  # noqa: TRY301
    except BaseException:
        task.cancel()
        try:
            result = await task
        except (Exception, asyncio.CancelledError):
            pass
        else:
            if on_cancel is not None:
                on_cancel(result)
        raise


@dataclass(eq=False)
class _AsyncExchange(_Exchange):
    blocks: _BlockQueue | None = None
    error: BaseException | None = None
    ended: bool = False
    closed: bool = False
    dial: asyncio.Task[tuple[asyncio.StreamReader, asyncio.StreamWriter]] | None = None


@dataclass(eq=False)
class _Response:
    exchange: _AsyncExchange
    timeout: float | None
    query: bool = False
    streaming: bool = False
    insert_text: bool = False
    insert_data: bool = False
    use_target: _UseTarget | None = None
    events: asyncio.Queue[_Event] = field(default_factory=asyncio.Queue)
    upload_error: asyncio.Future[BaseException] | None = None
    schema_seen: bool = False
    columns: list[dict[str, Any]] | None = None
    error: BaseException | None = None
    insert_write_ready: asyncio.Event | None = None
    insert_terminator_queued: bool = False
    parameters: list[tuple[str, str]] | None = None

    async def next_event(self) -> _Event:
        kind, payload = await self.events.get()
        if kind == "Error":
            raise payload
        return kind, payload


@dataclass(eq=False)
class _Connection(ConnectionState):
    reader: asyncio.StreamReader = field(kw_only=True)
    writer: asyncio.StreamWriter = field(kw_only=True)
    reader_task: asyncio.Task[None] | None = None
    response: _Response | None = None
    read_timer: asyncio.TimerHandle | None = None
    reading: bool = False
    read_timed_out: bool = False
    last_used: float = 0
    idle_error: DatabaseError | None = None
    dead: bool = False


class TcpAsyncSource(Closable):
    """Feed native blocks to a decoder on a worker thread."""

    def __init__(self, backend: TcpAsyncBackend, exchange: _AsyncExchange, blocks: _BlockQueue, context: QueryContext):
        self._backend = backend
        self._exchange = exchange
        self._loop = asyncio.get_running_loop()
        self.gen = self._blocks(blocks, context)
        self._finalizer: finalize | None = None

    def _blocks(self, blocks: _BlockQueue, context: QueryContext) -> Iterator[bytes | _TcpBlock]:
        exchange = self._exchange
        decode_blocks = context._tcp_decode_blocks
        while True:
            block = blocks.sync_q.get()
            if exchange.closed:
                raise OperationalError(_CLOSED)
            if block is EOF_SENTINEL:
                if not exchange.streaming:
                    self.close()
                if isinstance(exchange.error, _TransportError):
                    raise OperationalError(str(exchange.error)) from exchange.error.__cause__
                if exchange.error is not None:
                    raise exchange.error
                if not exchange.ended:
                    raise OperationalError(_CLOSED)
                return
            yield block if decode_blocks else bytes(block)

    def _watch_owner(self, owner: object) -> None:
        self._finalizer = _watch_stream(owner, self)

    def close(self) -> None:
        if self._finalizer is not None:
            self._finalizer.detach()
        if not _run_on_loop(self._loop, self._release):
            if self._exchange.blocks is not None:
                self._exchange.blocks.shutdown()

    def _release(self) -> None:
        self._backend._release(self._exchange)


class TcpAsyncBackend:
    capabilities = Capabilities(native_async=True, sessions=False)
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
        compression: bool = False,
        ssl_context: ssl.SSLContext | None = None,
        server_host_name: str | None = None,
    ) -> None:
        self._engine = engine_factory()
        self._address = (host, port)
        self._ssl_context = ssl_context
        self._server_host_name = server_host_name or host
        self._connect_timeout = connect_timeout
        self._io_timeout = send_receive_timeout
        self._hello = client_hello(client_name, username, password, quota_key, compression=compression, mode="async")
        self._loop: asyncio.AbstractEventLoop | None = None
        self._changed = asyncio.Event()
        self._closed = False
        self._active: _AsyncExchange | None = None
        self._connection: _Connection | None = None
        self._settings: dict[str, str] = {}
        self._automatic_response_method = False
        self._builtin_settings: frozenset[str] = frozenset()
        self._geometry_collection = False
        self._session_database: _UseTarget | None = None

    def _check_loop(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            if self._loop.is_closed():
                self._release_closed_loop()
            elif self._active is not None or self._connection is not None:
                raise ProgrammingError(_LOOP_ERROR)
            self._changed = asyncio.Event()
        self._loop = loop
        return loop

    async def _acquire(self) -> _AsyncExchange:
        loop = self._check_loop()
        while True:
            if self._closed:
                raise ProgrammingError("The async client is closed")
            if self._loop is not loop:
                raise ProgrammingError(_LOOP_ERROR)
            if self._active is None:
                self._active = _AsyncExchange()
                return self._active
            if self._active.streaming:
                raise ProgrammingError(_STREAM_OPEN)
            await self._changed.wait()

    def _notify_waiters(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    def _release(self, exchange: _AsyncExchange) -> None:
        if self._active is not exchange:
            return
        conn = self._connection
        if conn is not None:
            if not exchange.completed or conn.dead:
                self._discard()
            elif exchange.retire:
                self._close_idle(conn)
            else:
                conn.last_used = monotonic()
        if exchange.blocks is not None:
            exchange.blocks.shutdown()
        self._active = None
        self._notify_waiters()

    def _discard(self) -> None:
        conn, self._connection = self._connection, None
        if conn is not None:
            self._stop_reader(conn)
            sock = conn.writer.get_extra_info("socket")
            if sock is not None:
                # Abort can defer closing the socket until the loop runs again.
                with suppress(OSError):
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except TypeError:
                        # uvloop requires a socket duplicate for shutdown.
                        with sock.dup() as raw_socket:
                            raw_socket.shutdown(socket.SHUT_RDWR)
            conn.writer.transport.abort()

    @staticmethod
    def _clear_read_timeout(conn: _Connection) -> None:
        if conn.read_timer is not None:
            conn.read_timer.cancel()
            conn.read_timer = None

    def _stop_reader(self, conn: _Connection) -> None:
        self._clear_read_timeout(conn)
        if conn.reader_task is not None and conn.reader_task is not asyncio.current_task():
            conn.reader_task.cancel()

    def _close_idle(self, conn: _Connection) -> None:
        self._connection = None
        self._stop_reader(conn)
        conn.writer.close()

    def _arm_read_timeout(self, conn: _Connection) -> None:
        response = conn.response
        if conn.reading and response is not None and response.timeout is not None:
            loop = asyncio.get_running_loop()
            conn.read_timer = loop.call_later(response.timeout, self._read_timeout, conn)

    @staticmethod
    def _read_timeout(conn: _Connection) -> None:
        conn.read_timed_out = True
        if conn.reader_task is not None:
            conn.reader_task.cancel()

    def _begin(
        self,
        conn: _Connection,
        exchange: _AsyncExchange,
        *,
        timeout: float | None = None,
        query: bool = False,
        streaming: bool = False,
        insert_text: bool = False,
        insert_data: bool = False,
        use_target: _UseTarget | None = None,
        parameters: list[tuple[str, str]] | None = None,
    ) -> _Response:
        if exchange.closed:
            raise OperationalError(_CLOSED)
        if conn.dead:
            if conn.idle_error is not None:
                raise conn.idle_error
            raise _TransportError("The TCP connection closed before a response")
        exchange.completed = exchange.response_started = exchange.data_seen = False
        response = _Response(
            exchange,
            self._io_timeout if timeout is None else timeout,
            query,
            streaming,
            insert_text,
            insert_data,
            use_target,
            parameters=parameters,
        )
        conn.response = response
        self._arm_read_timeout(conn)
        return response

    async def _reader(self, conn: _Connection) -> None:
        try:
            while True:
                conn.reading = True
                self._arm_read_timeout(conn)
                try:
                    data = await conn.reader.read(_READ_SIZE)
                finally:
                    conn.reading = False
                    if conn.read_timer is not None:
                        conn.read_timer.cancel()
                        conn.read_timer = None
                response = conn.response
                if data:
                    if response is not None:
                        response.exchange.response_started = True
                    else:
                        conn.dead = True
                    events, error = conn.engine.feed(data)
                else:
                    events, error = conn.engine.finish()
                if response is None:
                    for kind, payload in events:
                        if kind == "Exception":
                            conn.idle_error = server_error(payload, self.show_clickhouse_errors)
                    if events or error is not None or not data:
                        break
                    continue
                if not data and not response.exchange.response_started and isinstance(error, EOFError):
                    raise _TransportError("The TCP connection closed before a response") from error
                terminal = None
                for kind, payload in events:
                    if kind in _TERMINAL:
                        terminal = kind, payload
                    elif kind == "Exception":
                        check_feed_error(error)
                        exchange = response.exchange
                        exchange.completed = not response.schema_seen and reusable_after_exception(
                            conn, response.parameters, self._builtin_settings
                        )
                        self._end_response(
                            conn, response, error=server_error(payload, self.show_clickhouse_errors, streaming=exchange.streaming)
                        )
                        break
                    else:
                        await self._dispatch(response, kind, payload)
                check_feed_error(error)
                if response.insert_write_ready is not None:
                    response.insert_write_ready.set()
                if terminal is not None and conn.response is response:
                    response.exchange.completed = bool(conn.engine.reusable)
                    if response.insert_write_ready is not None and not (response.schema_seen and response.insert_terminator_queued):
                        response.exchange.completed = False
                        missing = "the client finished the upload" if response.schema_seen else "the server sent a schema"
                        self._end_response(conn, response, error=OperationalError(f"TCP insert ended before {missing}"))
                    else:
                        if response.use_target is not None:
                            conn.database = self._session_database = response.use_target
                        self._end_response(conn, response, terminal=terminal)
                if not data:
                    break
        except asyncio.CancelledError:
            if conn.read_timed_out and conn.response is not None:
                error = OperationalError("TCP read timed out: timed out")
                error.__cause__ = asyncio.TimeoutError("timed out")
                self._end_response(conn, conn.response, error=error)
        except Exception as ex:
            if conn.response is not None:
                try:
                    if isinstance(ex, ssl.SSLError):
                        raise OperationalError(f"TCP TLS read failed: {ex}") from ex
                    if isinstance(ex, OSError):
                        raise _TransportError(f"TCP read failed: {ex}") from ex
                    if isinstance(ex, (EOFError, RuntimeError)):
                        raise OperationalError(str(ex)) from ex
                    raise ex
                except Exception as error:
                    self._end_response(conn, conn.response, error=error)
        finally:
            conn.dead = True
            with suppress(RuntimeError):
                if not conn.writer.is_closing():
                    conn.writer.transport.abort()

    async def _dispatch(self, response: _Response, kind: str, payload: Any) -> None:
        exchange = response.exchange
        if response.query:
            block = fold_event(kind, payload, exchange, insert_text=response.insert_text)
            if block is None:
                return
            raw, header, column_count, row_count = block
            if row_count:
                if exchange.blocks is None:
                    exchange.blocks = AsyncSyncQueue(maxsize=64, max_bytes=64 * 1024 * 1024)
                    exchange.streaming = response.streaming
                    if exchange.streaming:
                        self._notify_waiters()
                    response.events.put_nowait(("Blocks", exchange.blocks))
                await exchange.blocks.async_q.put(raw)
            elif header is not None and response.columns is None and exchange.blocks is None:
                response.columns = read_columns(header, column_count)
        else:
            if response.insert_data and kind == "InsertSchema":
                response.schema_seen = True
                if not response.insert_terminator_queued:
                    response.timeout = None
            if response.insert_write_ready is None:
                response.events.put_nowait((kind, payload))

    @staticmethod
    def _end_response(
        conn: _Connection, response: _Response, *, terminal: _Event | None = None, error: BaseException | None = None
    ) -> None:
        conn.response = None
        response.error = error
        exchange = response.exchange
        if exchange.blocks is not None:
            exchange.error = error
            exchange.ended = terminal is not None
            exchange.blocks.shutdown()
        else:
            response.events.put_nowait(terminal if terminal is not None else ("Error", error))
        if response.upload_error is not None and not response.upload_error.done() and error is not None:
            response.upload_error.set_result(error)
        if response.insert_write_ready is not None:
            response.insert_write_ready.set()

    async def _send(self, conn: _Connection, timeout: float | None = None) -> None:
        try:
            output = conn.engine.take_output()
        except (EOFError, RuntimeError) as ex:
            raise OperationalError(str(ex)) from ex
        if output:
            try:
                conn.writer.write(output)
                await _wait_io(conn.writer.drain(), self._io_timeout if timeout is None else timeout)
            except asyncio.TimeoutError as ex:
                raise OperationalError(f"TCP write timed out: {str(ex) or 'timed out'}") from ex
            except ssl.SSLEOFError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex
            except ssl.SSLError as ex:
                raise OperationalError(f"TCP TLS write failed: {ex}") from ex
            except OSError as ex:
                raise _TransportError(f"TCP write failed: {ex}") from ex

    async def _dial(self, timeout: float) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        try:
            return await _wait_io(
                asyncio.open_connection(
                    *self._address,
                    limit=_READ_SIZE,
                    ssl=self._ssl_context,
                    server_hostname=self._server_host_name if self._ssl_context is not None else None,
                    ssl_handshake_timeout=timeout if self._ssl_context is not None else None,
                ),
                timeout,
                on_cancel=lambda streams: streams[1].transport.abort(),
            )
        except asyncio.TimeoutError as ex:
            raise OperationalError("TCP connect timed out") from ex
        except ssl.SSLEOFError as ex:
            raise _TransportError(f"TCP connect failed: {ex}") from ex
        except ssl.SSLError as ex:
            raise OperationalError(f"TCP TLS handshake failed: {ex}") from ex
        except OSError as ex:
            raise _TransportError(f"TCP connect failed: {ex}") from ex

    @staticmethod
    def _peek(writer: asyncio.StreamWriter) -> Literal["dead", "alive", "pending"] | None:
        """Peek at the raw socket. Windows transports use the yield fallback."""
        transport_socket = writer.get_extra_info("socket")
        if transport_socket is None or os.name == "nt":
            return None
        try:
            fd = os.dup(transport_socket.fileno())
        except (OSError, ValueError):
            return None
        try:
            sock = socket.socket(fileno=fd)
        except (OSError, ValueError):
            os.close(fd)
            return None
        with sock:
            try:
                sock.setblocking(False)
            except OSError:
                return None
            try:
                data = sock.recv(1, socket.MSG_PEEK)
            except BlockingIOError:
                data = None
            except OSError:
                data = b""
        return socket_read_state(data)

    async def _ensure_connection(self, exchange: _AsyncExchange, timeout: float | None = None) -> _Connection:
        """Reuse or dial. On transports without a usable fd, yield twice."""
        conn = self._connection
        if conn is not None and conn.quota_key != self._hello["quota_key"]:
            self._discard()
            conn = None
        if conn is not None:
            await asyncio.sleep(0)
            state = self._peek(conn.writer)
            # The transport can feed the stream before the reader task runs.
            await asyncio.sleep(0)
            if state == "pending":
                # Python 3.10 TLS needs another turn to report EOF.
                await asyncio.sleep(0)
                await asyncio.sleep(0)
            if exchange.closed:
                raise OperationalError(_CLOSED)
            if conn.idle_error is not None:
                raise conn.idle_error
            if (
                state != "dead"
                and not conn.dead
                and not conn.writer.is_closing()
                and not conn.reader.at_eof()
                and conn.reader.exception() is None
                and (
                    timeout is not None
                    or monotonic() - conn.last_used <= _IDLE_PING_AFTER
                    or await self._try_ping(exchange, conn, min(self._io_timeout, _PING_TIMEOUT))
                )
            ):
                exchange.completed = True
                await self._apply_client_settings(exchange, conn)
                return conn
            logger.warning("TCP connection closed or failed during the liveness check")
            self._discard()
        if exchange.closed:
            raise OperationalError(_CLOSED)
        hello = dict(self._hello)
        engine = create_engine(self._engine, hello)
        connect_timeout = self._connect_timeout if timeout is None else min(self._connect_timeout, timeout)
        exchange.dial = asyncio.create_task(self._dial(connect_timeout))
        try:
            reader, writer = await exchange.dial
        except asyncio.CancelledError:
            if exchange.closed:
                raise OperationalError(_CLOSED) from None
            raise
        finally:
            exchange.dial = None
        if exchange.closed:
            writer.transport.abort()
            raise OperationalError(_CLOSED)
        conn = _Connection(engine, None, reader=reader, writer=writer, quota_key=str(hello["quota_key"]))
        self._connection = conn
        try:
            sock = writer.get_extra_info("socket")
            for level, option, value in _socket_options():
                sock.setsockopt(level, option, value)
        except OSError as ex:
            raise _TransportError(f"TCP socket setup failed: {ex}") from ex
        conn.pending_settings = {key: value for key, value in self._settings.items() if key not in _CLIENT_SET_EXCLUSIONS}
        response = self._begin(conn, exchange, timeout=connect_timeout)
        conn.reader_task = asyncio.create_task(self._reader(conn))
        await self._send(conn, connect_timeout)
        kind, payload = await response.next_event()
        while kind != "ServerHello":
            kind, payload = await response.next_event()
        if exchange.closed:
            raise OperationalError(_CLOSED)
        apply_server_hello(conn, payload)
        await self._send(conn, connect_timeout)
        if exchange.closed:
            raise OperationalError(_CLOSED)
        exchange.completed = bool(conn.engine.reusable)
        await self._apply_client_settings(exchange, conn)
        return conn

    async def connect(self) -> int:
        exchange = await self._acquire()
        try:
            return (await self._ensure_connection(exchange)).revision
        except _TransportError as ex:
            raise OperationalError(str(ex)) from ex.__cause__
        finally:
            self._release(exchange)

    async def _control_query(
        self, exchange: _AsyncExchange, conn: _Connection, sql: str, parameters: list[tuple[str, str]] | None = None
    ) -> list[bytes]:
        response = self._begin(conn, exchange, parameters=parameters)
        queue_query(conn.engine.query, sql, "", None, parameters)
        await self._send(conn)
        blocks: list[bytes] = []
        while True:
            kind, payload = await response.next_event()
            if exchange.closed:
                raise OperationalError(_CLOSED)
            if kind == "EndOfStream":
                return blocks
            if kind == "Data":
                block = fold_event(kind, payload, exchange, insert_text=False)
                if block is not None and block[3]:
                    blocks.append(bytes(block[0]))

    async def _apply_client_settings(self, exchange: _AsyncExchange, conn: _Connection) -> None:
        if not conn.pending_settings:
            return
        settings, conn.pending_settings = conn.pending_settings, {}
        automatic = settings.pop(_NETWORK_COMPRESSION_METHOD, None) if self._automatic_response_method else None
        try:
            if conn.default_database is None and conn.database is None:
                await self._learn_default_database(exchange, conn)
            if automatic is not None:
                try:
                    await self._control_query(exchange, conn, client_set_statement({_NETWORK_COMPRESSION_METHOD: automatic}))
                except DatabaseError as ex:
                    if not is_compression_setting_rejection(ex):
                        raise
                    logger.debug("ClickHouse rejected the automatic network_compression_method setting (code %s).", ex.code)
                    if self._automatic_response_method:
                        del self._settings[_NETWORK_COMPRESSION_METHOD]
                        self._automatic_response_method = False
                    if not exchange.completed or conn.dead:
                        raise
            if settings:
                await self._control_query(exchange, conn, client_set_statement(settings))
        except BaseException:
            exchange.completed = False
            raise
        if "session_timezone" in settings:
            conn.session_timezone = settings["session_timezone"]

    async def _select_database(self, exchange: _AsyncExchange, conn: _Connection, database: str | None) -> None:
        fallback = self._session_database
        target = select_database_target(database, fallback)
        if target is not None and conn.default_database is None and conn.database is None:
            await self._learn_default_database(exchange, conn)
        target = target or conn.default_database
        if target is None or conn.database == target:
            return
        try:
            parameters = [target.parameter] if target.parameter is not None else None
            await self._control_query(exchange, conn, f"USE {target.identifier}", parameters)
            conn.database = target
        except DatabaseError as ex:
            if target == fallback and type(ex) is DatabaseError:
                self._session_database = None
                name = target.parameter[1] if target.parameter else target.identifier
                logger.warning("Lost TCP session database %s", name)
            raise

    async def _learn_default_database(self, exchange: _AsyncExchange, conn: _Connection) -> None:
        blocks = await self._control_query(exchange, conn, "SELECT currentDatabase()")
        context = QueryContext(query_formats={"String": "native"})
        context.block_info = True
        context.protocol_revision = conn.revision

        class Source:
            gen = iter(blocks)

            def close(self) -> None:
                pass

        result = cast("QueryResult", NativeTransform.parse_response(RespBuffCls(Source()), context))
        row = result.first_row
        if not row or not row[0]:
            raise OperationalError("TCP server did not report the default database")
        conn.default_database = conn.database = _UseTarget(_format_identifier(row[0]))

    def _request_settings(self, runtime: QueryRuntime) -> tuple[str | None, str, list[_WireSetting]]:
        database, query_id, readonly = request_defaults(runtime.settings, runtime, self._settings)
        return request_settings(runtime.settings, database, query_id, readonly, self._builtin_settings)

    async def _query(self, context: QueryContext, runtime: QueryRuntime, sql: str | bytes) -> QueryExecution:
        sql = _sql_text(sql)
        database, query_id, settings = self._request_settings(runtime)
        parameters = [(key.removeprefix("param_"), value) for key, value in context.bind_params.items()]
        use_target = _use_target(sql, parameters)
        insert_text = _query_is_insert(sql)
        exchange = await self._acquire()
        transferred = False
        retries = max(0, runtime.retries)
        try:
            for attempt in range(retries + 1):
                sent = False
                try:
                    conn = await self._ensure_connection(exchange)
                    await self._select_database(exchange, conn, database)
                    response = self._begin(
                        conn,
                        exchange,
                        query=True,
                        streaming=context.streaming,
                        insert_text=insert_text,
                        use_target=use_target,
                        parameters=parameters,
                    )
                    send_request = conn.engine.insert if insert_text else conn.engine.query
                    queue_query(send_request, sql, query_id, settings, parameters)
                    exchange.summary.clear()
                    exchange.summary["query_id"] = query_id
                    sent = True
                    await self._send(conn)
                    kind, payload = await response.next_event()
                    break
                except _TransportError as ex:
                    exchange.completed = False
                    if not can_retry(runtime, exchange, insert_text=insert_text, sent=sent, attempt=attempt, retries=retries):
                        raise OperationalError(str(ex)) from ex.__cause__
                    self._discard()
            else:
                raise AssertionError("unreachable")  # noqa: TRY301
            if exchange.closed:
                raise OperationalError(_CLOSED)  # noqa: TRY301
            context.block_info = True
            context.protocol_revision = conn.revision
            context._tcp_decode_blocks = False
            context.show_clickhouse_errors = self.show_clickhouse_errors
            timezone = response_timezone(conn, settings)
            if kind != "Blocks":
                return QueryExecution(columns=response.columns or [], summary=exchange.summary, response_tz_name=timezone)
            source = TcpAsyncSource(self, exchange, payload, context)
            transferred = True
            return QueryExecution(source=source, summary=exchange.summary, response_tz_name=timezone)
        except (OperationalError, asyncio.CancelledError):
            exchange.completed = False
            raise
        finally:
            if not transferred:
                self._release(exchange)

    async def execute_query(self, context: QueryContext, runtime: QueryRuntime, prepped_query: str | bytes) -> QueryExecution:
        if context.external_data is not None:
            raise _unsupported("external data")
        return await self._query(context, runtime, prepped_query)

    async def execute_command(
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
        result = await self._query(context, runtime, sql)
        if result.source is None:
            return CommandExecution(b"", result.summary, "TabSeparated" if result.columns else None)

        def render() -> bytes:
            if result.response_tz_name:
                with suppress(ZoneInfoNotFoundError):
                    context.query_tz = tzutil.resolve_zone(result.response_tz_name)
            query_result = cast("QueryResult", NativeTransform.parse_response(RespBuffCls(result.source), context))
            return render_command(query_result)

        try:
            body = await asyncio.get_running_loop().run_in_executor(None, render)
            return CommandExecution(body, result.summary, "TabSeparated")
        finally:
            result.source.close()

    async def execute_data_insert(
        self, context: InsertContext, runtime: QueryRuntime, body: AsyncIterator[bytes], retry_body: Callable[[], Awaitable[Any]]
    ) -> dict[str, Any]:
        check_geometry_insert(context, geometry_collection=self._geometry_collection)
        sql = insert_statement(context)
        database, query_id, wire = self._request_settings(runtime)
        parameters = [(key.removeprefix("param_"), value) for key, value, _ in wire if key.startswith("param_")]
        settings = [setting for setting in wire if not setting[0].startswith("param_")]
        exchange = await self._acquire()
        pipelined = context._fresh_insert_schema
        response = None
        try:
            conn = await self._ensure_connection(exchange)
            await self._select_database(exchange, conn, database)
            response = self._begin(conn, exchange, insert_data=True, parameters=parameters)
            if pipelined:
                response.insert_write_ready = asyncio.Event()
            queue_query(conn.engine.insert, sql, query_id, settings, parameters)
            try:
                await self._send(conn)
            except _TransportError as ex:
                if pipelined:
                    await self._read_after_insert_write_error(conn, response, ex, final=False)
                raise
            if not pipelined:
                while True:
                    kind, payload = await response.next_event()
                    if exchange.closed:
                        raise OperationalError(_CLOSED)  # noqa: TRY301
                    if kind == "InsertSchema":
                        validate_insert_schema(context, payload[1])
                        break
                    if kind == "EndOfStream":
                        raise OperationalError("TCP insert ended before the server sent a schema")  # noqa: TRY301
                exchange.completed = False
            else:
                response.timeout = None
                self._clear_read_timeout(conn)
            if response.error is not None:
                raise response.error  # noqa: TRY301
            response.upload_error = asyncio.get_running_loop().create_future()
            upload = asyncio.create_task(self._upload(conn, response, body))
            try:
                await asyncio.wait((upload, response.upload_error), return_when=asyncio.FIRST_COMPLETED)
                if response.upload_error.done():
                    raise response.upload_error.result()  # noqa: TRY301
                upload.result()
            finally:
                if not upload.done():
                    upload.cancel()
                await asyncio.gather(upload, return_exceptions=True)
            while True:
                kind, _ = await response.next_event()
                if exchange.closed:
                    raise OperationalError(_CLOSED)  # noqa: TRY301
                if kind == "EndOfStream":
                    return {"written_rows": str(context.row_count), "query_id": query_id}
        except BaseException as ex:
            if type(ex) is not DatabaseError or (pipelined and response is not None and not response.schema_seen):
                exchange.completed = False
            if isinstance(ex, _TransportError):
                raise OperationalError(str(ex)) from ex.__cause__
            raise
        finally:
            self._release(exchange)

    async def _upload(self, conn: _Connection, response: _Response, body: AsyncIterator[bytes]) -> None:
        async def write(send: Callable[..., None], *args: bytes, final: bool = False) -> None:
            if response.error is not None:
                raise response.error
            while not queue_insert_write(send, *args):
                response.timeout = self._io_timeout
                self._arm_read_timeout(conn)
                try:
                    ready = response.insert_write_ready
                    if ready is None:
                        await response.next_event()
                    else:
                        ready.clear()
                        await ready.wait()
                        if response.error is not None:
                            raise response.error
                finally:
                    response.timeout = None
                    self._clear_read_timeout(conn)
            if final:
                response.insert_terminator_queued = True
                response.timeout = self._io_timeout
                self._arm_read_timeout(conn)
            try:
                await self._send(conn)
            except _TransportError as ex:
                if await self._read_after_insert_write_error(conn, response, ex, final=final):
                    return
                raise

        async for block in body:
            await write(conn.engine.insert_data, block)
            await asyncio.sleep(0)
        await write(conn.engine.finish_insert, final=True)

    async def _read_after_insert_write_error(self, conn: _Connection, response: _Response, error: _TransportError, *, final: bool) -> bool:
        if isinstance(error.__cause__, (ConnectionError, ssl.SSLEOFError)):
            if isinstance(response.error, DatabaseError):
                raise response.error
            with suppress(_TransportError, OperationalError):
                while True:
                    response.timeout = self._io_timeout
                    if conn.read_timer is None:
                        self._arm_read_timeout(conn)
                    kind, payload = await response.next_event()
                    if kind == "EndOfStream":
                        if final:
                            response.events.put_nowait((kind, payload))
                        return final
        return False

    async def execute_raw_insert(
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

    async def execute_raw_query(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> bytes:
        raise _unsupported("raw queries")

    async def execute_raw_stream(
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
        if self._active is not None or self._connection is not None:
            try:
                self._check_loop()
            except RuntimeError as ex:
                raise ProgrammingError("Call set_client_setting on the event loop that owns the TCP client.") from ex
        self._settings[key] = value
        if key == _NETWORK_COMPRESSION_METHOD:
            self._automatic_response_method = automatic
        if key == "quota_key":
            self._hello["quota_key"] = value
        if self._connection is not None and key not in _CLIENT_SET_EXCLUSIONS:
            self._connection.pending_settings[key] = value

    def get_client_setting(self, key: str) -> str | None:
        return self._settings.get(key)

    async def _ping_connection(self, exchange: _AsyncExchange, conn: _Connection, timeout: float) -> bool:
        response = self._begin(conn, exchange, timeout=timeout)
        queue_query(conn.engine.ping)
        await self._send(conn, timeout)
        kind, _ = await response.next_event()
        return kind == "Pong" and exchange.completed and not exchange.closed

    async def _try_ping(self, exchange: _AsyncExchange, conn: _Connection, timeout: float) -> bool:
        try:
            return await _wait_io(self._ping_connection(exchange, conn, timeout), timeout)
        except (DatabaseError, _TransportError, asyncio.TimeoutError):
            logger.debug("TCP ping failed", exc_info=True)
            return False

    async def ping(self, timeout: float | None = None) -> bool:
        timeout = _PING_TIMEOUT if timeout is None else timeout
        if not timeout > 0:
            raise ProgrammingError("ping timeout must be greater than zero")
        try:
            exchange = await self._acquire()
        except ProgrammingError:
            return False
        try:

            async def check_connection() -> bool:
                conn = await self._ensure_connection(exchange, timeout)
                return await self._ping_connection(exchange, conn, timeout)

            return await _wait_io(check_connection(), timeout)
        except (DatabaseError, _TransportError, asyncio.TimeoutError):
            logger.debug("TCP ping failed", exc_info=True)
            return False
        finally:
            self._release(exchange)

    async def close_connections(self) -> None:
        self._check_loop()
        if self._active is not None:
            self._active.retire = True
        elif self._connection is not None:
            conn = self._connection
            self._close_idle(conn)
            await self._wait_closed(conn)

    async def _wait_closed(self, conn: _Connection) -> None:
        try:
            await _wait_io(conn.writer.wait_closed(), self._io_timeout)
        except (OSError, asyncio.TimeoutError):
            conn.writer.transport.abort()
        except asyncio.CancelledError:
            conn.writer.transport.abort()
            raise

    def _force_close_on_loop(self) -> None:
        self._closed = True
        self._session_database = None
        exchange = self._active
        if exchange is not None:
            exchange.closed = True
            exchange.completed = False
            if exchange.dial is not None:
                exchange.dial.cancel()
            conn = self._connection
            if conn is not None and conn.response is not None:
                self._end_response(conn, conn.response, error=OperationalError(_CLOSED))
            self._release(exchange)
        else:
            self._discard()

    async def close(self) -> None:
        if self._loop is not None and self._loop.is_closed():
            self.force_close()
            return
        self._check_loop()
        if self._active is not None and self._active.streaming:
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                self._force_close_on_loop()
                raise
            gc.collect()
        idle = self._connection if self._active is None else None
        if idle is not None:
            self._close_idle(idle)
        self._force_close_on_loop()
        if idle is not None:
            await self._wait_closed(idle)

    def force_close(self) -> None:
        loop = self._loop
        if loop is None:
            self._closed = True
        elif not _run_on_loop(loop, self._force_close_on_loop):
            self._closed = True
            self._session_database = None
            self._release_closed_loop()
            self._loop = None

    def _release_closed_loop(self) -> None:
        exchange, self._active = self._active, None
        conn, self._connection = self._connection, None
        if conn is not None:
            conn.dead = True
        if exchange is not None:
            exchange.closed = True
            if exchange.blocks is not None:
                exchange.blocks.shutdown()


if TYPE_CHECKING:

    def _contract_conformance(backend: TcpAsyncBackend) -> AsyncBackend:
        return backend
