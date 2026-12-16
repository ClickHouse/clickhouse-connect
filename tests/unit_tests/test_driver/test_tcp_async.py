import asyncio
import os
import select
import socket
import ssl
import struct
from collections import deque
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import _tcpasyncclient
from clickhouse_connect.driver._backend.models import QueryRuntime
from clickhouse_connect.driver.asyncqueue import EOF_SENTINEL, AsyncSyncQueue
from clickhouse_connect.driver.exceptions import DatabaseError, DataError, OperationalError, ProgrammingError, StreamFailureError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext
from tests.helpers import TCP_UINT8_BLOCK as _ROWS
from tests.helpers import InsertAbort, failing_insert_context


class Writer:
    def __init__(self, reader):
        self.reader = reader
        self.transport = self
        self.aborted = False
        self.drain_gate = asyncio.Event()
        self.drain_gate.set()

    def abort(self):
        self.aborted = True
        self.reader.feed_eof()

    close = abort

    def is_closing(self):
        return self.aborted

    def write(self, data):
        assert data == b"query"

    def get_extra_info(self, name):
        return None

    async def drain(self):
        await self.drain_gate.wait()

    async def wait_closed(self):
        pass


@pytest.fixture
def setup(monkeypatch):
    from clickhouse_connect.driver._backend import tcp_async

    monkeypatch.setattr(tcp_async, "engine_factory", lambda: None)

    def create(timeout=1, backend=None, start_reader=True):
        backend = backend or tcp_async.TcpAsyncBackend(
            host="unused",
            port=9000,
            username="user_1",
            password="",
            connect_timeout=1,
            send_receive_timeout=timeout,
            client_name=None,
            quota_key="",
        )
        reader = asyncio.StreamReader()
        writer = Writer(reader)
        script = deque()
        engine = SimpleNamespace(
            query=lambda *args: None,
            insert=lambda *args: None,
            take_output=lambda: b"query",
            feed=lambda data: script.popleft(),
            finish=lambda: ([], EOFError("partial packet")),
            reusable=True,
        )
        connection = tcp_async._Connection(engine, None, reader=reader, writer=writer, revision=54460)
        connection.last_used = tcp_async.monotonic()
        backend._connection = connection
        backend._check_loop()
        if start_reader:
            connection.reader_task = asyncio.create_task(backend._reader(connection))

        async def feed(events=(), error=None, *, idle=False):
            if start_reader and not idle and connection.response is None:
                await wait_for_response(connection)
            script.append((events, error))
            reader.feed_data(b"x")
            await asyncio.sleep(0)

        async def query(streaming=False):
            return await backend.execute_query(QueryContext(streaming=streaming), QueryRuntime(), "SELECT 13")

        return SimpleNamespace(
            backend=backend, connection=connection, reader=reader, writer=writer, feed=feed, query=query, module=tcp_async
        )

    return create


async def wait_for_response(connection):
    async def wait():
        while connection.response is None:
            await asyncio.sleep(0)

    await asyncio.wait_for(wait(), 10)


@pytest.mark.asyncio
async def test_reader_buffers_partial_packets_and_checks_terminal_error(setup):
    case = setup()
    try:
        query = asyncio.create_task(case.query())
        await asyncio.sleep(0)
        await case.feed()
        assert not query.done()
        await case.feed([("EndOfStream", None)], ValueError("bad trailing packet"))
        with pytest.raises(DataError, match="bad trailing packet"):
            await asyncio.wait_for(query, 2)
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["exception_before", "exception_after", "eof_mid_block", "end"])
async def test_reader_stream_end(setup, failure):
    case = setup()
    query = asyncio.create_task(case.query(streaming=True))
    await asyncio.sleep(0)
    exception = ("Exception", (47, "DB::Exception", "missing column"))
    try:
        if failure == "exception_before":
            await case.feed([exception])
            with pytest.raises(DatabaseError, match="missing column"):
                await asyncio.wait_for(query, 2)
            return
        await case.feed([("Data", _ROWS)])
        source = (await asyncio.wait_for(query, 2)).source
        assert await asyncio.to_thread(next, source.gen) == _ROWS
        if failure == "exception_after":
            await case.feed([exception])
            with pytest.raises(StreamFailureError, match="missing column"):
                await asyncio.to_thread(list, source.gen)
        elif failure == "eof_mid_block":
            await case.feed()
            case.reader.feed_eof()
            with pytest.raises(OperationalError, match="partial packet"):
                await asyncio.to_thread(list, source.gen)
        else:
            await case.feed([("EndOfStream", None)])
            assert await asyncio.to_thread(list, source.gen) == []
            assert not case.writer.aborted
        source.close()
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name,minor,retired",
    [("limit", 6, True), ("limit", 7, False), ("value", 6, False)],
    ids=["setting-26.6", "setting-26.7", "non-setting-26.6"],
)
async def test_packet_read_error_connection_reuse(setup, monkeypatch, name, minor, retired):
    case = setup()
    case.backend._builtin_settings = frozenset({"limit"})
    case.connection.engine.server_hello = {"version_major": 26, "version_minor": minor}
    ensure = case.backend._ensure_connection
    replacement = None
    redialed = asyncio.Event()

    async def connect(exchange):
        nonlocal replacement
        if case.backend._connection is None:
            replacement = setup(backend=case.backend)
            redialed.set()
        return await ensure(exchange)

    monkeypatch.setattr(case.backend, "_ensure_connection", connect)
    try:
        sql = f"SELECT {{{name}:UInt32}}"
        context = QueryContext(sql, parameters={name: 13})
        query = asyncio.create_task(case.backend.execute_query(context, QueryRuntime(), sql))
        await case.feed([("Exception", (467, "DB::Exception", "Cannot parse query parameter"))])
        with pytest.raises(DatabaseError, match="Cannot parse query parameter") as error:
            await asyncio.wait_for(query, 2)
        assert type(error.value) is DatabaseError
        assert error.value.code == 467

        if retired:
            assert case.backend._connection is None
            assert case.writer.aborted
        else:
            assert case.backend._connection is case.connection
        followup = asyncio.create_task(case.query())
        if retired:
            await asyncio.wait_for(redialed.wait(), 2)
            target = replacement
        else:
            target = case
        await target.feed([("EndOfStream", None)])
        assert (await asyncio.wait_for(followup, 2)).columns == []
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_idle_bytes_retire_connection(setup):
    case = setup()
    try:
        await case.feed(idle=True)
        assert case.connection.dead
        case.reader.feed_eof()
        await asyncio.wait_for(case.connection.reader_task, 10)
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_split_idle_exception_is_delivered_before_redial(setup, monkeypatch):
    case = setup()

    async def redial(_timeout):
        raise OperationalError("Unexpected redial")

    monkeypatch.setattr(case.backend, "_dial", redial)
    try:
        await case.feed(idle=True)
        await case.feed([("Exception", (47, "DB::Exception", "idle exception"))], idle=True)
        with pytest.raises(DatabaseError, match="idle exception") as error:
            await case.query()
        assert error.value.code == 47
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_stream_shutdown_without_end_marker_is_an_error(setup):
    case = setup()
    exchange = case.module._AsyncExchange(blocks=AsyncSyncQueue())
    source = case.module.TcpAsyncSource(case.backend, exchange, exchange.blocks, QueryContext())
    exchange.blocks.shutdown()
    with pytest.raises(OperationalError, match="connection was closed"):
        await asyncio.to_thread(list, source.gen)
    await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_exchange_waits_or_rejects_open_stream(setup, streaming):
    case = setup()
    try:
        first = asyncio.create_task(case.query(streaming=streaming))
        await asyncio.sleep(0)
        second = asyncio.create_task(case.query())
        await asyncio.sleep(0)
        assert not second.done()
        await case.feed([("Data", _ROWS)])
        result = await asyncio.wait_for(first, 2)
        if streaming:
            with pytest.raises(ProgrammingError, match="result is still open"):
                await asyncio.wait_for(second, 2)
            assert not await case.backend.ping()
            result.source.close()
        else:
            assert not second.done()
            await case.feed([("EndOfStream", None)])
            assert await asyncio.to_thread(list, result.source.gen) == [_ROWS]
            await case.feed([("EndOfStream", None)])
            assert (await asyncio.wait_for(second, 10)).columns == []
    finally:
        await case.backend.close()


def test_loop_ownership_until_connection_closes(setup):
    loop = asyncio.new_event_loop()

    async def create():
        return setup()

    case = loop.run_until_complete(create())
    try:
        with pytest.raises(ProgrammingError, match=r"This TCP client belongs to a different event loop"):
            asyncio.run(case.query())
        with pytest.raises(ProgrammingError, match="Call set_client_setting on the event loop"):
            case.backend.set_client_setting("max_threads", "3")
        assert not asyncio.run(case.backend.ping())
        loop.run_until_complete(case.backend.close_connections())
        case.backend.set_client_setting("max_threads", "3")
        assert case.backend.get_client_setting("max_threads") == "3"
    finally:
        loop.close()

    async def reuse():
        exchange = await case.backend._acquire()
        case.backend._release(exchange)
        await case.backend.close()
        with pytest.raises(ProgrammingError, match="closed"):
            await case.query()

    asyncio.run(reuse())


@pytest.mark.asyncio
@pytest.mark.parametrize("direction", ["read", "write"])
async def test_response_silence_timeout(setup, monkeypatch, direction):
    case = setup(timeout=0.05)
    ensure = case.backend._ensure_connection

    async def connect(exchange):
        assert case.backend._connection is case.connection, "A silence timeout must not retry"
        return await ensure(exchange)

    monkeypatch.setattr(case.backend, "_ensure_connection", connect)
    try:
        runtime = QueryRuntime(retryable=True, retries=2)
        if direction == "write":
            case.writer.drain_gate.clear()
        query = asyncio.create_task(case.backend.execute_query(QueryContext(), runtime, "SELECT 13"))
        if direction == "write":
            await case.feed([("EndOfStream", None)])
        with pytest.raises(OperationalError, match=rf"TCP {direction} timed out: timed out") as error:
            await asyncio.wait_for(query, 10)
        assert isinstance(error.value.__cause__, asyncio.TimeoutError)
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("partial_response", [False, True])
async def test_read_retries_only_before_response(setup, monkeypatch, partial_response):
    case = setup()
    ensure = case.backend._ensure_connection
    redialed = asyncio.Event()
    replacement = None

    async def connect(exchange):
        nonlocal replacement
        if case.backend._connection is None:
            replacement = setup(backend=case.backend)
            redialed.set()
        return await ensure(exchange)

    monkeypatch.setattr(case.backend, "_ensure_connection", connect)
    runtime = QueryRuntime(retryable=True, retries=1)
    query = asyncio.create_task(case.backend.execute_query(QueryContext(), runtime, "SELECT 13"))
    try:
        await wait_for_response(case.connection)
        if partial_response:
            await case.feed()
        case.reader.feed_eof()
        if partial_response:
            with pytest.raises(OperationalError, match="partial packet"):
                await asyncio.wait_for(query, 2)
            assert not redialed.is_set()
        else:
            await asyncio.wait_for(redialed.wait(), 2)
            await replacement.feed([("EndOfStream", None)])
            assert (await asyncio.wait_for(query, 2)).columns == []
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_ping_deadline_includes_pending_settings(setup):
    case = setup(timeout=30)
    case.connection.pending_settings["max_threads"] = "3"
    case.connection.default_database = case.module.select_database_target("default", None)
    setting_started = asyncio.Event()
    case.connection.engine.query = lambda *args: setting_started.set()
    ping = asyncio.create_task(case.backend.ping(timeout=1))
    try:
        await asyncio.wait_for(setting_started.wait(), 10)
        assert not await asyncio.wait_for(ping, 5)
        assert case.writer.aborted
    finally:
        ping.cancel()
        await asyncio.gather(ping, return_exceptions=True)
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("idle", ["peer_closed", "peer_reset", "ping_failed"])
async def test_idle_connection_is_checked_before_reuse(setup, monkeypatch, idle):
    case = setup()
    replacement = setup(start_reader=False)
    if idle == "ping_failed":
        case.connection.last_used -= 31
        pinged = asyncio.Event()
        case.connection.engine.ping = pinged.set

    async def redial(_timeout):
        assert case.writer.aborted
        if idle == "ping_failed":
            assert pinged.is_set()
        return replacement.reader, replacement.writer

    monkeypatch.setattr(case.backend, "_dial", redial)
    monkeypatch.setattr(case.module, "_socket_options", tuple)
    monkeypatch.setattr(case.module, "create_engine", lambda *_: replacement.connection.engine)
    monkeypatch.setattr(case.module, "apply_server_hello", lambda *_: None)
    try:
        await asyncio.sleep(0)
        query = asyncio.create_task(case.query())
        loop = asyncio.get_running_loop()
        if idle == "peer_closed":
            loop.call_soon(case.reader.feed_eof)
        elif idle == "peer_reset":
            loop.call_soon(case.reader.set_exception, ConnectionResetError("peer reset"))
        else:
            await asyncio.wait_for(pinged.wait(), 10)
            await case.feed([("Exception", (209, "DB::Exception", "ping failed"))])

        async def connected():
            while case.backend._connection is None or case.backend._connection is case.connection:
                await asyncio.sleep(0)

        await asyncio.wait_for(connected(), 10)
        await replacement.feed([("ServerHello", None)])

        # The Hello and command use distinct responses.
        async def querying():
            while case.backend._connection.response is None or not case.backend._connection.response.query:
                await asyncio.sleep(0)

        await asyncio.wait_for(querying(), 10)
        await replacement.feed([("EndOfStream", None)])
        assert (await asyncio.wait_for(query, 10)).columns == []
    finally:
        await case.backend.close()
        replacement.backend._connection = None
        await replacement.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["alive", "fin", "rst", "pending", "buffered", "unavailable", "closing"])
async def test_idle_socket_probe(setup, monkeypatch, state):
    if os.name == "nt" and state in ("fin", "rst", "pending"):
        pytest.skip("The socket peek requires a Unix file descriptor")
    if state == "rst":
        with socket.create_server(("127.0.0.1", 0)) as server:
            peer = socket.create_connection(server.getsockname())
            sock, _ = server.accept()
    else:
        sock, peer = socket.socketpair()

    with sock, peer:
        sock.setblocking(False)
        case = setup(start_reader=state in ("pending", "buffered"))
        monkeypatch.setattr(case.writer, "get_extra_info", lambda _: sock)
        loop = asyncio.get_running_loop()

        if state == "fin":
            peer.shutdown(socket.SHUT_WR)
        elif state == "rst":
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            peer.close()
        elif state in ("pending", "buffered"):
            peer.sendall(b"x")
            case.connection.engine.feed = lambda _: ([("Exception", (47, "DB::Exception", "idle exception"))], None)

            def deliver():
                if sock.fileno() >= 0:
                    case.reader.feed_data(sock.recv(1))

            if state == "buffered":
                loop.call_soon(deliver)
            else:
                loop.call_soon(loop.call_soon, loop.call_soon, deliver)
        elif state in ("unavailable", "closing"):
            sock.close()
            if state == "unavailable":
                loop.call_soon(loop.call_soon, case.reader.feed_eof)
            else:
                monkeypatch.setattr(case.writer, "is_closing", lambda: True)

        if state in ("fin", "rst", "pending"):
            assert select.select([sock], [], [], 2)[0]

        async def redial(_timeout):
            assert case.writer.aborted
            raise OperationalError("redial")

        monkeypatch.setattr(case.module, "create_engine", lambda *_: None)
        monkeypatch.setattr(case.backend, "_dial", redial)
        exchange = await case.backend._acquire()
        try:
            if state == "alive":
                assert await case.backend._ensure_connection(exchange) is case.connection
            elif state in ("pending", "buffered"):
                with pytest.raises(DatabaseError, match="idle exception"):
                    await case.backend._ensure_connection(exchange)
            else:
                with pytest.raises(OperationalError, match="redial"):
                    await case.backend._ensure_connection(exchange)
        finally:
            case.backend._release(exchange)
            await case.backend.close()


@pytest.mark.asyncio
async def test_command_parse_failure_releases_exchange(setup, monkeypatch):
    case = setup()

    def fail(*args):
        raise ValueError("decode failed")

    monkeypatch.setattr(case.module.NativeTransform, "parse_response", fail)
    try:
        command = asyncio.create_task(case.backend.execute_command("SELECT 13", {}, None, None, QueryRuntime(), None))
        await case.feed([("Data", _ROWS)])
        with pytest.raises(ValueError, match="decode failed") as error:
            await asyncio.wait_for(command, 10)
        error.value.__traceback__ = None
        assert case.backend._active is None
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_dial_tls_eof_is_retryable(setup, monkeypatch):
    case = setup()
    error = ssl.SSLEOFError("peer closed")

    async def connect(*args, **kwargs):
        raise error

    monkeypatch.setattr(asyncio, "open_connection", connect)
    try:
        with pytest.raises(case.module._TransportError, match="TCP connect failed") as raised:
            await case.backend._dial(1)
        assert raised.value.__cause__ is error
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome", ["success", "mismatch", "exception", "write-error", "end", "end-after-schema", "barrier", "wait-mismatch"]
)
async def test_data_insert_pipelines_upload(setup, monkeypatch, outcome):
    case = setup()
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    context._fresh_insert_schema = outcome != "wait-mismatch"
    writes = []
    sent = asyncio.Queue()
    attempts = asyncio.Queue()
    barriers = 2 if outcome == "barrier" else 0
    engine = case.connection.engine
    engine.insert = lambda *_: writes.append("query")
    engine.insert_data = writes.append

    def finish():
        nonlocal barriers
        if barriers:
            barriers -= 1
            attempts.put_nowait(None)
            raise ValueError(
                "cannot finish INSERT while a non-telemetry server packet is queued or partly received while in state AwaitingInsertSchema"
            )
        writes.append("finish")

    engine.finish_insert = finish

    def write(_):
        sent.put_nowait(tuple(writes))
        if outcome == "write-error" and writes[-1] == b"first":
            raise ssl.SSLEOFError("peer closed during the upload")

    monkeypatch.setattr(case.writer, "write", write)
    resume = asyncio.Event()

    async def body():
        yield b"first"
        if outcome in ("exception", "end", "end-after-schema"):
            await resume.wait()
        yield b"second"

    async def expect_write(*expected):
        assert await asyncio.wait_for(sent.get(), 2) == expected

    task = asyncio.create_task(case.backend.execute_data_insert(context, QueryRuntime(), body(), None))
    try:
        await expect_write("query")
        if context._fresh_insert_schema:
            await expect_write("query", b"first")
        if outcome in ("success", "mismatch", "barrier"):
            await expect_write("query", b"first", b"second")
            if outcome == "barrier":
                await asyncio.wait_for(attempts.get(), 2)
                await case.feed()
                await asyncio.wait_for(attempts.get(), 2)
                await case.feed([("Progress", None)])
            await expect_write("query", b"first", b"second", "finish")
            schema = ("other", "UInt16") if outcome == "mismatch" else ("n", "UInt8")
            await case.feed([("InsertSchema", (None, [schema])), ("EndOfStream", None)])
            assert (await asyncio.wait_for(task, 2))["written_rows"] == "2"
            assert not case.writer.aborted
        else:
            events, error_type, match = {
                "exception": ([("Exception", (60, "DB::Exception", "Table does not exist"))], DatabaseError, "Table does not exist"),
                "write-error": ([("Exception", (60, "DB::Exception", "Table does not exist"))], DatabaseError, "Table does not exist"),
                "end": ([("EndOfStream", None)], OperationalError, "ended before the server sent a schema"),
                "end-after-schema": (
                    [("InsertSchema", (None, [("n", "UInt8")])), ("EndOfStream", None)],
                    OperationalError,
                    "ended before the client finished the upload",
                ),
                "wait-mismatch": ([("InsertSchema", (None, [("other", "UInt16")]))], ProgrammingError, "Insert schema mismatch"),
            }[outcome]
            await case.feed(events)
            with pytest.raises(error_type, match=match):
                await asyncio.wait_for(task, 2)
            assert writes == (["query"] if outcome == "wait-mismatch" else ["query", b"first"])
            assert case.writer.aborted
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("codec", ["python", "rust_strict"])
@pytest.mark.parametrize("pipelined", [False, True], ids=["wait", "pipelined"])
async def test_tcp_insert_producer_abort_retires_connection(setup, monkeypatch, codec, pipelined):
    if codec == "rust_strict":
        pytest.importorskip("_ch_core")
    case = setup(timeout=10)
    dial = AsyncMock(side_effect=AssertionError("Unexpected reconnect"))
    monkeypatch.setattr(case.backend, "_dial", dial)
    monkeypatch.setattr(_tcpasyncclient, "TcpAsyncBackend", lambda **kwargs: case.backend)
    client = _tcpasyncclient.TcpAsyncClient(host="unused", native_codec=codec, compress=False)
    client.protocol_version = case.connection.revision
    error = InsertAbort()
    context = failing_insert_context(error)
    context._fresh_insert_schema = pipelined
    engine = case.connection.engine
    engine.insert = Mock()
    engine.insert_data = Mock()
    engine.finish_insert = Mock(side_effect=AssertionError("Unexpected insert terminator"))

    async def insert():
        with pytest.raises(InsertAbort) as caught:
            await client.data_insert(context)
        assert caught.value is error

    task = asyncio.create_task(insert())
    try:
        if not pipelined:
            await case.feed([("InsertSchema", (None, [("n", "UInt8")]))])
        await asyncio.wait_for(task, timeout=5)
        dial.assert_not_awaited()
        engine.insert.assert_called_once()
        engine.insert_data.assert_called_once_with(_ROWS)
        engine.finish_insert.assert_not_called()
        assert case.backend._connection is None
        assert case.writer.aborted
        assert context.empty
        assert context.insert_exception is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("direct_shutdown", [True, False], ids=["direct", "duplicate"])
async def test_insert_upload_error_shuts_down_socket_before_raising(setup, monkeypatch, direct_shutdown):
    sock, peer = socket.socketpair()
    with sock, peer, peer.makefile("rb") as received:
        peer.settimeout(1)
        _, writer = await asyncio.open_connection(sock=sock)
        if not direct_shutdown:
            transport_socket = writer.get_extra_info("socket")
            restricted_socket = SimpleNamespace(
                fileno=transport_socket.fileno,
                shutdown=Mock(side_effect=TypeError("transport socket does not support shutdown")),
                dup=transport_socket.dup,
            )
            monkeypatch.setattr(writer, "get_extra_info", lambda _: restricted_socket)
        case = setup(timeout=5)
        case.connection.writer = writer
        context = InsertContext("test", ["n"], [get_from_name("UInt8")], data=[(13,)])
        context._fresh_insert_schema = True
        error = DataError("bad value")
        encode = Mock(side_effect=error)

        async def body():
            yield encode()

        try:
            with pytest.raises(DataError, match="bad value") as caught:
                await case.backend.execute_data_insert(context, QueryRuntime(), body(), None)
            assert caught.value is error
            assert received.read(5) == b"query"
            assert received.read(1) == b""
        finally:
            await case.backend.close()
            writer.close()
            await asyncio.wait_for(writer.wait_closed(), 5)


@pytest.mark.asyncio
@pytest.mark.parametrize("final", [False, True], ids=["mid-block", "terminator"])
async def test_insert_tls_eof_reads_server_outcome(setup, monkeypatch, final):
    case = setup()
    context = InsertContext("test", ["n"], [get_from_name("UInt8")], data=[(13,)])
    writes = []
    case.connection.engine.insert_data = writes.append
    case.connection.engine.finish_insert = lambda: writes.append("finish")

    def write(data):
        if writes and (not final or writes[-1] == "finish"):
            raise ssl.SSLEOFError("peer closed")

    monkeypatch.setattr(case.writer, "write", write)

    async def body():
        yield b"block"

    insert = asyncio.create_task(case.backend.execute_data_insert(context, QueryRuntime(), body(), None))
    try:
        await case.feed([("InsertSchema", (None, [("n", "UInt8")]))])

        async def uploading():
            while not writes or (final and writes[-1] != "finish"):
                await asyncio.sleep(0)

        await asyncio.wait_for(uploading(), 10)
        if final:
            await case.feed([("EndOfStream", None)])
            assert (await asyncio.wait_for(insert, 10))["written_rows"] == "1"
            assert writes == [b"block", "finish"]
        else:
            await case.feed([("Exception", (6, "DB::Exception", "bad insert"))])
            with pytest.raises(DatabaseError, match="bad insert") as raised:
                await asyncio.wait_for(insert, 10)
            assert raised.value.code == 6
            assert writes == [b"block"]
            assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
async def test_upload_yields_between_writes_and_suspends_read_deadline(setup, monkeypatch):
    case = setup(timeout=30)
    context = InsertContext("test", ["n"], [get_from_name("UInt8")], data=[(13,)])
    ticks = 0
    writes = []
    producer_waiting = asyncio.Event()
    release_producer = asyncio.Event()
    finished = asyncio.Event()
    case.connection.engine.insert_data = lambda _: writes.append(ticks)
    case.connection.engine.finish_insert = finished.set
    queue_write = case.module.queue_insert_write
    pending_packet = True

    def queue_after_pending_packet(*args):
        nonlocal pending_packet
        if pending_packet:
            pending_packet = False
            return False
        return queue_write(*args)

    monkeypatch.setattr(case.module, "queue_insert_write", queue_after_pending_packet)

    async def counter():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    async def body():
        yield b"block"
        producer_waiting.set()
        await release_producer.wait()
        for _ in range(2):
            yield b"block"

    heartbeat = asyncio.create_task(counter())
    insert = asyncio.create_task(case.backend.execute_data_insert(context, QueryRuntime(), body(), None))
    try:
        await case.feed([("InsertSchema", (None, [("n", "UInt8")])), ("Progress", None)])
        await asyncio.wait_for(producer_waiting.wait(), 10)
        assert case.connection.response.timeout is None
        assert case.connection.read_timer is None
        release_producer.set()
        await asyncio.wait_for(finished.wait(), 10)
        await case.feed([("EndOfStream", None)])
        await asyncio.wait_for(insert, 10)
        assert writes[0] < writes[1] < writes[2]
    finally:
        heartbeat.cancel()
        insert.cancel()
        await asyncio.gather(heartbeat, insert, return_exceptions=True)
        await case.backend.close()


@pytest.mark.asyncio
async def test_insert_times_out_waiting_for_a_partial_packet(setup, monkeypatch):
    case = setup(timeout=30)
    context = InsertContext("test", ["n"], [get_from_name("UInt8")], data=[(13,)])
    case.connection.engine.insert_data = lambda _: None
    blocked = asyncio.Event()

    def queue_write(*_args):
        assert not blocked.is_set()
        case.backend._io_timeout = 0.05
        blocked.set()
        return False

    def retry():
        pytest.fail("Unexpected insert retry")

    async def body():
        yield b"block"

    monkeypatch.setattr(case.module, "queue_insert_write", queue_write)
    runtime = QueryRuntime(retryable=True, retries=1)
    insert = asyncio.create_task(case.backend.execute_data_insert(context, runtime, body(), retry))
    try:
        await case.feed([("InsertSchema", (None, [("n", "UInt8")]))])
        await asyncio.wait_for(blocked.wait(), 10)
        with pytest.raises(OperationalError, match="TCP read timed out: timed out") as error:
            await asyncio.wait_for(insert, 2)
        assert isinstance(error.value.__cause__, asyncio.TimeoutError)
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("caller_cancels", [False, True])
async def test_insert_stops_on_error_without_swallowing_cancellation(setup, caller_cancels):
    case = setup()
    context = InsertContext("test", ["n"], [get_from_name("UInt8")], data=[(13,)])
    writes = []
    case.connection.engine.insert_data = writes.append
    case.connection.engine.finish_insert = lambda: writes.append("finish")
    producer_waiting = asyncio.Event()
    producer_stopped = asyncio.Event()

    async def body():
        yield b"first"
        producer_waiting.set()
        try:
            await asyncio.Future()
        finally:
            producer_stopped.set()

    query = asyncio.create_task(case.backend.execute_data_insert(context, QueryRuntime(), body(), None))
    try:
        await asyncio.sleep(0)
        await case.feed([("InsertSchema", (None, [("n", "UInt8")]))])
        await asyncio.wait_for(producer_waiting.wait(), 10)
        if caller_cancels:
            query.cancel()
        await case.feed([("Exception", (6, "DB::Exception", "bad insert"))])
        with pytest.raises(asyncio.CancelledError if caller_cancels else DatabaseError):
            await asyncio.wait_for(query, 2)
        assert producer_stopped.is_set()
        assert writes == [b"first"]
        assert case.writer.aborted
    finally:
        await case.backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("threaded", [False, True])
async def test_force_close_wakes_decoder(setup, monkeypatch, threaded):
    case = setup()
    query = asyncio.create_task(case.query(streaming=True))
    await asyncio.sleep(0)
    await case.feed([("Data", _ROWS)])
    source = (await asyncio.wait_for(query, 2)).source
    assert await asyncio.to_thread(next, source.gen) == _ROWS
    waiting = Event()
    condition = case.backend._active.blocks._sync_not_empty
    wait = condition.wait

    def notify_waiting(timeout=None):
        waiting.set()
        return wait(timeout)

    monkeypatch.setattr(condition, "wait", notify_waiting)
    consumer = asyncio.create_task(asyncio.to_thread(list, source.gen))
    try:
        assert await asyncio.to_thread(waiting.wait, 10)
    finally:
        if threaded:
            await asyncio.to_thread(case.backend.force_close)
        else:
            case.backend.force_close()
    with pytest.raises(OperationalError, match="connection was closed"):
        await asyncio.wait_for(consumer, 2)
    assert case.writer.aborted


def test_force_close_on_closed_loop(setup):
    async def open_stream():
        case = setup()
        query = asyncio.create_task(case.query(streaming=True))
        await asyncio.sleep(0)
        await case.feed([("Data", _ROWS)])
        return case, (await asyncio.wait_for(query, 2)).source

    case, source = asyncio.run(open_stream())
    case.backend.force_close()
    assert case.backend._connection is case.backend._active is None
    with pytest.raises(OperationalError, match="connection was closed"):
        list(source.gen)


def test_closed_loop_releases_stale_stream_on_reuse(setup):
    async def open_stream():
        case = setup()
        query = asyncio.create_task(case.query(streaming=True))
        await case.feed([("Data", _ROWS)])
        return case, (await asyncio.wait_for(query, 10)).source

    case, source = asyncio.run(open_stream())
    blocks = case.backend._active.blocks

    async def reuse():
        try:
            exchange = await case.backend._acquire()
            assert case.backend._connection is None
            with pytest.raises(OperationalError, match="connection was closed"):
                next(source.gen)
            assert blocks.sync_q.get(block=False) is EOF_SENTINEL
            case.backend._release(exchange)
        finally:
            await case.backend.close()

    asyncio.run(reuse())
