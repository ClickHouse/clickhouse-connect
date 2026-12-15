import errno
import gc
import socket
import ssl
import struct
import sys
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from select import select
from threading import Event
from types import SimpleNamespace

import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import _tcpclient
from clickhouse_connect.driver._backend import tcp_sync, tcpcommon
from clickhouse_connect.driver._backend.httpcommon import parse_command_body
from clickhouse_connect.driver._backend.models import QueryRuntime
from clickhouse_connect.driver._backend.operations import CommandOp, QueryOp
from clickhouse_connect.driver._backend.tcp_sync import _TLS_WRITE_SIZE, TcpSyncBackend, _Connection
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.exceptions import (
    DatabaseError,
    DataError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    StreamClosedError,
    StreamFailureError,
)
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.rustcodec import _make_native_transform
from tests.helpers import TCP_UINT8_BLOCK as _ROWS

_FIXTURES = Path(__file__).resolve().parents[3] / "rust/ch-core-py/tests/fixtures/tcp"
_CERT_DIR = Path(__file__).resolve().parents[3] / ".docker/clickhouse/single_node_tls/certificates"
_BLOCK_INFO = b"\x01\x00\x02\xff\xff\xff\xff\x00"
_END = b"\x05"
_PING = _PONG = b"\x04"
_QUERY_ID = "query_13"


def _read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        assert chunk, f"Peer closed after {len(data)} of {size} bytes"
        data.extend(chunk)
    return data


def _string(value):
    data = value.encode() if isinstance(value, str) else value
    assert len(data) < 128
    return bytes((len(data),)) + data


def _block(row_count, *columns):
    payload = b"".join(_string(name) + _string(type_name) + b"\x00" + data for name, type_name, data in columns)
    return _BLOCK_INFO + bytes((len(columns), row_count)) + payload


def _data(block):
    return b"\x01\x00" + block


def _exception(code=47, message="Example error (version 26.8.1.2041)"):
    return b"\x02" + struct.pack("<i", code) + _string("DB::Exception") + _string(message) + b"\x00\x00"


def _script_hello(sock, engine, hello, handshake=True):
    outgoing = engine.take_output()
    assert _read_exact(sock, len(outgoing)) == outgoing
    if handshake:
        sock.sendall(hello)
        events, error = engine.feed(hello)
        assert error is None
        assert events[0][0] == "ServerHello"
        outgoing = engine.take_output()
        assert _read_exact(sock, len(outgoing)) == outgoing


_HEADER = _block(0, ("n", "UInt8", b""))
_EMPTY = _block(0)


@pytest.fixture
def server_hello():
    core = pytest.importorskip("_ch_core")
    if getattr(core, "TCP_API_VERSION", None) != 1:
        pytest.skip("Requires TCP binding API 1")
    return (_FIXTURES / "tcp_handshake_server_hello_rev54460.packet").read_bytes()


@pytest.fixture
def scripted(monkeypatch, server_hello):
    import _ch_core as core

    backend = TcpSyncBackend(
        host="example.test",
        port=9000,
        username="user_1",
        password="",
        connect_timeout=5,
        send_receive_timeout=2,
        client_name="scripted-peer",
        quota_key="quota_79",
        compression=False,
    )
    backend._builtin_settings = frozenset({"max_threads", "allow_experimental_analyzer", "readonly", "session_timezone"})
    sockets = deque()
    peer_tasks = []

    def open_socket(_backend, timeout):
        assert sockets, "Unexpected dial"
        return sockets.popleft()

    monkeypatch.setattr(TcpSyncBackend, "_open_socket", open_socket)

    with ThreadPoolExecutor() as threads:

        def peer(script, *, hello=server_hello, handshake=True, on_recv=None):
            local, remote = socket.socketpair()
            if on_recv is not None:

                class ObservedSocket(socket.socket):
                    def recv(self, *args):
                        received = on_recv(self)
                        if received is not None:
                            return received
                        return super().recv(*args)

                local = ObservedSocket(fileno=local.detach())
            remote.settimeout(4)
            sockets.append(local)

            def run():
                with remote:
                    engine = core.TcpConnection(**backend._hello)
                    _script_hello(remote, engine, hello, handshake)
                    script(remote, engine)

            future = threads.submit(run)
            peer_tasks.append(future)
            return future

        try:
            yield backend, peer
        finally:
            backend.close()
            while sockets:
                sockets.popleft().close()
            for future in peer_tasks:
                future.result(timeout=5)


def _request(sock, engine, sql, *, query_id=_QUERY_ID, settings=None, parameters=None, insert=False):
    if not engine.reusable:
        assert engine.feed(_END)[1] is None
    queue = engine.insert if insert else engine.query
    queue(sql, query_id, settings, parameters)
    expected = engine.take_output()
    offset = 0
    while offset < len(expected):
        received = sock.recv(len(expected) - offset)
        assert received, f"Connection closed before receiving {sql!r}"
        assert expected.startswith(received, offset), f"Unexpected packet for {sql!r} at byte {offset}"
        offset += len(received)


def _query(backend, sql="SELECT 13", *, retryable=False, retries=0, settings=None, database=None, streaming=True):
    runtime = QueryRuntime(database=database, settings={"query_id": _QUERY_ID, **(settings or {})}, retryable=retryable, retries=retries)
    return backend.execute_query(QueryContext(streaming=streaming), runtime, sql)


@pytest.fixture
def scripted_tls(server_hello):
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.minimum_version = ssl.TLSVersion.TLSv1_3
    server.load_cert_chain(_CERT_DIR / "server.crt", _CERT_DIR / "server.key")
    client = ssl.create_default_context(cafile=str(_CERT_DIR / "ca.crt"))
    peers = []
    with socket.create_server(("127.0.0.1", 0)) as listener, ThreadPoolExecutor(max_workers=1) as threads:
        listener.settimeout(4)
        backend = TcpSyncBackend(
            host="127.0.0.1",
            port=listener.getsockname()[1],
            username="user_1",
            password="",
            connect_timeout=3,
            send_receive_timeout=3,
            client_name="scripted-tls-peer",
            quota_key="",
            compression=False,
            ssl_context=client,
            server_host_name="server1.clickhouse.test",
        )

        def peer(script, *, wrap=True):
            def run():
                remote, _ = listener.accept()
                with remote:
                    remote.settimeout(4)
                    if wrap:
                        with server.wrap_socket(remote, server_side=True) as sock:
                            engine = backend._engine(**backend._hello)
                            _script_hello(sock, engine, server_hello)
                            script(sock, engine)
                    else:
                        script(remote, server)

            future = threads.submit(run)
            peers.append(future)
            return future

        try:
            yield backend, peer
        finally:
            backend.close()
            for future in peers:
                future.result(timeout=5)


@pytest.mark.parametrize("close_notify", [False, True], ids=["fin", "close-notify"])
def test_tcp_tls_reuses_connection_and_detects_peer_close(scripted_tls, close_notify):
    backend, peer = scripted_tls
    finish = Event()

    def respond(sock, engine):
        for sql in ("SELECT 13", "SELECT 79"):
            _request(sock, engine, sql)
            sock.sendall(_END)
        assert finish.wait(4)
        if close_notify:
            sock.setblocking(False)
            with suppress(ssl.SSLWantReadError):
                sock.unwrap().close()

    served = peer(respond)
    try:
        assert _query(backend).columns == []
        conn = backend._connection
        assert _query(backend, "SELECT 79").columns == []
        assert backend._connection is conn
    finally:
        finish.set()
    served.result(timeout=5)
    # The TCP FIN may still be in flight when the server thread returns.
    assert select([conn.sock], [], [], 4)[0]
    assert not backend._probe(conn, 3)


def test_tcp_tls_handshake_timeout(scripted_tls):
    backend, peer = scripted_tls
    backend._connect_timeout = 0.25

    def stall(sock, _context):
        assert sock.recv(5).startswith(b"\x16")
        while sock.recv(65536):
            pass

    peer(stall, wrap=False)
    with pytest.raises(OperationalError, match="TCP connect timed out") as error:
        _query(backend)
    assert isinstance(error.value.__cause__, TimeoutError)


def test_tcp_tls_certificate_failure_does_not_retry(scripted_tls, monkeypatch):
    backend, peer = scripted_tls
    backend._server_host_name = "localhost"
    dial = socket.create_connection
    calls = []

    def create_connection(*args, **kwargs):
        calls.append(1)
        return dial(*args, **kwargs)

    def reject(sock, context):
        with pytest.raises(ssl.SSLError):
            context.wrap_socket(sock, server_side=True)

    monkeypatch.setattr(socket, "create_connection", create_connection)
    peer(reject, wrap=False)
    with pytest.raises(OperationalError, match="TLS handshake") as error:
        _query(backend, retryable=True, retries=1)
    assert isinstance(error.value.__cause__, ssl.SSLCertVerificationError)
    assert len(calls) == 1


@pytest.mark.parametrize("operation", ["read", "write"])
def test_tcp_tls_record_failure_does_not_retry(scripted_tls, monkeypatch, operation):
    backend, peer = scripted_tls

    def wait_for_close(sock, engine):
        if operation == "read":
            _request(sock, engine, "SELECT 13")
        assert sock.recv(1) == b""

    peer(wait_for_close)
    backend.connect()
    sock = backend._connection.sock
    ssl_error = ssl.SSLError("TLS record failed")
    recv = sock.recv

    def fail_recv(size):
        if operation == "read" and sock.gettimeout() == 0:
            return recv(size)
        raise ssl_error

    def fail_send(_data):
        raise ssl_error

    def fail_dial(*_args, **_kwargs):
        pytest.fail("The backend redialed after a TLS error")

    if operation == "write":
        monkeypatch.setattr(sock, "send", fail_send)
    else:
        monkeypatch.setattr(sock, "recv", fail_recv)
    monkeypatch.setattr(socket, "create_connection", fail_dial)
    with pytest.raises(OperationalError, match=f"TCP TLS {operation} failed") as error:
        _query(backend, retryable=True, retries=1)
    assert error.value.__cause__ is ssl_error


@pytest.mark.parametrize("operation", ["write-eof", "handshake-eof", "probe-error"])
def test_tcp_tls_redials_after_disconnect(scripted_tls, monkeypatch, operation):
    backend, peer = scripted_tls

    if operation == "handshake-eof":

        def disconnect(sock, _context):
            hello = _read_exact(sock, 5)
            assert hello.startswith(b"\x16")
            _read_exact(sock, int.from_bytes(hello[3:], "big"))
            sock.shutdown(socket.SHUT_WR)

        peer(disconnect, wrap=False)
    else:

        def wait_for_close(sock, _engine):
            assert sock.recv(1) == b""

        peer(wait_for_close)
        backend.connect()
        sock = backend._connection.sock

        def fail_io(_arg):
            if operation == "write-eof":
                raise ssl.SSLEOFError("Peer disconnected during write")
            raise ssl.SSLError("Probe received an invalid TLS record")

        monkeypatch.setattr(sock, "send" if operation == "write-eof" else "recv", fail_io)

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    dial = socket.create_connection
    dials = 0
    expected_dials = 2 if operation == "handshake-eof" else 1

    def create_connection(*args, **kwargs):
        nonlocal dials
        dials += 1
        if dials == expected_dials:
            peer(respond)
        return dial(*args, **kwargs)

    monkeypatch.setattr(socket, "create_connection", create_connection)
    assert _query(backend, retryable=operation != "probe-error", retries=1).columns == []
    assert dials == expected_dials


def test_tcp_tls_close_preserves_state_for_blocked_reader(scripted_tls, monkeypatch):
    backend, peer = scripted_tls
    backend._io_timeout = 10
    requested = Event()
    reading = Event()

    def recv_with_tls_state(size):
        blocked_read = client_sock.gettimeout() != 0
        if blocked_read:
            reading.set()
        try:
            return recv(size)
        finally:
            if blocked_read:
                assert client_sock._sslobj is not None

    def stall(sock, engine):
        _request(sock, engine, "SELECT 13")
        requested.set()
        assert sock.recv(1) == b""

    peer(stall)
    backend.connect()
    client_sock = backend._connection.sock
    recv = client_sock.recv
    monkeypatch.setattr(client_sock, "recv", recv_with_tls_state)
    with ThreadPoolExecutor() as threads:
        query = threads.submit(_query, backend)
        try:
            assert requested.wait(4)
            assert reading.wait(4)
        finally:
            backend.close()
        with pytest.raises(OperationalError) as error:
            query.result(timeout=5)
        assert not isinstance(error.value.__cause__, TimeoutError)


def test_client_settings_run_once_per_connection(scripted):
    backend, peer = scripted
    backend.set_client_setting("max_threads", "3")
    backend.set_client_setting("max_block_size", "79")
    backend.set_client_setting("query_id", _QUERY_ID)

    def respond(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "SET `max_threads` = '3', `max_block_size` = '79'", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "USE `db_13`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 79")
        sock.sendall(_END)

    for _ in range(2):
        finished = peer(respond)
        assert _query(backend, database="db_13").columns == []
        assert _query(backend, "SELECT 79", database="db_13").columns == []
        finished.result(timeout=3)
        backend.close_connections()


def test_client_settings_failure_closes_connection(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "SET `max_threads` = 'invalid'", query_id="")
        sock.sendall(_exception(27))
        assert sock.recv(1) == b""

    closed = peer(respond)
    assert _query(backend).columns == []
    backend.set_client_setting("max_threads", "invalid")
    with pytest.raises(DatabaseError) as error:
        backend.connect()
    assert type(error.value) is DatabaseError
    assert error.value.code == 27
    closed.result(timeout=3)


def test_client_setting_update_runs_before_next_query(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "SET `max_threads` = '3'", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 79", settings=[("max_threads", "7")])
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    finished = peer(respond)
    assert _query(backend).columns == []
    backend.set_client_setting("max_threads", "3")
    assert _query(backend, "SELECT 79", settings={"max_threads": 7}).columns == []
    assert _query(backend).columns == []
    finished.result(timeout=3)


def test_per_call_setting_kinds(monkeypatch):
    monkeypatch.setattr(tcp_sync, "engine_factory", lambda: None)
    monkeypatch.setattr(TcpSyncBackend, "connect", lambda self: 54460)

    def execute(self, operation):
        if isinstance(operation, CommandOp):
            return "26.8.1.2041", "UTC"
        assert isinstance(operation, QueryOp)
        assert operation.text == "SELECT name, value, readonly, type FROM system.settings LIMIT 10000"
        return [
            {"name": name, "value": "1", "readonly": 0, "type": kind}
            for name, kind in (
                ("max_insert_block_size", "NonZeroUInt64"),
                ("max_insert_block_size_rows", "NonZeroUInt64"),
                ("max_threads", "MaxThreads"),
                ("readonly", "UInt64"),
                ("SQL_profile_79", "Custom"),
            )
        ]

    monkeypatch.setattr(_tcpclient.TcpClient, "_execute_operation", execute)
    client = _tcpclient.TcpClient("example.test", settings={"readonly": 2}, native_codec="python")
    runtime = QueryRuntime(
        settings={
            "max_threads": 13,
            "max_insert_block_size_rows": 79,
            "SQL_test_79": "value",
            "SQL_profile_79": "value",
            "unknown_test_79": "value",
            "database": "db_13",
            "query_id": _QUERY_ID,
            "session_id": "session_79",
        }
    )

    assert "SQL_profile_79" in client.server_settings
    assert client._backend._request_settings(runtime) == (
        "db_13",
        _QUERY_ID,
        [
            ("readonly", "2", "important"),
            ("max_threads", "13", "important"),
            ("max_insert_block_size_rows", "79", "important"),
            ("SQL_test_79", "value", "custom"),
            ("SQL_profile_79", "value", "custom"),
            ("unknown_test_79", "value", "custom"),
        ],
    )


def test_client_readonly_is_a_query_setting(scripted):
    backend, peer = scripted
    backend.set_client_setting("readonly", "1")

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13", settings=[("readonly", "1"), ("max_threads", "3")])
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13", settings=[("readonly", "0")])
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13", settings=[("readonly", "2")])
        sock.sendall(_END)

    peer(respond)
    assert _query(backend, settings={"max_threads": 3}).columns == []
    assert _query(backend, settings={"readonly": 0}).columns == []
    backend.set_client_setting("readonly", "2")
    assert _query(backend).columns == []


def test_reuses_connection_and_skips_header_and_empty_packets(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS) + b"\x03\x0d")
        sock.sendall(b"\x4f\x11\x13\x17\x1d\x03\x01\x02\x03\x04\x05\x06" + _data(_HEADER) + _data(_EMPTY) + _END)
        assert sock.recv(1) == _PING
        sock.sendall(_PONG)
        _request(sock, engine, "SELECT 79")
        sock.sendall(_data(_HEADER) + _data(_EMPTY) + _END)

    peer(respond)
    assert backend.connect() == 54460
    context = QueryContext()
    result = backend.execute_query(context, QueryRuntime(settings={"query_id": _QUERY_ID}), "SELECT 13")
    assert context.protocol_revision == 54460
    assert context.block_info
    assert result.response_tz_name == "UTC"
    assert list(result.source.gen) == [_ROWS]
    assert result.summary == {
        "query_id": _QUERY_ID,
        "read_rows": "14",
        "read_bytes": "81",
        "total_rows_to_read": "20",
        "written_rows": "23",
        "written_bytes": "28",
        "elapsed_ns": "35",
    }
    result.source.close()
    assert backend.ping()
    result = _query(backend, "SELECT 79")
    assert result.source is None
    assert result.columns == [{"name": "n", "type": "UInt8"}]


def test_settings_parameters_and_database_override(scripted):
    backend, peer = scripted
    parameter = "a\\t'b"

    def respond(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "SET `max_threads` = '79'", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "USE `db_79`", query_id="")
        sock.sendall(_END)
        _request(
            sock,
            engine,
            "SELECT {s:String}",
            settings=[("max_threads", "13"), ("allow_experimental_analyzer", "0"), ("session_timezone", "Japan")],
            parameters=[("s", parameter)],
        )
        sock.sendall(_data(_HEADER) + _END)
        _request(sock, engine, "USE `db_13`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        _request(sock, engine, "USE `system`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(respond)
    backend.set_client_setting("max_threads", "79")
    assert backend.get_client_setting("max_threads") == "79"
    context = QueryContext()
    context.bind_params = {"param_s": parameter}
    runtime = QueryRuntime(
        database="db_13",
        settings={
            "query_id": _QUERY_ID,
            "database": "db_79",
            "max_threads": 13,
            "allow_experimental_analyzer": False,
            "session_timezone": "Japan",
            "session_id": "session_13",
            "enable_http_compression": True,
        },
    )
    result = backend.execute_query(context, runtime, "SELECT {s:String}")
    assert result.response_tz_name == "Japan"
    assert result.summary["query_id"] == _QUERY_ID
    assert _query(backend, database="db_13").columns == []
    assert _query(backend).columns == []


@pytest.mark.parametrize("end_session", [False, True], ids=["redial", "close"])
def test_session_database_on_redial(scripted, end_session):
    backend, peer = scripted
    identifier = r"`fallback_\x64b`"
    user_use = f"USE /* note */ {identifier}"

    def select_fallback(sock, engine):
        _request(sock, engine, user_use)
        sock.sendall(_END)

    def redial(sock, engine):
        if not end_session:
            _request(sock, engine, "SELECT currentDatabase()", query_id="")
            sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
            _request(sock, engine, f"USE {identifier}", query_id="")
            sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(select_fallback)
    assert _query(backend, user_use).columns == []
    (backend.close if end_session else backend.close_connections)()
    peer(redial)
    assert _query(backend).columns == []


def test_database_override_on_redial_uses_one_database(scripted):
    backend, peer = scripted

    def select_fallback(sock, engine):
        _request(sock, engine, "USE fallback_db")
        sock.sendall(_END)

    def redial(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "USE `client_db`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        _request(sock, engine, "USE `fallback_db`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(select_fallback)
    assert _query(backend, "USE fallback_db").columns == []
    backend.close_connections()
    peer(redial)
    assert _query(backend, database="client_db").columns == []
    assert _query(backend).columns == []


def test_failed_session_database_replay_clears_fallback(scripted, caplog):
    backend, peer = scripted

    def select_fallback(sock, engine):
        _request(sock, engine, "USE missing_db")
        sock.sendall(_END)
        _request(sock, engine, "USE other_missing_db")
        sock.sendall(_exception(81))

    def fail_replay(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "USE `missing_db`", query_id="")
        sock.sendall(_exception(81))
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(select_fallback)
    assert _query(backend, "USE missing_db").columns == []
    with pytest.raises(DatabaseError):
        _query(backend, "USE other_missing_db")
    backend.close_connections()
    peer(fail_replay)
    with pytest.raises(DatabaseError) as error:
        _query(backend, retryable=True, retries=1)
    assert type(error.value) is DatabaseError
    assert error.value.code == 81
    assert sum("missing_db" in record.getMessage() for record in caplog.records if record.levelname == "WARNING") == 1
    assert _query(backend).columns == []


def test_command_renders_tsv_rows(scripted):
    backend, peer = scripted
    header = _block(0, ("s", "String", b""), ("n", "Nullable(UInt8)", b""))
    value = b"a\b\f\n\r\t\0\\'\""
    rows = _block(2, ("s", "String", _string(value) + _string("0013")), ("n", "Nullable(UInt8)", b"\x01\x00\x00\x4f"))
    sql = "SELECT s, n FROM test"

    def respond(sock, engine):
        _request(sock, engine, sql)
        sock.sendall(_data(header) + _data(rows) + _END)

    peer(respond)
    result = backend.execute_command(sql, {}, None, None, QueryRuntime(settings={"query_id": _QUERY_ID}), None)
    assert result.result_format == "TabSeparated"
    assert result.body == b"a\\b\\f\\n\\r\\t\\0\\\\\\'\"\t\\N\n0013\t79\n"
    assert parse_command_body(result.body) == [r"a\b\f\n\r\t\0\\\'" + '"', "\\N\n0013", "79"]


@pytest.mark.parametrize("method", ["query", "command"])
@pytest.mark.parametrize("needs_data", [False, True])
def test_insert_text_routes_to_insert_and_rejects_schema_requests(scripted, method, needs_data):
    backend, peer = scripted
    sql = "/* text insert */ INSERT INTO test VALUES" + ("" if needs_data else " (13)")
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})

    def respond(sock, engine):
        _request(sock, engine, sql, insert=True)
        sock.sendall(_data(_HEADER) if needs_data else _END)
        if needs_data:
            assert sock.recv(1) == b""

    def execute():
        if method == "query":
            return backend.execute_query(QueryContext(), runtime, sql)
        return backend.execute_command(sql, {}, None, None, runtime, None)

    peer(respond)
    if needs_data:
        with pytest.raises(ProgrammingError, match=r"insert\(\)"):
            execute()
    else:
        assert execute().summary == {"query_id": _QUERY_ID}


@pytest.mark.parametrize("show_error,message", [(False, "The ClickHouse server returned an error"), ("scrub", "Code: 47. Example error")])
def test_server_error_before_data_can_reuse_connection(scripted, show_error, message):
    backend, peer = scripted
    backend.show_clickhouse_errors = show_error

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_exception())
        _request(sock, engine, "SELECT 79")
        sock.sendall(_END)

    peer(respond)
    with pytest.raises(DatabaseError, match=message) as error:
        _query(backend, retryable=True, retries=2)
    assert type(error.value) is DatabaseError
    assert error.value.code == 47
    assert error.value.name is None
    assert str(error.value) == message
    assert _query(backend, "SELECT 79").summary == {"query_id": _QUERY_ID}


@pytest.mark.parametrize(
    "name,minor,retired",
    [("limit", 6, True), ("limit", 7, False), ("value", 6, False)],
    ids=["setting-26.6", "setting-26.7", "non-setting-26.6"],
)
def test_packet_read_error_connection_reuse(scripted, server_hello, name, minor, retired):
    backend, peer = scripted
    backend._builtin_settings = frozenset({"limit"})
    sql = f"SELECT {{{name}:UInt32}}"
    server_hello = server_hello.replace(b"ClickHouse\x1a\x08", b"ClickHouse\x1a" + bytes([minor]), 1)

    def reject(sock, engine):
        _request(sock, engine, sql, parameters=[(name, "13")])
        sock.sendall(_exception(467, "Cannot parse query parameter"))
        if not retired:
            respond(sock, engine)

    def respond(sock, engine):
        _request(sock, engine, "SELECT 79")
        sock.sendall(_END)

    peer(reject, hello=server_hello)
    with pytest.raises(DatabaseError, match="Cannot parse query parameter") as error:
        backend.execute_query(QueryContext(sql, parameters={name: 13}), QueryRuntime(settings={"query_id": _QUERY_ID}), sql)
    assert type(error.value) is DatabaseError
    assert error.value.code == 467
    if retired:
        assert backend._connection is None
        peer(respond)
    assert _query(backend, "SELECT 79").summary == {"query_id": _QUERY_ID}


@pytest.mark.parametrize("streaming,error_type", [(True, StreamFailureError), (False, DatabaseError)])
def test_server_error_after_data_preserves_prior_blocks(scripted, streaming, error_type):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS) + _exception())
        assert sock.recv(1) == _PING
        sock.sendall(_PONG)

    peer(respond)
    result = _query(backend, streaming=streaming)
    assert next(result.source.gen) == _ROWS
    with pytest.raises(error_type, match="Example error") as error:
        next(result.source.gen)
    assert type(error.value) is error_type
    assert error.value.code == 47
    assert backend.ping()


def test_setting_error_closes_connection(scripted):
    backend, peer = scripted

    def invalid(sock, engine):
        _request(sock, engine, "SELECT 13", settings=[("wrong_setting", "1", "custom")])
        sock.sendall(_exception(115))
        assert sock.recv(1) == b""

    def pong(sock, _engine):
        assert sock.recv(1) == _PING
        sock.sendall(_PONG)

    peer(invalid)
    peer(pong)
    with pytest.raises(DatabaseError) as error:
        _query(backend, settings={"wrong_setting": True})
    assert error.value.code == 115
    assert backend.ping()


@pytest.mark.parametrize("hello_first", [False, True])
def test_server_exception_during_or_after_hello(scripted, server_hello, hello_first):
    backend, peer = scripted

    def respond(sock, _engine):
        sock.sendall((server_hello if hello_first else b"") + _exception(516))
        assert sock.recv(1) == b""

    peer(respond, handshake=False)
    with pytest.raises(DatabaseError) as error:
        backend.connect()
    assert error.value.code == 516


def test_old_revision_is_rejected_before_addendum(scripted, server_hello):
    backend, peer = scripted

    def respond(sock, _engine):
        sock.sendall(server_hello.replace(b"\xdc\xa9\x03", b"\xbb\xa9\x03"))
        assert sock.recv(1) == b""

    peer(respond, handshake=False)
    with pytest.raises(OperationalError, match="54460"):
        backend.connect()


def test_idle_liveness_delivers_server_exception(scripted):
    backend, peer = scripted
    sent = Event()

    def respond(sock, _engine):
        sock.sendall(_exception(209))
        sent.set()
        assert sock.recv(1) == b""

    peer(respond)
    backend.connect()
    assert sent.wait(3)
    with pytest.raises(DatabaseError) as error:
        _query(backend, retryable=True, retries=2)
    assert error.value.code == 209


def test_idle_eof_reconnects_before_sending(scripted):
    backend, peer = scripted
    first = peer(lambda _sock, _engine: None)

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(respond)
    backend.connect()
    first.result(timeout=3)
    assert _query(backend).summary == {"query_id": _QUERY_ID}


@pytest.mark.parametrize(
    "response,retryable,retries,will_retry",
    [(b"", True, 1, True), (b"\x03", True, 1, False), (b"", False, 1, False), (b"", True, -1, False)],
)
def test_retries_only_read_only_requests_before_any_response(scripted, response, retryable, retries, will_retry):
    backend, peer = scripted

    def disconnect(sock, engine):
        _request(sock, engine, "SELECT 13")
        if response:
            sock.sendall(response)

    def recover(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(disconnect)
    if will_retry:
        peer(recover)
        assert _query(backend, retryable=retryable, retries=retries).summary == {"query_id": _QUERY_ID}
    else:
        with pytest.raises(OperationalError):
            _query(backend, retryable=retryable, retries=retries)


@pytest.mark.parametrize("drop_at", ["SELECT currentDatabase()", "SET `max_threads` = '3'"])
def test_retries_transport_failure_during_setup(scripted, drop_at):
    backend, peer = scripted
    backend.set_client_setting("max_threads", "3")
    default = _data(_block(1, ("db", "String", _string("system")))) + _END

    def disconnect(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        if drop_at != "SELECT currentDatabase()":
            sock.sendall(default)
            _request(sock, engine, drop_at, query_id="")

    def recover(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(default)
        _request(sock, engine, "SET `max_threads` = '3'", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(disconnect)
    peer(recover)
    assert _query(backend, retryable=True, retries=1).summary == {"query_id": _QUERY_ID}


def test_quota_key_setting_moves_to_hello(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        assert sock.recv(1) == b""

    closed = peer(respond)
    assert _query(backend).columns == []
    with pytest.raises(NotSupportedError, match="quota_key"):
        _query(backend, settings={"quota_key": "quota_13"})
    backend.set_client_setting("quota_key", "quota_13")
    assert backend.get_client_setting("quota_key") == "quota_13"
    peer(respond)
    assert _query(backend).columns == []
    closed.result(timeout=3)


@pytest.mark.parametrize("response", [_END + b"\x7f", _exception() + b"\x7f"])
def test_parse_error_after_terminal_packet_closes_connection(scripted, response):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(response)
        assert sock.recv(1) == b""

    closed = peer(respond)
    with pytest.raises(OperationalError):
        _query(backend, retryable=True, retries=1)
    closed.result(timeout=3)


@pytest.mark.parametrize(
    "block,error_type",
    [(b"\x07" + _ROWS[1:], DataError), (_ROWS.replace(b"UInt8\x00", b"UInt8\x01"), NotSupportedError)],
)
def test_native_layout_errors_preserve_prior_blocks(scripted, block, error_type):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS) + _data(block))
        assert sock.recv(1) == b""

    closed = peer(respond)
    result = _query(backend)
    assert next(result.source.gen) == _ROWS
    with pytest.raises(error_type):
        next(result.source.gen)
    closed.result(timeout=3)


def test_ping_times_out_and_closes_connection(scripted):
    backend, peer = scripted

    def stall(sock, _engine):
        assert sock.recv(1) == _PING
        assert sock.recv(1) == b""

    closed = peer(stall)
    backend.connect()
    assert not backend.ping(timeout=0.1)
    closed.result(timeout=3)


def test_handshake_uses_connect_timeout(scripted):
    backend, peer = scripted
    backend._connect_timeout = 0.05
    timeouts = []

    def stall(sock, _engine):
        assert sock.recv(1) == b""

    closed = peer(stall, handshake=False, on_recv=lambda sock: timeouts.append(sock.gettimeout()))
    with pytest.raises(OperationalError, match="TCP read timed out"):
        backend.connect()
    assert timeouts == [0.05]
    closed.result(timeout=3)


@pytest.mark.parametrize("abandon", ["close", "gc"])
def test_abandoned_source_closes_its_connection(scripted, abandon):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS))
        assert sock.recv(1) == b""

    closed = peer(respond)
    result = _query(backend)
    with pytest.raises(ProgrammingError, match="still open"):
        _query(backend)
    if abandon == "close":
        result.source.close()
    else:
        del result
        gc.collect()
    closed.result(timeout=3)


def test_close_interrupts_read_and_stale_source_cannot_close_replacement(scripted):
    backend, peer = scripted
    backend._io_timeout = 10
    armed = Event()
    in_recv = Event()

    def observe_read(_sock):
        if armed.is_set():
            in_recv.set()

    def stall(sock, engine):
        sock.settimeout(10)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS))
        assert sock.recv(1) == b""

    def respond(sock, engine):
        _request(sock, engine, "SELECT 79")
        sock.sendall(_data(_HEADER) + _data(_ROWS) + _END)
        assert sock.recv(1) == _PING
        sock.sendall(_PONG)

    closed = peer(stall, on_recv=observe_read)
    peer(respond)
    stale = _query(backend)
    assert next(stale.source.gen) == _ROWS
    armed.set()
    with ThreadPoolExecutor() as threads:
        reading = threads.submit(next, stale.source.gen)
        assert in_recv.wait(5)
        backend.close_connections()
        backend.close()
        replacement = _query(backend, "SELECT 79")
        stale.source.close()
        with pytest.raises(OperationalError):
            reading.result(timeout=5)
        closed.result(timeout=5)
        assert list(replacement.source.gen) == [_ROWS]
        replacement.source.close()
        assert backend.ping()


@pytest.mark.parametrize("streaming", [False, True], ids=["query", "stream"])
def test_close_connections_retires_active_query(scripted, streaming):
    backend, peer = scripted
    backend._io_timeout = 10
    armed = Event()
    reading = Event()
    finish = Event()
    last_rows = _block(1, ("n", "UInt8", b"\x4f"))

    def observe_read(_sock):
        if armed.is_set():
            reading.set()

    def respond(sock, engine):
        sock.settimeout(10)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS))
        assert finish.wait(10)
        sock.sendall(_data(last_rows) + _END)
        assert sock.recv(1) == b""

    def redial(sock, engine):
        _request(sock, engine, "SELECT 79")
        sock.sendall(_END)

    def consume():
        result = _query(backend, streaming=streaming)
        try:
            assert next(result.source.gen) == _ROWS
            armed.set()
            return list(result.source.gen)
        finally:
            result.source.close()

    closed = peer(respond, on_recv=observe_read)
    with ThreadPoolExecutor() as threads:
        query = threads.submit(consume)
        try:
            assert reading.wait(10)
            threads.submit(backend.close_connections).result(timeout=10)
            assert not query.done()
        finally:
            finish.set()
        assert query.result(timeout=10) == [last_rows]
    closed.result(timeout=5)
    peer(redial)
    assert _query(backend, "SELECT 79").columns == []


def test_close_connections_closes_idle_connection(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)
        assert sock.recv(1) == b""

    closed = peer(respond)
    assert _query(backend).columns == []
    backend.close_connections()
    closed.result(timeout=5)


def test_stream_keeps_exchange_after_read_ahead_reaches_end(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _data(_ROWS) + _END)
        assert sock.recv(1) == _PING
        sock.sendall(_PONG)

    peer(respond)
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    result = backend.execute_query(QueryContext(streaming=True), runtime, "SELECT 13")
    assert list(result.source.gen) == [_ROWS]
    assert not backend.ping()
    result.source.close()
    assert backend.ping()


def test_rejects_unsupported_inputs_before_dialing(scripted):
    backend, _ = scripted
    with pytest.raises(NotSupportedError, match="HTTP"):
        _query(backend, b"SELECT '\xff'")
    with pytest.raises(NotSupportedError, match="does not support the role setting"):
        _query(backend, settings={"role": "default"})


def test_non_stream_query_hands_off_live_blocks_and_releases_at_end(scripted, monkeypatch):
    backend, peer = scripted
    backend._io_timeout = 15
    reading = Event()
    release = Event()
    waiting = Event()
    wait = backend._state.wait

    def observe_wait():
        waiting.set()
        assert wait(5), "Non-stream exchange did not release"

    monkeypatch.setattr(backend._state, "wait", observe_wait)

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS))
        assert release.wait(10)
        sock.sendall(b"\x03\x02\x04\x02\x00\x00\x00" + _END)
        if waiting.is_set():
            _request(sock, engine, "SELECT 79")
            sock.sendall(_END)

    peer(respond)

    def consume():
        result = _query(backend, streaming=False)
        assert next(result.source.gen) == _ROWS
        reading.set()
        assert list(result.source.gen) == []
        return result

    with ThreadPoolExecutor() as threads:
        first = threads.submit(consume)
        try:
            assert reading.wait(5)
            second = threads.submit(_query, backend, "SELECT 79")
            assert waiting.wait(5)
        finally:
            release.set()
        result = first.result(timeout=5)
        assert second.result(timeout=5).columns == []
    assert result.summary["read_rows"] == "2"


@pytest.mark.parametrize("during_drain", [False, True], ids=["parse", "drain"])
def test_parse_failure_releases_non_stream_exchange(scripted, monkeypatch, during_drain):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS))
        assert sock.recv(1) == b""

    closed = peer(respond)
    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", lambda **_kwargs: backend)
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_args: None)
    client = _tcpclient.TcpClient("example.test", native_codec="python")
    sources = []

    def blocks():
        yield [[13, 79]]
        raise RuntimeError("drain failed")

    def parse(source, _context):
        # Keep the buffer alive until the peer observes close.
        sources.append(source)
        if during_drain:
            return QueryResult(block_gen=blocks(), source=source)
        raise KeyboardInterrupt("decode failed")

    monkeypatch.setattr(client, "_transform", SimpleNamespace(parse_response=parse))
    error_type, message = (RuntimeError, "drain failed") if during_drain else (KeyboardInterrupt, "decode failed")
    with pytest.raises(error_type, match=message) as error:
        client.query("SELECT 13", settings={"query_id": _QUERY_ID})
    assert type(error.value) is error_type
    closed.result(timeout=3)


def test_query_error_after_header_is_database_error(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_HEADER) + _exception())

    peer(respond)
    with pytest.raises(DatabaseError) as error:
        _query(backend)
    assert type(error.value) is DatabaseError


def test_read_timeout_does_not_retry(scripted):
    backend, peer = scripted
    backend._io_timeout = 0.05

    def stall(sock, engine):
        _request(sock, engine, "SELECT 13")
        assert sock.recv(1) == b""

    closed = peer(stall)
    with pytest.raises(OperationalError, match="timed out") as error:
        _query(backend, retryable=True, retries=1)
    assert type(error.value) is OperationalError
    closed.result(timeout=3)


@pytest.mark.parametrize("failure", [ConnectionRefusedError, TimeoutError])
def test_dial_errors_at_public_boundaries(scripted, monkeypatch, failure):
    backend, _ = scripted
    calls = []

    def fail(_backend, _timeout):
        calls.append(1)
        raise failure("dial failed")

    monkeypatch.setattr(TcpSyncBackend, "_open_socket", fail)
    with pytest.raises(OperationalError, match="dial failed") as error:
        backend.connect()
    assert type(error.value) is OperationalError
    assert len(calls) == 1
    calls.clear()
    with pytest.raises(OperationalError, match="dial failed") as error:
        _query(backend, retryable=True, retries=1)
    assert type(error.value) is OperationalError
    assert len(calls) == (1 if failure is TimeoutError else 2)
    assert not backend.ping()


def test_write_timeout_does_not_retry(scripted):
    backend, peer = scripted

    def wait_for_close(sock, _engine):
        assert sock.recv(1) == b""

    closed = peer(wait_for_close)
    backend.connect()
    conn = backend._connection
    sock = conn.sock

    class Stalled:
        def __getattr__(self, name):
            return getattr(sock, name)

        def send(self, _data):
            raise TimeoutError("timed out")

    conn.sock = Stalled()
    with pytest.raises(OperationalError, match="write timed out") as error:
        _query(backend, retryable=True, retries=1)
    assert type(error.value) is OperationalError
    closed.result(timeout=3)


@pytest.mark.parametrize("transport", ["scripted", "scripted_tls"], ids=["tcp", "tls"])
def test_partial_writes_send_the_full_request(request, monkeypatch, transport):
    backend, peer = request.getfixturevalue(transport)
    request_size = 2 * _TLS_WRITE_SIZE if transport == "scripted_tls" else 64 * 1024
    sql = "SELECT 13 /* " + "x" * request_size + " */"

    def respond(sock, engine):
        _request(sock, engine, sql)
        sock.sendall(_END)

    if transport == "scripted":
        # The hook gives the client a socket subclass with a writable send attribute.
        peer(respond, on_recv=lambda _: None)
    else:
        peer(respond)
    backend.connect()
    sock = backend._connection.sock
    send = sock.send
    writes = []

    def write(data):
        writes.append(len(data))
        return send(data[:4096])

    monkeypatch.setattr(sock, "send", write)
    assert _query(backend, sql).summary == {"query_id": _QUERY_ID}
    assert len(writes) > 1
    if transport == "scripted_tls":
        assert max(writes) <= _TLS_WRITE_SIZE


@pytest.mark.parametrize("pong", [True, False], ids=["reuse", "redial"])
def test_idle_connection_is_pinged_before_reuse(scripted, pong):
    backend, peer = scripted
    backend._io_timeout = 13

    def respond(sock, engine):
        assert _read_exact(sock, len(_PING)) == _PING
        if pong:
            sock.sendall(_PONG)
            answer(sock, engine)

    def answer(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(respond)
    backend.connect()
    conn = backend._connection
    conn.last_used = float("-inf")
    if not pong:
        peer(answer)

    assert _query(backend).summary == {"query_id": _QUERY_ID}
    assert (backend._connection is conn) == pong
    if pong:
        assert conn.sock.gettimeout() == 13


@pytest.mark.parametrize("timeout", [False, True])
def test_database_switch_failure(scripted, timeout):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        database = "db_79" if timeout else "13"
        _request(sock, engine, f"USE `{database}`", query_id="")
        if timeout:
            assert sock.recv(1) == b""
        else:
            sock.sendall(_exception(81))

    def stall(_sock):
        conn = backend._connection
        if timeout and conn is not None and conn.default_database is not None:
            raise TimeoutError("timed out")

    closed = peer(respond, on_recv=stall)
    if timeout:
        with pytest.raises(OperationalError, match="timed out") as error:
            _query(backend, database="db_79", retryable=True, retries=1)
        assert type(error.value) is OperationalError
    else:
        with pytest.raises(DatabaseError) as error:
            _query(backend, settings={"database": 13})
        assert type(error.value) is DatabaseError
        assert error.value.code == 81
    closed.result(timeout=3)


def test_insert_is_not_retried_even_if_runtime_is_retryable(scripted):
    backend, peer = scripted
    sql = "INSERT INTO target VALUES (13)"

    def disconnect(sock, engine):
        _request(sock, engine, sql, insert=True)

    peer(disconnect)
    with pytest.raises(OperationalError) as error:
        _query(backend, sql, retryable=True, retries=1)
    assert type(error.value) is OperationalError


@pytest.mark.parametrize(
    "failure,pipelined",
    [
        ("schema", False),
        ("serialization", False),
        ("transport", False),
        ("transport-after-serialization", False),
        pytest.param("interrupt", False, id="interrupt-wait"),
        pytest.param("interrupt", True, id="interrupt-pipelined"),
    ],
)
def test_data_insert_closes_without_terminator_or_retry(scripted, failure, pipelined):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    context._fresh_insert_schema = pipelined
    serialized_error = DataError("Unable to write the second block")
    interrupt = KeyboardInterrupt()
    parameters = [("value", "79")]

    def respond(sock, engine):
        _request(
            sock,
            engine,
            "INSERT INTO target (`n`) FORMAT Native",
            settings=[("max_threads", "1"), ("SQL_note", "it's", "custom")],
            parameters=parameters,
            insert=True,
        )
        if failure == "transport":
            return
        header = _block(0, ("other", "UInt8", b"")) if failure == "schema" else _HEADER
        if not pipelined:
            sock.sendall(_data(header))
        if failure in ("serialization", "transport-after-serialization", "interrupt"):
            assert _read_exact(sock, len(_ROWS) + 2) == b"\x02\x00" + _ROWS
        if failure != "transport-after-serialization":
            assert sock.recv(1) == b""

    def body():
        assert failure not in ("schema", "transport"), "Upload began without a valid schema"
        yield _ROWS
        context.insert_exception = serialized_error
        if failure == "interrupt":
            raise interrupt
        if failure == "transport-after-serialization":
            closed.result(timeout=3)
            yield _ROWS

    def retry_body():
        pytest.fail("The insert body must not be rebuilt")

    closed = peer(respond)
    runtime = QueryRuntime(
        settings={"query_id": _QUERY_ID, "max_threads": "1", "SQL_note": "it's", "param_value": "79"}, retryable=True, retries=2
    )
    error_type = {
        "schema": ProgrammingError,
        "serialization": DataError,
        "transport": OperationalError,
        "transport-after-serialization": DataError,
        "interrupt": KeyboardInterrupt,
    }[failure]
    with pytest.raises(error_type) as error:
        backend.execute_data_insert(context, runtime, body(), retry_body)
    if error_type is DataError:
        assert error.value is serialized_error
    if error_type is KeyboardInterrupt:
        assert error.value is interrupt
        assert backend._connection is None
    assert context.insert_exception is None
    closed.result(timeout=3)


@pytest.mark.parametrize("failure", ["server", "read-error", "write-timeout", "network-down"])
def test_data_insert_handles_write_failure(scripted, monkeypatch, failure):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    packet = b"\x02\x00" + _ROWS
    writing_second_block = Event()
    recovery_read = False

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        sock.sendall(_data(_HEADER))
        assert _read_exact(sock, len(packet)) == packet
        assert writing_second_block.wait(timeout=3)
        if failure == "network-down":
            assert sock.recv(1) == b""
            return
        sock.sendall(_exception(6))

    def recv(sock):
        nonlocal recovery_read
        if writing_second_block.is_set() and sock.gettimeout() != 0:
            recovery_read = True
            if failure == "read-error":
                raise ConnectionResetError("recovery read failed")

    closed = peer(respond, on_recv=recv)
    backend.connect()
    sock = backend._connection.sock
    send = sock.send
    first_block_sent = False

    def write(data):
        nonlocal first_block_sent
        if data == packet:
            if first_block_sent:
                if failure == "server":
                    # The server error takes precedence over a recorded serialization error.
                    context.insert_exception = DataError("Unable to write another block")
                writing_second_block.set()
                if failure == "network-down":
                    sock.settimeout(1)
                    raise OSError(errno.ENETDOWN, "Network is down")
                closed.result(timeout=3)
                if failure == "write-timeout":
                    raise TimeoutError("write stalled")
                raise BrokenPipeError("peer closed during write")
            first_block_sent = True
        return send(data)

    monkeypatch.setattr(sock, "send", write)
    error_type = DatabaseError if failure == "server" else OperationalError
    with pytest.raises(error_type) as error:
        backend.execute_data_insert(context, runtime, iter([_ROWS, _ROWS]), lambda: pytest.fail("Unexpected retry"))
    if failure == "server":
        assert error.value.code == 6
    elif failure == "read-error":
        assert isinstance(error.value.__cause__, BrokenPipeError)
    elif failure == "network-down":
        assert error.value.__cause__.errno == errno.ENETDOWN
        assert not recovery_read
    else:
        assert str(error.value) == "TCP write timed out: write stalled"
    assert context.insert_exception is None
    assert backend._connection is None


def test_data_insert_reports_success_after_terminator_write_error(scripted, monkeypatch):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    terminator = b"\x02\x00" + _EMPTY

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        sock.sendall(_data(_HEADER))
        assert _read_exact(sock, len(_ROWS) + 2) == b"\x02\x00" + _ROWS
        assert _read_exact(sock, len(terminator)) == terminator
        sock.sendall(_END)
        assert sock.recv(1) == b""

    closed = peer(respond, on_recv=lambda sock: None)
    backend.connect()
    sock = backend._connection.sock
    send = sock.send

    def write(data):
        sent = send(data)
        if bytes(data) == terminator:
            raise BrokenPipeError("peer closed after the terminator")
        return sent

    monkeypatch.setattr(sock, "send", write)
    summary = backend.execute_data_insert(context, runtime, iter([_ROWS]), lambda: pytest.fail("Unexpected retry"))
    assert summary == {"written_rows": "2", "query_id": _QUERY_ID}
    assert backend._connection is None
    closed.result(timeout=3)


def test_data_insert_pre_schema_error_keeps_connection(scripted):
    backend, peer = scripted
    context = InsertContext("missing_table", ["n"], [get_from_name("UInt8")], data=[(13,)])
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO missing_table (`n`) FORMAT Native", insert=True)
        sock.sendall(_exception(60, "Table does not exist"))
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(respond)
    backend.connect()
    conn = backend._connection
    with pytest.raises(DatabaseError) as error:
        backend.execute_data_insert(context, runtime, iter([_ROWS]), lambda: pytest.fail("Unexpected retry"))
    assert error.value.code == 60
    assert backend._connection is conn
    assert _query(backend).summary == {"query_id": _QUERY_ID}


@pytest.mark.parametrize("outcome", ["success", "mismatch", "exception", "exception-before-data", "write-error", "backpressure", "end"])
def test_data_insert_pipelines_upload(scripted, monkeypatch, outcome):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    context._fresh_insert_schema = True
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    query_received = Event()
    blocked = Event()
    packet = b"\x02\x00" + _ROWS
    terminator = b"\x02\x00" + _EMPTY

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        query_received.set()
        if outcome == "backpressure":
            assert blocked.wait(timeout=2)
        elif outcome != "exception-before-data":
            assert _read_exact(sock, len(packet)) == packet
        if outcome in ("success", "mismatch"):
            assert _read_exact(sock, len(packet)) == packet
            assert _read_exact(sock, len(terminator)) == terminator
            schema = _HEADER if outcome == "success" else _block(0, ("other", "UInt16", b""))
            sock.sendall(_data(schema) + _END)
            return
        response = _END if outcome == "end" else _exception(60, "Table does not exist")
        sock.sendall(response)
        assert sock.recv(1) == b""

    closed = peer(respond, on_recv=lambda _: None)
    backend.connect()
    conn = backend._connection
    if outcome in ("write-error", "backpressure"):
        send = conn.sock.send

        def write(data):
            if outcome == "backpressure" and bytes(data) == packet:
                blocked.set()
                raise BlockingIOError("send buffer is full")
            sent = send(data)
            if outcome == "write-error" and bytes(data) == packet:
                raise BrokenPipeError("peer closed during the upload")
            return sent

        monkeypatch.setattr(conn.sock, "send", write)

    def body():
        assert query_received.wait(timeout=2)
        if outcome != "exception-before-data":
            yield _ROWS
        if outcome in ("exception", "exception-before-data", "end"):
            # Wait until the peer has replied, without reading the reply here.
            assert select([conn.sock], [], [], 2)[0]
        yield _ROWS

    def execute():
        return backend.execute_data_insert(context, runtime, body(), lambda: pytest.fail("Unexpected retry"))

    if outcome in ("success", "mismatch"):
        assert execute()["written_rows"] == "2"
        assert backend._connection is conn
    else:
        error_type, match = (
            (OperationalError, "ended before the server sent a schema") if outcome == "end" else (DatabaseError, "Table does not exist")
        )
        with pytest.raises(error_type, match=match):
            execute()
        assert backend._connection is None
    closed.result(timeout=3)


@pytest.mark.parametrize("transport", ["scripted", "scripted_tls"], ids=["tcp", "tls"])
def test_pipelined_insert_resumes_partial_write(request, monkeypatch, transport):
    backend, peer = request.getfixturevalue(transport)
    tls = transport == "scripted_tls"
    value = b"x" * (_TLS_WRITE_SIZE + 1)
    type_name = f"FixedString({len(value)})"
    context = InsertContext("target", ["n"], [get_from_name(type_name)], data=[(value,), (value,)])
    context._fresh_insert_schema = True
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    block = _block(2, ("n", type_name, value + value))
    packet = b"\x02\x00" + block
    terminator = b"\x02\x00" + _EMPTY

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        assert _read_exact(sock, 1) == packet[:1]
        sock.sendall(_data(_block(0, ("n", type_name, b""))))
        assert _read_exact(sock, len(packet) - 1) == packet[1:]
        assert _read_exact(sock, len(terminator)) == terminator
        sock.sendall(_END)

    done = peer(respond) if tls else peer(respond, on_recv=lambda _: None)
    backend.connect()
    conn = backend._connection
    send = conn.sock.send
    writes = []
    schema_waits = []
    blocked = False

    def write(data):
        nonlocal blocked
        writes.append(len(data))
        if not blocked and data == packet[: len(data)]:
            blocked = True
            return send(data[:1])
        if blocked and conn.engine.state == "AwaitingInsertSchema":
            if tls:
                raise ssl.SSLWantReadError("read needed to resume write")
            raise BlockingIOError("send buffer is full")
        return send(data)

    if tls:

        class ReadSelector(tcp_sync.selectors.DefaultSelector):
            def register(self, fileobj, events, data=None):
                if conn.engine.state == "AwaitingInsertSchema":
                    schema_waits.append(events)
                return super().register(fileobj, events, data)

        monkeypatch.setattr(tcp_sync.selectors, "DefaultSelector", ReadSelector)
    monkeypatch.setattr(conn.sock, "send", write)
    summary = backend.execute_data_insert(context, runtime, iter([block]), lambda: pytest.fail("Unexpected retry"))
    assert summary["written_rows"] == "2"
    assert blocked
    if tls:
        assert schema_waits and set(schema_waits) == {tcp_sync.selectors.EVENT_READ}
        assert max(writes) <= _TLS_WRITE_SIZE
    done.result(timeout=3)


@pytest.mark.parametrize(
    "split_exception,more_blocks",
    [(False, True), (True, True), (True, False)],
    ids=["complete", "fragmented", "fragmented-before-terminator"],
)
def test_data_insert_reads_server_exception_before_writing(scripted, split_exception, more_blocks):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    packet = b"\x02\x00" + _ROWS
    exception = _exception(6, "Cannot parse a value")
    want_exception = Event()
    need_tail = Event()
    backend._io_timeout = 4

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        sock.sendall(_data(_HEADER))
        assert _read_exact(sock, len(packet)) == packet
        assert want_exception.wait(timeout=3)
        if split_exception:
            sock.sendall(exception[:2])
            assert need_tail.wait(timeout=3)
            sock.sendall(exception[2:])
        else:
            sock.sendall(exception)
        assert sock.recv(1) == b""

    def body():
        yield _ROWS
        want_exception.set()
        assert select([backend._connection.sock], [], [], 3)[0]
        if more_blocks:
            yield _ROWS

    def release_tail(sock):
        if split_exception and want_exception.is_set() and sock.gettimeout() != 0:
            need_tail.set()

    closed = peer(respond, on_recv=release_tail)
    with pytest.raises(DatabaseError) as error:
        backend.execute_data_insert(context, runtime, body(), lambda: pytest.fail("Unexpected retry"))
    assert error.value.code == 6
    closed.result(timeout=3)


def test_data_insert_checks_final_server_response(scripted):
    backend, peer = scripted
    context = InsertContext("target", ["n"], [get_from_name("UInt8")], data=[(13,), (79,)])
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})

    def respond(sock, engine):
        _request(sock, engine, "INSERT INTO target (`n`) FORMAT Native", insert=True)
        sock.sendall(_data(_HEADER))
        assert _read_exact(sock, len(_ROWS) + 2) == b"\x02\x00" + _ROWS
        assert _read_exact(sock, len(_EMPTY) + 2) == b"\x02\x00" + _EMPTY
        sock.sendall(_exception(6))
        assert sock.recv(1) == b""

    closed = peer(respond)
    with pytest.raises(DatabaseError) as error:
        backend.execute_data_insert(context, runtime, iter([_ROWS]), lambda: pytest.fail("Unexpected retry"))
    assert error.value.code == 6
    closed.result(timeout=3)


@pytest.mark.parametrize("response", [b"\x03", _data(_HEADER)])
def test_read_reset_after_response_is_not_retried(scripted, response):
    backend, peer = scripted
    started = Event()

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        started.set()
        sock.sendall(response)
        assert sock.recv(1) == b""

    def reset_after_progress(sock):
        if started.is_set() and backend._active.response_started:
            raise ConnectionResetError("peer reset")

    closed = peer(respond, on_recv=reset_after_progress)
    with pytest.raises(OperationalError, match="peer reset") as error:
        _query(backend, retryable=True, retries=1)
    assert type(error.value) is OperationalError
    closed.result(timeout=3)


@pytest.mark.parametrize(
    "setting,reused,client_setting",
    [
        ("", False, False),
        ("", True, False),
        ("output_format_native_encode_types_in_binary_format", False, False),
        ("output_format_native_encode_types_in_binary_format", True, True),
        ("param_n", True, True),
    ],
)
def test_local_query_refusal_preserves_connection(scripted, setting, reused, client_setting):
    backend, peer = scripted

    def respond(sock, engine):
        for _ in range(2 if reused else 1):
            _request(sock, engine, "SELECT 13")
            sock.sendall(_END)

    peer(respond)
    if reused:
        assert _query(backend).columns == []
    with pytest.raises(ProgrammingError):
        if client_setting:
            backend.set_client_setting(setting, "1")
        else:
            _query(backend, settings={setting: 1})
    assert _query(backend).columns == []


@pytest.mark.parametrize("codec", ["python", "rust_strict"])
def test_tcp_eof_is_not_http_error_text(scripted, codec):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_block(1, ("s", "String", _string("Code: 60. This is data")))))

    peer(respond)
    context = QueryContext(streaming=True, apply_server_tz=True)
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    execution = backend.execute_query(context, runtime, "SELECT 13")
    transform = _make_native_transform(codec)
    result = transform.parse_response(RespBuffCls(execution.source), context)
    with result.row_block_stream as stream:
        assert next(stream) == [("Code: 60. This is data",)]
        with pytest.raises(OperationalError) as error:
            next(stream)
    assert type(error.value) is OperationalError


def test_tcp_rust_query_with_older_binding(scripted, monkeypatch):
    backend, peer = scripted
    core = pytest.importorskip("_ch_core")
    excluded = {"TCP_BLOCK_API_VERSION", "TcpBlock", "TcpBlockDecoder"}
    legacy_core = SimpleNamespace(**{name: value for name, value in vars(core).items() if name not in excluded})
    monkeypatch.setitem(sys.modules, "_ch_core", legacy_core)
    backend._engine = tcpcommon.engine_factory()
    assert backend._engine is core.TcpConnection

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS) + _END)

    peer(respond)
    context = QueryContext(apply_server_tz=True)
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    execution = backend.execute_query(context, runtime, "SELECT 13")
    result = _make_native_transform("rust_strict").parse_response(RespBuffCls(execution.source), context)
    assert result.result_rows == [(13,), (79,)]


def test_tcp_schema_mismatch_raises_data_error(scripted):
    backend, peer = scripted
    core = pytest.importorskip("_ch_core")
    if getattr(core, "TCP_BLOCK_API_VERSION", 0) < 1:
        pytest.skip("Requires TCP block API 1")

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        different = _block(1, ("other", "UInt8", b"\x4f"))
        sock.sendall(_data(_ROWS) + _data(different) + _END)

    peer(respond)
    context = QueryContext(streaming=True, apply_server_tz=True)
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    execution = backend.execute_query(context, runtime, "SELECT 13")
    result = _make_native_transform("rust_strict").parse_response(RespBuffCls(execution.source), context)
    with result.row_block_stream as stream:
        assert next(stream) == [(13,), (79,)]
        with pytest.raises(DataError, match="Block 1 schema differs from the first block"):
            next(stream)


def test_stream_reset_after_rows_is_operational_error(scripted):
    backend, peer = scripted
    received_rows = Event()

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS))
        assert sock.recv(1) == b""

    def reset(_sock):
        if received_rows.is_set():
            raise ConnectionResetError("peer reset")

    peer(respond, on_recv=reset)
    result = _query(backend, retryable=True, retries=1)
    assert next(result.source.gen) == _ROWS
    received_rows.set()
    with pytest.raises(OperationalError, match="peer reset") as error:
        next(result.source.gen)
    assert type(error.value) is OperationalError


@pytest.mark.parametrize("consumed,pending", [(False, 1), (True, 0), (True, 1)])
def test_closed_stream_raises_with_or_without_pending_data(scripted, consumed, pending):
    backend, peer = scripted
    response = _data(_ROWS) * (pending + 1) + _END
    received = False

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        assert sock.recv(1) == b""

    def receive_in_one_read(_sock):
        nonlocal received
        conn = backend._connection
        if conn is not None and conn.revision:
            assert not received
            received = True
            return response
        return None

    closed = peer(respond, on_recv=receive_in_one_read)
    result = _query(backend)
    if consumed:
        assert next(result.source.gen) == _ROWS
    result.source.close()
    with pytest.raises(OperationalError, match="TCP connection was closed"):
        next(result.source.gen)
    closed.result(timeout=3)


def test_dropped_public_stream_releases_exchange_without_gc(scripted, monkeypatch):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS))
        assert sock.recv(1) == b""

    closed = peer(respond)
    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", lambda **_kwargs: backend)
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_args: None)
    client = _tcpclient.TcpClient("example.test", native_codec="python")
    gc_enabled = gc.isenabled()
    gc.disable()
    try:
        stream = client.query_rows_stream("SELECT 13", settings={"query_id": _QUERY_ID})
        assert stream is not None
        del stream
        closed.result(timeout=3)
    finally:
        if gc_enabled:
            gc.enable()


@pytest.mark.parametrize("codec", ["python", "rust_strict"])
def test_closing_public_stream_interrupts_blocked_reader(scripted, monkeypatch, codec):
    backend, peer = scripted
    backend._io_timeout = 10
    reading = Event()
    armed = Event()
    waiting = Event()

    def observe(_sock):
        if armed.is_set():
            reading.set()

    def stall(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(_ROWS) * (2 if codec == "rust_strict" else 1))
        assert sock.recv(1) == b""

    closed = peer(stall, on_recv=observe)
    monkeypatch.setattr(_tcpclient, "TcpSyncBackend", lambda **_kwargs: backend)
    monkeypatch.setattr(_tcpclient.TcpClient, "_init_common_settings", lambda *_args: None)
    client = _tcpclient.TcpClient("example.test", native_codec=codec)
    stream = client.query_row_block_stream("SELECT 13", settings={"query_id": _QUERY_ID})
    with ThreadPoolExecutor() as threads:
        with stream:
            assert next(stream) == [(13,), (79,)]
            armed.set()
            if codec == "rust_strict":
                assert next(stream) == [(13,), (79,)]
                queue = stream.source.source.queue
                get = queue.get

                def observe_wait(*args, **kwargs):
                    waiting.set()
                    return get(*args, **kwargs)

                monkeypatch.setattr(queue, "get", observe_wait)
            blocked = threads.submit(next, stream)
            assert reading.wait(5)
            if codec == "rust_strict":
                assert waiting.wait(5)
        with pytest.raises((OperationalError, StreamClosedError)):
            blocked.result(timeout=5)
    closed.result(timeout=5)


def test_socket_close_defers_descriptor_release_during_io():
    events = []
    sock = SimpleNamespace(shutdown=lambda how: events.append(how), close=lambda: events.append("close"))
    conn = _Connection(None, None, sock=sock)
    with conn.socket_io():
        conn.close()
        assert events == [socket.SHUT_RDWR]
        with pytest.raises(OSError):
            with conn.socket_io():
                pytest.fail("closed socket accepted a new operation")
    assert events == [socket.SHUT_RDWR, "close"]


def test_command_uses_native_types_for_tsv(scripted):
    backend, peer = scripted
    block = _block(
        1,
        ("variant", "Variant(Array(String), UInt8)", struct.pack("<QBQ", 0, 0, 1) + _string("user_1")),
        ("nested_variant", "Array(Variant(String, UInt8))", struct.pack("<QQB", 0, 1, 0) + _string("user_1")),
    )

    def respond(sock, engine):
        _request(sock, engine, "SELECT 13")
        sock.sendall(_data(block) + _END)

    peer(respond)
    runtime = QueryRuntime(settings={"query_id": _QUERY_ID})
    result = backend.execute_command("SELECT 13", {}, None, None, runtime, None)
    assert result.body == b"['user_1']\t['user_1']\n"


def test_replay_transport_failure_keeps_session_database(scripted):
    backend, peer = scripted
    default = _data(_block(1, ("db", "String", _string("system")))) + _END

    def select_fallback(sock, engine):
        _request(sock, engine, "USE fallback_db")
        sock.sendall(_END)

    def drop_replay(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(default)
        _request(sock, engine, "USE `fallback_db`", query_id="")

    def replay(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(default)
        _request(sock, engine, "USE `fallback_db`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(select_fallback)
    assert _query(backend, "USE fallback_db").columns == []
    backend.close_connections()
    peer(drop_replay)
    with pytest.raises(OperationalError) as error:
        _query(backend)
    assert type(error.value) is OperationalError
    peer(replay)
    assert _query(backend).columns == []


def test_failed_override_keeps_session_database(scripted):
    backend, peer = scripted

    def respond(sock, engine):
        _request(sock, engine, "USE fallback_db")
        sock.sendall(_END)
        _request(sock, engine, "USE `missing_db`", query_id="")
        sock.sendall(_exception(81))

    def replay(sock, engine):
        _request(sock, engine, "SELECT currentDatabase()", query_id="")
        sock.sendall(_data(_block(1, ("db", "String", _string("system")))) + _END)
        _request(sock, engine, "USE `fallback_db`", query_id="")
        sock.sendall(_END)
        _request(sock, engine, "SELECT 13")
        sock.sendall(_END)

    peer(respond)
    assert _query(backend, "USE fallback_db").columns == []
    with pytest.raises(DatabaseError) as error:
        _query(backend, database="missing_db")
    assert error.value.code == 81
    backend.close_connections()
    peer(replay)
    assert _query(backend).columns == []


@pytest.mark.parametrize(
    "retryable,insert_text,sent,response_started,retries,expected",
    [
        (False, False, True, False, 1, False),
        (True, True, True, False, 1, False),
        (True, False, True, True, 1, False),
        (True, False, False, True, 1, True),
        (True, False, True, False, 0, False),
        (True, False, True, False, 1, True),
    ],
)
def test_tcp_retry_predicate(retryable, insert_text, sent, response_started, retries, expected):
    from clickhouse_connect.driver._backend.tcpcommon import _Exchange, can_retry

    exchange = _Exchange(response_started=response_started)
    assert (
        can_retry(QueryRuntime(retryable=retryable), exchange, insert_text=insert_text, sent=sent, attempt=0, retries=retries) is expected
    )
