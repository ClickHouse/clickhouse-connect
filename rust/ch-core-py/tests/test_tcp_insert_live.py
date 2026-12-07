import socket
from contextlib import contextmanager
from uuid import uuid4

from helpers import _ch_core, pytest


@contextmanager
def _connect():
    try:
        sock = socket.create_connection(("localhost", 9000), timeout=5)
    except OSError as ex:
        pytest.skip(f"ClickHouse TCP port 9000 is unavailable: {ex}")
    with sock:
        sock.settimeout(30)
        conn = _ch_core.TcpConnection("ch-core-live-insert", "default", client_version_major=26, client_version_minor=8)
        sock.sendall(conn.take_output())
        _receive_until(sock, conn, "ServerHello")
        sock.sendall(conn.take_output())
        assert conn.revision == 54460
        yield sock, conn


def _receive_until(sock, conn, terminal):
    received = []
    while True:
        data = sock.recv(65536)
        assert data, f"Socket closed before {terminal}: {received!r}"
        events, error = conn.feed(data)
        assert error is None, (events, error)
        received.extend(events)
        if any(kind == terminal for kind, _ in events):
            return received
        assert all(kind not in {"Exception", "EndOfStream"} for kind, _ in events), received


def _query(sock, conn, sql):
    conn.query(sql)
    sock.sendall(conn.take_output())
    return _receive_until(sock, conn, "EndOfStream")


@pytest.mark.parametrize("bad_block", [False, True], ids=["success", "mid-upload-exception"])
def test_live_insert(bad_block):
    table = f"ch_core_tcp_insert_{uuid4().hex}"
    with _connect() as (control_socket, control_conn):
        _query(control_socket, control_conn, f"CREATE TABLE {table} (a UInt64, s String) ENGINE = Memory")
        try:
            with _connect() as (sock, conn):
                conn.insert(f"INSERT INTO {table} (a, s) FORMAT Native")
                sock.sendall(conn.take_output())
                events = _receive_until(sock, conn, "InsertSchema")
                assert [payload[1] for kind, payload in events if kind == "InsertSchema"] == [[("a", "UInt64"), ("s", "String")]]
                assert conn.state == "Inserting"

                rows = [
                    ("UInt64", [13, 79], ["first", "second"]),
                    ("String", ["not an integer"], ["rejected"]) if bad_block else ("UInt64", [17], ["third"]),
                    ("UInt64", [19, 23], ["fourth", "fifth"]),
                ]
                for value_type, values, strings in rows:
                    block = _ch_core.encode_native_block(
                        ["a", "s"], [value_type, "String"], [values, strings], len(values), protocol_revision=conn.revision
                    )
                    conn.insert_data(block)
                    sock.sendall(conn.take_output())
                    if value_type == "String":
                        events = _receive_until(sock, conn, "Exception")
                        assert sum(kind == "Exception" for kind, _ in events) == 1
                        assert conn.state == "Failed(ServerException)"
                        assert conn.reusable is False
                        break
                else:
                    conn.finish_insert()
                    sock.sendall(conn.take_output())
                    _receive_until(sock, conn, "EndOfStream")
                    assert conn.reusable is True

            if not bad_block:
                events = _query(control_socket, control_conn, f"SELECT count() AS n FROM {table}")
                counts = [
                    count
                    for kind, block in events
                    if kind == "Data"
                    for count in _ch_core.ColBatch.decode_native(block, protocol_revision=control_conn.revision).to_python_columns()[0]
                ]
                assert counts == [5]
        finally:
            _query(control_socket, control_conn, f"DROP TABLE {table}")
