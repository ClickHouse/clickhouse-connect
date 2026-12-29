import gc
import os
import struct
import subprocess
import sys
from pathlib import Path

from helpers import _ch_core, _encode_varint_string, pytest

_FIXTURES = Path(__file__).parent / "fixtures" / "tcp"
_HELLO = {
    "server_name": "ClickHouse",
    "version_major": 26,
    "version_minor": 8,
    "revision": 54492,
    "effective_revision": 54460,
    "timezone": "UTC",
    "display_name": "16defa1b2280",
    "version_patch": 1,
}
_TOTALS_SQL = "SELECT number % 2 AS k, count() AS n FROM numbers(5) GROUP BY k WITH TOTALS ORDER BY k SETTINGS max_threads=1, extremes=1"
_EXCEPTION_SQL = "SELECT intDiv(toUInt64(79), number != 1000) AS n FROM numbers(2000) SETTINGS max_block_size=128, max_threads=1"
_INSERT_SQL = "INSERT INTO ch_core_tcp_insert_fixture (n, s) VALUES"
_QUERY_SETTINGS = [("send_profile_events", "1"), ("send_logs_level", "debug"), ("log_queries", "1")]
_QUERY_IDENTITY = {
    "client_version_major": 13,
    "client_version_minor": 79,
    "os_user": "fixture_os_user_13",
    "client_hostname": "fixture_host_79",
}
_INSERT_IDENTITY = {"client_version_major": 26, "client_version_minor": 8}


def _capture(name):
    return (_FIXTURES / name).read_bytes()


def _ready(client_name="ch-core-query-fixture", quota_key="fixture_quota_13", **kwargs):
    connection = _ch_core.TcpConnection(client_name, "default", quota_key=quota_key, **kwargs)
    connection.take_output()
    assert connection.feed(_capture("tcp_handshake_server_hello_rev54460.packet")) == ([("ServerHello", _HELLO)], None)
    assert connection.take_output() == _encode_varint_string(quota_key)
    return connection


def _normalize_request_address_and_time(captured, insert=False):
    if insert:
        address_and_time = _encode_varint_string("127.0.0.1:0") + bytes(8)
    else:
        address_and_time = _encode_varint_string("192.0.2.13:79") + struct.pack("<Q", 1791500000000013)
    assert captured.count(address_and_time) == 1
    return captured.replace(address_and_time, _encode_varint_string("0.0.0.0:0") + bytes(8))


def _missing_table_exception(data):
    return (60, "DB::Exception", data[3524:3655].decode(), data[3657:-1].decode(), False, False)


def _totals_events(data):
    return [
        ("Data", data[397:426]),
        ("Data", data[428:475]),
        ("Totals", data[477:515]),
        ("Extremes", data[517:564]),
        ("ProfileInfo", (2, 1, 274, False, 0, True)),
        ("Progress", (5, 40, 5, 0, 0, 1146583)),
        ("Progress", (0, 0, 0, 0, 0, 37375)),
        ("EndOfStream", None),
    ]


def test_handshake_and_ping():
    assert _ch_core.TCP_API_VERSION == 1
    connection = _ch_core.TcpConnection("ch-core-handshake-fixture", "default", client_version_major=26, client_version_minor=8)
    assert connection.state == "Handshaking"
    assert connection.reusable is False
    assert connection.server_hello is None
    assert connection.revision is None
    assert connection.take_output() == _capture("tcp_handshake_client_hello_rev54460.packet")
    assert connection.take_output() == b""
    assert connection.feed(_capture("tcp_handshake_server_hello_rev54460.packet")) == ([("ServerHello", _HELLO)], None)
    assert connection.server_hello == _HELLO
    assert connection.revision == 54460
    assert connection.state == "Ready"
    assert connection.reusable is True
    assert connection.take_output() == _capture("tcp_handshake_addendum_rev54460.bytes")
    assert connection.feed(b"") == ([], None)
    assert connection.ping() is None
    assert connection.state == "AwaitingPong"
    assert connection.reusable is False
    assert connection.take_output() == _capture("tcp_ping_client_rev54460.packet")
    assert connection.feed(_capture("tcp_ping_server_rev54460.packet")) == ([("Pong", None)], None)
    assert connection.reusable is True
    assert connection.finish() == ([], None)
    assert connection.state == "Closed"
    assert connection.reusable is False
    events, error = connection.feed(b"")
    assert events == []
    assert type(error) is ValueError
    assert str(error) == "cannot feed input after finish while in state Closed"


def test_hello_with_password_and_database():
    password = "secret_pw_13"
    connection = _ch_core.TcpConnection("fixture", "default", password=password, database="db_79")
    assert password not in repr(connection)
    assert connection.take_output() == b"\x00\x07fixture\x00\x00\xbc\xa9\x03\x05db_79\x07default\x0csecret_pw_13"
    with pytest.raises(ValueError, match=r"^password exceeds the \d+ byte limit$") as error:
        _ch_core.TcpConnection("fixture", "default", password=password * 65536)
    assert password not in str(error.value)


@pytest.mark.parametrize("command,sql", [("query", "SELECT 1"), ("insert", _INSERT_SQL)], ids=["query", "insert"])
def test_client_identity_in_hello_and_request(command, sql):
    connection = _ch_core.TcpConnection(
        "fixture", "default", client_version_major=13, client_version_minor=79, os_user="user_1", client_hostname="host_1"
    )
    assert connection.take_output() == b"\x00\x07fixture\x0d\x4f\xbc\xa9\x03\x00\x07default\x00"
    assert connection.feed(_capture("tcp_handshake_server_hello_rev54460.packet")) == ([("ServerHello", _HELLO)], None)
    assert connection.take_output() == b"\x00"
    getattr(connection, command)(sql)
    assert connection.take_output() == (
        b"\x01\x00\x01\x07default\x00\x090.0.0.0:0"
        + bytes(8)
        + b"\x01\x06user_1\x06host_1\x07fixture\x0d\x4f\xbc\xa9\x03"
        + b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00"
        + _encode_varint_string(sql)
        + b"\x00\x02\x00\x01\x00\x02\xff\xff\xff\xff\x00\x00\x00"
    )


@pytest.mark.parametrize("argument,field", [("os_user", "os_user"), ("client_hostname", "hostname")])
def test_oversized_client_identity_fails_at_request(argument, field):
    connection = _ready(**{argument: "x" * 65537})
    with pytest.raises(ValueError, match=rf"^{field} length 65537 exceeds the 65536 byte limit$"):
        connection.query("SELECT 1")
    assert connection.state == "Ready"
    assert connection.take_output() == b""


def test_totals_query():
    connection = _ready(**_QUERY_IDENTITY)
    assert connection.query(_TOTALS_SQL, "ch-core-fixture-totals", _QUERY_SETTINGS) is None
    assert connection.state == "Querying"
    assert connection.reusable is False
    assert connection.take_output() == _normalize_request_address_and_time(_capture("tcp_query_totals_client_rev54460.packet"))
    data = _capture("tcp_query_totals_server_rev54460.packets")
    events, error = connection.feed(data)
    assert error is None
    assert events == _totals_events(data)
    assert connection.state == "Ready"
    assert connection.reusable is True
    for (_, block), rows in zip(events[:4], [[], [(0, 3), (1, 2)], [(0, 5)], [(0, 2), (1, 3)]]):
        assert _ch_core.ColBatch.decode_native(block, protocol_revision=54460).to_python_rows() == rows


def test_owned_result_blocks():
    assert _ch_core.TCP_BLOCK_API_VERSION == 1
    connection = _ready(compression=True, owned_blocks=True)
    connection.query(_TOTALS_SQL)
    events, error = connection.feed(_capture("tcp_compressed_query_lz4_totals_extremes_server_rev54460.packets"))
    assert error is None
    expected = _totals_events(_capture("tcp_query_totals_server_rev54460.packets"))[:4]
    decoder = _ch_core.TcpBlockDecoder(connection.revision)
    for (kind, block), (expected_kind, raw), rows in zip(
        events[:4], expected, [[], [(0, 3), (1, 2)], [(0, 5)], [(0, 2), (1, 3)]], strict=True
    ):
        assert kind == expected_kind
        assert isinstance(block, _ch_core.TcpBlock)
        view = memoryview(block)
        assert view.readonly and view.format == "B"
        assert len(block) == len(raw)
        assert view == bytes(block) == raw
        assert decoder.decode(block).to_python_rows() == rows

    del block, events
    assert view == raw


def test_tcp_block_decoder_rejects_invalid_blocks():
    block = _ch_core.encode_native_block(["n"], ["UInt64"], [[13]], 1, protocol_revision=54460)
    different = _ch_core.encode_native_block(["m"], ["UInt64"], [[79]], 1, protocol_revision=54460)
    decoder = _ch_core.TcpBlockDecoder(54460)
    assert decoder.decode(_ch_core.TcpBlock(block)).to_python_rows() == [(13,)]
    with pytest.raises(ValueError, match="Block 1 schema differs from the first block"):
        decoder.decode(_ch_core.TcpBlock(different))
    with pytest.raises(EOFError, match="Truncated Native data"):
        decoder.decode(_ch_core.TcpBlock(block[:-1]))
    with pytest.raises(ValueError, match="Trailing bytes after Native block"):
        decoder.decode(_ch_core.TcpBlock(block + block))


def test_progress_and_profile_info_field_order():
    connection = _ready()
    connection.query("SELECT 1")
    events, error = connection.feed(b"\x03\x0d\x4f\x11\x13\x17\x1d\x06\x0d\x4f\x11\x01\x13\x00")
    assert error is None
    assert events == [("Progress", (13, 79, 17, 19, 23, 29)), ("ProfileInfo", (13, 79, 17, True, 19, False))]
    profile_info = events[1][1]
    assert profile_info[3] is True
    assert profile_info[5] is False


@pytest.mark.parametrize(
    "capture,compression",
    [
        ("tcp_query_totals_server_rev54460.packets", False),
        ("tcp_compressed_query_lz4_totals_extremes_server_rev54460.packets", True),
    ],
)
def test_totals_query_split_packets(capture, compression):
    data = _capture(capture)
    connection = _ready(compression=compression)
    connection.query(_TOTALS_SQL)
    expected, error = connection.feed(data)
    assert error is None
    for split in range(len(data) + 1):
        connection = _ready(compression=compression)
        connection.query(_TOTALS_SQL)
        first, error = connection.feed(data[:split])
        assert error is None, split
        last, error = connection.feed(data[split:])
        assert error is None, split
        assert first + last == expected, split
        assert connection.reusable is True


def test_compressed_totals_query():
    connection = _ready(compression=True, **_QUERY_IDENTITY)
    connection.query(
        _TOTALS_SQL,
        "ch-core-compressed-fixture-lz4_totals_extremes",
        _QUERY_SETTINGS + [("network_compression_method", "LZ4")],
    )
    assert connection.take_output() == _normalize_request_address_and_time(
        _capture("tcp_compressed_query_lz4_totals_extremes_client_rev54460.packet")
    )
    events, error = connection.feed(_capture("tcp_compressed_query_lz4_totals_extremes_server_rev54460.packets"))
    assert error is None
    plain = _capture("tcp_query_totals_server_rev54460.packets")
    assert [(kind, block) for kind, block in events if kind in ("Data", "Totals", "Extremes")] == _totals_events(plain)[:4]
    assert events[-1] == ("EndOfStream", None)
    assert connection.reusable is True


def test_compression_error_includes_checksum_failure():
    connection = _ready(compression=True)
    connection.query(_TOTALS_SQL)
    data = _capture("tcp_compressed_query_lz4_totals_extremes_server_rev54460.packets")
    checksum_offset = 421
    corrupt = data[:checksum_offset] + bytes([data[checksum_offset] ^ 1]) + data[checksum_offset + 1 :]
    _, error = connection.feed(corrupt)
    assert type(error) is RuntimeError
    assert str(error).startswith("compression frame failed: checksum doesn't match")
    assert connection.reusable is False


def test_max_block_bytes_rejects_oversized_capture():
    connection = _ready(max_block_bytes=1024)
    connection.query(_EXCEPTION_SQL)
    data = _capture("tcp_query_exception_server_rev54460.packets")
    events, error = connection.feed(data)
    assert events == [("Data", data[389:409])]
    assert type(error) is RuntimeError
    assert str(error) == "Native block exceeds the 1024 byte limit"
    assert connection.state == "Failed(Protocol)"
    assert connection.reusable is False


def test_query_exception_preserves_prior_data_and_wire_fields():
    connection = _ready(**_QUERY_IDENTITY)
    connection.query(_EXCEPTION_SQL, "ch-core-fixture-exception", _QUERY_SETTINGS)
    assert connection.take_output() == _normalize_request_address_and_time(_capture("tcp_query_exception_client_rev54460.packet"))
    data = _capture("tcp_query_exception_server_rev54460.packets")
    exception = (153, "DB::Exception", data[12896:13145].decode(), data[13147:-1].decode(), False, False)
    expected = [("Data", data[389:409])]
    expected.extend(("Data", data[offset : offset + 1045]) for offset in (411, 1458, 2505, 3552, 4599, 5646, 6693))
    assert connection.feed(data) == (expected + [("Exception", exception)], None)
    assert connection.state == "Ready"
    assert connection.reusable is True


def test_multi_block_insert():
    connection = _ready("ch-core-insert-fixture", "", **_INSERT_IDENTITY)
    assert connection.insert(_INSERT_SQL, "ch-core-insert-fixture-multi", _QUERY_SETTINGS[:2]) is None
    assert connection.state == "AwaitingInsertSchema"
    assert connection.take_output() == _normalize_request_address_and_time(_capture("tcp_insert_multi_request_rev54460.bytes"), insert=True)
    schema = _capture("tcp_insert_multi_schema_rev54460.bytes")
    assert connection.feed(schema) == ([("InsertSchema", (schema[395:425], [("n", "UInt64"), ("s", "String")]))], None)
    assert connection.state == "Inserting"
    assert connection.reusable is False
    for numbers, strings in [([13, 79], ["user_1", "user_2"]), ([17], [""])]:
        block = _ch_core.encode_native_block(["n", "s"], ["UInt64", "String"], [numbers, strings], len(numbers), protocol_revision=54460)
        assert connection.insert_data(block) is None
    assert connection.take_output() == _capture("tcp_insert_multi_upload_rev54460.bytes")
    assert connection.finish_insert() is None
    assert connection.state == "FinishingInsert"
    assert connection.take_output() == _capture("tcp_insert_multi_finish_rev54460.bytes")
    assert connection.feed(_capture("tcp_insert_multi_completion_rev54460.bytes")) == ([("EndOfStream", None)], None)
    assert connection.reusable is True


def test_insert_schema_preserves_type_name_text():
    connection = _ready()
    connection.insert(_INSERT_SQL)
    connection.take_output()
    captured = _capture("tcp_insert_multi_schema_rev54460.bytes")
    type_name = "Variant(Tuple(a UInt8), Tuple(values UInt8))"
    block = captured[395:].replace(_encode_varint_string("UInt64"), _encode_varint_string(type_name), 1)

    assert connection.feed(captured[:395] + block) == ([("InsertSchema", (block, [("n", type_name), ("s", "String")]))], None)


def test_finish_insert_before_schema_after_early_data():
    connection = _ready()
    connection.insert(_INSERT_SQL)
    connection.take_output()
    block = _ch_core.encode_native_block(["n", "s"], ["UInt64", "String"], [[13], ["user_1"]], 1, protocol_revision=54460)
    assert connection.insert_data(block) is None
    assert connection.take_output() == b"\x02\x00" + block
    assert connection.state == "AwaitingInsertSchema"

    assert connection.finish_insert() is None
    assert connection.take_output() == _capture("tcp_insert_multi_finish_rev54460.bytes")
    assert connection.reusable is False

    schema = _capture("tcp_insert_multi_schema_rev54460.bytes")
    assert connection.feed(schema) == ([("InsertSchema", (schema[395:425], [("n", "UInt64"), ("s", "String")]))], None)
    assert connection.state == "FinishingInsert"
    assert connection.feed(_capture("tcp_insert_multi_completion_rev54460.bytes")) == ([("EndOfStream", None)], None)
    assert connection.reusable is True


def test_exception_before_insert_schema():
    connection = _ready("ch-core-insert-fixture", "", **_INSERT_IDENTITY)
    connection.insert(
        "INSERT INTO ch_core_tcp_insert_fixture_missing (n, s) VALUES", "ch-core-insert-fixture-before_schema", _QUERY_SETTINGS[:2]
    )
    assert connection.take_output() == _normalize_request_address_and_time(
        _capture("tcp_insert_before_schema_request_rev54460.bytes"), insert=True
    )
    data = _capture("tcp_insert_before_schema_schema_rev54460.bytes")
    assert connection.feed(data) == ([("Exception", _missing_table_exception(data))], None)
    assert connection.state == "Ready"
    assert connection.reusable is True


@pytest.mark.parametrize("end", ["exception", "end-of-stream"])
def test_terminal_packet_after_early_insert_data(end):
    connection = _ready()
    connection.insert("INSERT INTO target (n) FORMAT Native")
    block = _ch_core.encode_native_block(["n"], ["UInt64"], [[13]], 1, protocol_revision=54460)
    assert connection.insert_data(block) is None
    assert connection.state == "AwaitingInsertSchema"
    connection.take_output()

    if end == "exception":
        data = _capture("tcp_insert_before_schema_schema_rev54460.bytes")
        assert connection.feed(data) == ([("Exception", _missing_table_exception(data))], None)
        assert connection.state == "Failed(ServerException)"
    else:
        assert connection.feed(b"\x05") == ([("EndOfStream", None)], None)
        assert connection.state == "Failed(InsertEndedBeforeSchema)"
    assert connection.reusable is False


def test_events_survive_later_parse_error_in_same_feed():
    connection = _ready()
    connection.query(_TOTALS_SQL)
    data = _capture("tcp_query_totals_server_rev54460.packets")
    events, error = connection.feed(data + b"\x7f")
    assert events == _totals_events(data)
    assert type(error) is RuntimeError
    assert connection.state == "Failed(Protocol)"
    assert connection.reusable is False
    events, error = connection.feed(b"")
    assert events == []
    assert type(error) is ValueError
    assert str(error) == "cannot feed input while in state Failed(Protocol)"


@pytest.mark.parametrize("method", ["feed", "finish"])
def test_returned_error_has_no_context(method):
    connection = _ready()
    try:
        raise LookupError("unrelated exception")
    except LookupError:
        if method == "feed":
            _, error = connection.feed(b"\x7f")
        else:
            connection.feed(b"\x7f")
            _, error = connection.finish()
    assert type(error) is RuntimeError
    assert error.__context__ is None


@pytest.mark.parametrize("method", ["feed", "take_output"])
def test_allocation_failure_prevents_reuse(method):
    capi = pytest.importorskip("_testcapi")
    if not hasattr(capi, "set_nomemory") or not hasattr(capi, "remove_mem_hooks"):
        pytest.skip("CPython allocation hooks are unavailable")

    module_path = Path(_ch_core.__file__).resolve()
    import_root = module_path.parent.parent if module_path.name == "__init__.py" else module_path.parent
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(import_root), env.get("PYTHONPATH"))))
    result = subprocess.run(
        [sys.executable, "-X", "faulthandler", __file__, method, str(module_path)],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("layout,error_type", [("unsupported", NotImplementedError), ("invalid_block_info", ValueError)])
def test_incoming_block_errors_preserve_events_and_codec_error(layout, error_type):
    connection = _ready()
    connection.query(_TOTALS_SQL)
    data = _capture("tcp_query_totals_server_rev54460.packets")
    block = data[428:475]
    if layout == "unsupported":
        assert block.count(b"UInt64\x00") == 1
        block = block.replace(b"UInt64\x00", b"UInt64\x01")
    else:
        block = b"\x07" + block[1:]
    events, error = connection.feed(data[:428] + block)
    assert events == [("Data", data[397:426])]
    assert type(error) is error_type
    assert connection.state == "Failed(Protocol)"
    assert connection.reusable is False
    events, error = connection.finish()
    assert events == []
    assert type(error) is error_type


@pytest.mark.parametrize("stage", ["handshake", "insert_schema"])
def test_truncation_reports_eof(stage):
    if stage == "handshake":
        connection = _ch_core.TcpConnection("fixture", "default")
        data = _capture("tcp_handshake_server_hello_rev54460.packet")
    else:
        connection = _ready()
        connection.insert(_INSERT_SQL)
        data = _capture("tcp_insert_multi_schema_rev54460.bytes")
    _, error = connection.feed(data[:-1])
    assert error is None
    for _ in range(2):
        events, error = connection.finish()
        assert events == []
        assert isinstance(error, EOFError)
    assert connection.reusable is False


def test_invalid_command_states():
    connection = _ready()
    with pytest.raises(ValueError, match="cannot send INSERT data while in state Ready"):
        connection.insert_data(b"")
    assert connection.reusable is True
    connection.query(_TOTALS_SQL)
    with pytest.raises(ValueError, match="cannot send Query while in state Querying"):
        connection.query("SELECT 1")
    assert connection.state == "Querying"


@pytest.mark.parametrize(
    "stage,trailing",
    [("handshake", b""), ("ready", b""), ("query", b"\x01")],
)
def test_terminal_exception_at_eof(stage, trailing):
    connection = _ch_core.TcpConnection("fixture", "default") if stage == "handshake" else _ready()
    if stage == "query":
        connection.query("SELECT 1", settings=[("unknown_setting", "1")])
    data = _capture("tcp_insert_before_schema_schema_rev54460.bytes")
    expected = _missing_table_exception(data)
    assert connection.feed(data[3503:]) == ([("Exception", expected)], None)
    assert connection.state == "Failed(ServerException)"
    assert connection.reusable is False
    if not trailing:
        assert connection.finish() == ([], None)
        return
    assert connection.feed(trailing) == ([], None)
    for _ in range(2):
        events, error = connection.finish()
        assert events == []
        assert type(error) is RuntimeError
        assert str(error) == "1 bytes followed the terminal server packet"


@pytest.mark.parametrize("command", ["query", "insert"])
def test_settings_and_parameters_wire_order(command):
    insert = command == "insert"
    if insert:
        connection = _ready("ch-core-insert-fixture", "", **_INSERT_IDENTITY)
        sql, query_id = _INSERT_SQL, "ch-core-insert-fixture-multi"
        name = "tcp_insert_multi_request_rev54460.bytes"
        settings = _QUERY_SETTINGS[:2]
    else:
        connection = _ready(**_QUERY_IDENTITY)
        sql, query_id = _TOTALS_SQL, "ch-core-fixture-totals"
        name = "tcp_query_totals_client_rev54460.packet"
        settings = _QUERY_SETTINGS
    settings = settings + [
        ("send_profile_events", "0"),
        ("max_threads", "13", "optional"),
        ("SQL_note", "it's", "custom"),
        ("offset", "0", "important"),
    ]
    assert getattr(connection, command)(sql, query_id, settings, [("value", "it's"), ("other", "79")]) is None
    expected = _normalize_request_address_and_time(_capture(name), insert=insert)
    last_setting = b"\x0fsend_logs_level\x01\x05debug" if insert else b"\x0blog_queries\x01\x011"
    assert expected.count(last_setting) == 1
    expected = expected.replace(
        last_setting,
        last_setting + b"\x13send_profile_events\x01\x010\x0bmax_threads\x00\x0213\x08SQL_note\x02\x07'it\\'s'\x06offset\x01\x010",
    )
    suffix = b"\x00\x02\x00\x01\x00\x02\xff\xff\xff\xff\x00\x00\x00"
    assert expected.endswith(suffix)
    parameters = b"\x05value\x02\x07'it\\'s'\x05other\x02\x04'79'"
    assert connection.take_output() == expected[: -len(suffix)] + parameters + suffix


@pytest.mark.parametrize(
    "argument,bad_input,error",
    [
        (argument, bad_input, error)
        for argument in ("settings", "parameters")
        for bad_input, error in [
            ({"value": "13"}, TypeError),
            ((("value", "13"),), TypeError),
            ([("value",)], ValueError),
            ([(13, "value")], TypeError),
            ([("value", 13)], TypeError),
        ]
    ]
    + [
        ("settings", [("value", "13", "unknown")], ValueError),
        ("settings", [("value", "13", 1)], TypeError),
        ("settings", [("a", "b", "optional", "x")], ValueError),
        ("parameters", [("value", "13", "optional")], ValueError),
    ],
)
def test_query_input_rejects_invalid_entries(argument, bad_input, error):
    connection = _ready()
    with pytest.raises(error):
        connection.query("SELECT 1", **{argument: bad_input})
    assert connection.state == "Ready"
    assert connection.take_output() == b""


def test_query_rejects_duplicate_parameter_names():
    connection = _ready()
    with pytest.raises(ValueError, match='parameter_name "value" is given more than once'):
        connection.query("SELECT 1", parameters=[("value", "13"), ("value", "79")])
    assert connection.reusable is True
    assert connection.take_output() == b""


@pytest.mark.parametrize(
    "layout,error,message",
    [
        ("truncated", ValueError, "invalid INSERT Native block: payload is truncated"),
        ("unsupported", NotImplementedError, "Unsupported custom serialization"),
        ("trailing", ValueError, "invalid INSERT Native block: 1 bytes follow the first block"),
    ],
)
def test_insert_block_errors_preserve_codec_error(layout, error, message):
    connection = _ready()
    connection.insert(_INSERT_SQL)
    connection.feed(_capture("tcp_insert_multi_schema_rev54460.bytes"))
    connection.take_output()
    block = _ch_core.encode_native_block(["n"], ["UInt64"], [[13]], 1, protocol_revision=54460)
    if layout == "truncated":
        block = block[:-1]
    elif layout == "unsupported":
        assert block.count(b"UInt64\x00") == 1
        block = block.replace(b"UInt64\x00", b"UInt64\x01")
    else:
        block += b"\x00"
    with pytest.raises(error, match=message):
        connection.insert_data(block)
    assert connection.state == "Inserting"
    assert connection.take_output() == b""


def _assert_poisoned(connection, method, offset, error):
    assert connection.reusable is False, f"{method} left the connection reusable after {type(error).__name__} at offset {offset}"
    for name, args in (
        ("feed", (b"",)),
        ("finish", ()),
        ("take_output", ()),
        ("ping", ()),
        ("query", (_TOTALS_SQL,)),
        ("insert", (_INSERT_SQL,)),
        ("insert_data", (b"",)),
        ("finish_insert", ()),
    ):
        with pytest.raises(RuntimeError, match="poisoned"):
            getattr(connection, name)(*args)


def _check_allocation_failure(method):
    from _testcapi import remove_mem_hooks, set_nomemory

    gc.disable()
    hello = _capture("tcp_handshake_server_hello_rev54460.packet")
    totals = _capture("tcp_query_totals_server_rev54460.packets")
    quota_key = "q" * 79
    addendum = _encode_varint_string(quota_key)
    saw_memory_error = False
    for offset in range(32):
        connection = _ch_core.TcpConnection("fixture", "default", quota_key=quota_key)
        connection.take_output()
        assert connection.feed(hello) == ([("ServerHello", _HELLO)], None)
        if method == "feed":
            assert connection.take_output() == addendum
            connection.query(_TOTALS_SQL)
            connection.take_output()
            assert connection.state == "Querying"
            args = (totals,)
        else:
            args = ()

        call = getattr(connection, method)
        error = None
        try:
            set_nomemory(offset, offset + 1)
            call(*args)
        except BaseException as exc:
            error = exc
        finally:
            remove_mem_hooks()

        if error is None:
            continue
        is_memory_error = isinstance(error, MemoryError)
        if not is_memory_error and not (method == "feed" and type(error).__name__ == "PanicException"):
            raise error
        if method == "feed":
            if connection.state == "Ready":
                _assert_poisoned(connection, method, offset, error)
                saw_memory_error |= is_memory_error
            continue
        # An allocation can fail before the call consumes the queued addendum.
        if connection.reusable and connection.take_output() == addendum:
            continue
        _assert_poisoned(connection, method, offset, error)
        return
    assert saw_memory_error, f"{method} did not raise MemoryError after reaching the engine"


if __name__ == "__main__":
    assert Path(_ch_core.__file__).resolve() == Path(sys.argv[2])
    _check_allocation_failure(sys.argv[1])
