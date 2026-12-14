import datetime
from ipaddress import IPv4Address, IPv6Address
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from clickhouse_connect.datatypes import dynamic
from clickhouse_connect.datatypes.dynamic import read_dynamic_prefix, read_variant_column, typed_variant
from clickhouse_connect.datatypes.registry import _get_from_server_name, get_from_name
from clickhouse_connect.driver._backend.models import ServerInfo
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver.bytesource import ByteArraySource
from clickhouse_connect.driver.exceptions import DataError, NotSupportedError
from clickhouse_connect.driver.httpclient import HttpClient
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext


def test_variant_data_size():
    v_type = get_from_name("Variant(UInt8, String)")

    assert v_type.data_size([]) == 1
    assert v_type.data_size([1, 2, 3]) == 2
    assert v_type.data_size([1, "hello"]) == 4
    assert v_type.data_size([typed_variant(1, "UInt8"), typed_variant("a", "String")]) == 2


def test_variant_invalid_data_size():
    v_type = get_from_name("Variant(UInt8, Int32)")

    with pytest.raises(DataError):
        v_type.data_size(["not an int"])


def test_variant_canonical_order_drives_discriminators():
    v_type = get_from_name("Variant(UInt8, String)")

    assert v_type.name == "Variant(String, UInt8)"
    assert [element.name for element in v_type.element_types] == ["String", "UInt8"]
    assert v_type._resolve_disc("user_1") == (0, "user_1")
    assert v_type._resolve_disc(13) == (1, 13)

    dest = bytearray()
    v_type.write_column_data(["user_1", 13, None], dest, InsertContext("", [], []))
    assert dest == b"\x00\x01\xff\x06user_1\x0d"

    source = ByteArraySource(dest)
    state = dynamic.VariantState(0, [None, None])
    assert v_type.read_column_data(source, 3, QueryContext(), state) == ["user_1", 13, None]


@pytest.mark.parametrize(
    "first, second",
    [
        ("Tuple(`A` UInt8)", "Tuple(UInt8)"),
        ("Tuple(`MiXeD` UInt8)", "Tuple(UInt8)"),
        ("Tuple(`values` UInt8)", "Tuple(a UInt8)"),
        ("Tuple(`from` UInt8)", "Tuple(b UInt8)"),
        ("Tuple(Z UInt8)", "Tuple(`FrOm` UInt8)"),
        ("Tuple(Z UInt8)", "Tuple(`NuLl` UInt8)"),
        ("Tuple(Z UInt8)", "Tuple(`ALL` UInt8)"),
        ("Tuple(A UInt8)", "Tuple(`9id` UInt8)"),
        ("Tuple(A UInt8)", "Tuple(`0 id` UInt8)"),
        ("Array(Tuple(A UInt8))", "Array(Tuple(UInt8))"),
        ("Map(String, Tuple(`A` UInt8))", "Map(String, Tuple(UInt8))"),
        ("Tuple(Nullable(Tuple(`A` UInt8)))", "Tuple(Nullable(Tuple(UInt8)))"),
        ("Tuple(A LowCardinality(Nullable(String)))", "Tuple(LowCardinality(Nullable(String)))"),
        ("Tuple(outer Tuple(`A` UInt8))", "Tuple(outer Tuple(UInt8))"),
        ("Tuple(Variant(String, Tuple(A UInt8)))", "Tuple(Variant(String, Tuple(UInt8)))"),
    ],
)
def test_variant_tuple_member_order(first, second):
    first_name, second_name = get_from_name(first).name, get_from_name(second).name
    variant = get_from_name(f"Variant({second}, {first})")

    assert [member.name for member in variant.element_types] == [first_name, second_name]
    assert variant.name == f"Variant({first_name}, {second_name})"


@pytest.mark.parametrize("shape, field", [("{}", "cache_scalar"), ("Array(Map(String, Tuple(v {})))", "cache_nested")])
@pytest.mark.parametrize("server_first", [False, True])
def test_variant_type_cache_preserves_server_order(shape, field, server_first):
    if server_first:
        field = f"{field}2"
    declaration = f"Variant(Tuple({field} UInt8), Tuple(values String))"
    type_name = shape.format(declaration)
    if server_first:
        server = _get_from_server_name(type_name)
        client = get_from_name(type_name)
    else:
        client = get_from_name(type_name)
        server = _get_from_server_name(type_name)
    assert server is _get_from_server_name(type_name)
    assert client is get_from_name(type_name)
    assert server is not client
    assert declaration in server.insert_name
    modern_order = f"Variant(Tuple(`values` String), Tuple({field} UInt8))"
    assert modern_order in client.insert_name


def test_variant_numpy_sample_size():
    np = pytest.importorskip("numpy")
    variant = get_from_name("Variant(String, UInt8)")

    assert variant.data_size(np.array([13, 79], dtype=object)) == 2


@pytest.mark.parametrize(
    "type_name, rejects",
    [
        ("Variant(Tuple(a UInt8), Tuple(vAlUeS UInt8))", True),
        ("Array(Tuple(v Map(UInt8, Variant(Tuple(b UInt8), Tuple(from UInt8)))))", True),
        ("Variant(Array(Tuple(b UInt8)), Array(Tuple(from UInt8)))", True),
        ("Variant(Tuple(A UInt8), Tuple(from UInt8))", False),
        ("Variant(Tuple(a UInt8), Tuple(`from x` UInt8))", False),
        ("Tuple(from Variant(String, UInt8))", False),
        ("JSON(p Variant(Tuple(a UInt8), Tuple(values UInt8)))", False),
        ("Array(JSON(p Variant(Tuple(a UInt8), Tuple(values UInt8))))", False),
    ],
)
def test_legacy_variant_order_guard(type_name, rejects):
    ch_type = get_from_name(type_name)
    if rejects:
        with pytest.raises(NotSupportedError, match="Variant member order differs"):
            dynamic._validate_variant_order(ch_type)
    else:
        dynamic._validate_variant_order(ch_type)


@pytest.mark.parametrize("version, rejects", [("26.4.5.143", True), ("26.5.1.882", False)])
def test_legacy_variant_order_cutoff(version, rejects):
    client = HttpClient.__new__(HttpClient)
    init_result = InitializationResult(
        server_info=ServerInfo(version, datetime.timezone.utc, {}),
        client_setting_writes=(),
        protocol_version=0,
        timezone_dst_safe=True,
        apply_server_timezone=False,
        builtin_settings=frozenset(),
    )
    client._apply_init_result(init_result)
    variant = get_from_name("Variant(Tuple(a UInt8), Tuple(values UInt8))")
    context = InsertContext("test_variant", ["v"], [variant])

    if rejects:
        with pytest.raises(NotSupportedError, match="Variant member order differs"):
            client._validate_insert_variant_order(context)
    else:
        client._validate_insert_variant_order(context)


def test_typed_variant_with_nested_server_order():
    member = "Array(Variant(Tuple(a UInt8), Tuple(values UInt8)))"
    variant = _get_from_server_name(f"Variant({member}, String)")
    value = typed_variant([typed_variant({"values": 79}, "Tuple(values UInt8)")], member)

    dest = bytearray()
    variant.write_column([value], dest, InsertContext("", [], []))

    assert dest == bytes(16) + b"\x00\x01" + bytes(7) + b"\x01\x4f"


def _json_insert_prefix(ch_type) -> bytes:
    prefix = bytearray()
    ch_type.write_column_prefix(prefix)
    return bytes(prefix)


def test_json_insert_uses_native_serialization():
    json_type = get_from_name("JSON")

    assert json_type.insert_name == "JSON"
    assert _json_insert_prefix(json_type) == b"\x01\x00\x00\x00\x00\x00\x00\x00"  # serialization version 1 (UInt64 LE)

    # The deprecated module attribute is inert, including for wrapped shapes.
    original = dynamic.json_serialization_format
    dynamic.json_serialization_format = 0
    try:
        assert json_type.insert_name == "JSON"
        assert _json_insert_prefix(json_type) == b"\x01\x00\x00\x00\x00\x00\x00\x00"
        assert get_from_name("Array(JSON)").insert_name == "Array(JSON)"
        assert get_from_name("Map(String, JSON)").insert_name == "Map(String, JSON)"
        assert get_from_name("Tuple(v JSON)").insert_name == "Tuple(`v` JSON)"
    finally:
        dynamic.json_serialization_format = original


def test_dynamic_prefix_sorts_shared_variant():
    # Prefix: struct_version=1, max_dynamic_types=1, num_variants=1, "UInt64",
    # discriminator_format=0. UInt64 and SharedVariant have no per-column prefix.
    prefix = (
        b"\x01\x00\x00\x00\x00\x00\x00\x00"  # struct_version = 1 (UInt64 LE)
        b"\x01"  # max_dynamic_types leb128 = 1
        b"\x01"  # num_variants leb128 = 1
        b"\x06UInt64"  # leb128 length 6 + type name
        b"\x00\x00\x00\x00\x00\x00\x00\x00"  # discriminator_format = 0 (UInt64 LE)
    )
    # One row, discriminator=1 pointing at UInt64 in the sorted list [SharedVariant, UInt64],
    # followed by the 8-byte UInt64 value 100.
    data = b"\x01" + b"\x64\x00\x00\x00\x00\x00\x00\x00"

    source = ByteArraySource(prefix + data)
    ctx = QueryContext()

    state = read_dynamic_prefix(None, source, ctx)
    assert [t.name for t in state.variant_types] == ["SharedVariant", "UInt64"]

    column = read_variant_column(source, 1, ctx, state.variant_types, state.variant_states)
    assert column == [100]


def test_dynamic_prefix_sorts_tuple_members_by_server_name():
    prefix = b"\x02\x00\x00\x00\x00\x00\x00\x00\x02\x0eTuple(A UInt8)\x0cTuple(UInt8)\x00\x00\x00\x00\x00\x00\x00\x00"
    source = ByteArraySource(prefix + b"\x01\x02\x0d\x4f")
    ctx = QueryContext()
    state = read_dynamic_prefix(None, source, ctx)

    assert read_variant_column(source, 2, ctx, state.variant_types, state.variant_states) == [{"A": 13}, (79,)]


@pytest.mark.parametrize(
    "encoded, expected",
    [
        pytest.param(b"\x1e\x01\x02\x0d\x4f", [13, 79], id="array"),
        pytest.param(b"\x1e\x23\x01\x03\x00\x0d\x01\x00\x4f", [13, None, 79], id="array-nullable"),
        pytest.param(b"\x1f\x02\x01\x15\x0d\x06user_1", (13, "user_1"), id="tuple"),
        pytest.param(b"\x1e\x1f\x01\x01\x02\x0d\x4f", [(13,), (79,)], id="array-tuple"),
        pytest.param(b"\x1f\x00", (), id="empty-tuple"),
        pytest.param(b"\x1e\x00\x00", [], id="empty-array"),
        pytest.param(b"\x20\x01\x01n\x01\x0d", {"n": 13}, id="named-tuple"),
        pytest.param(b"\x27\x15\x01\x01\x01n\x0d", {"n": 13}, id="map"),
        pytest.param(b"\x23\x01\x00\x0d", 13, id="nullable"),
        pytest.param(b"\x23\x01\x01", None, id="nullable-null"),
        pytest.param(b"\x26\x15\x06user_1", "user_1", id="low-cardinality"),
        pytest.param(b"\x2b\x20\x01\x0d", 13, id="dynamic"),
        pytest.param(b"\x2b\x20\x00", None, id="dynamic-null"),
        pytest.param(b"\x30\x00\x00\x10\x00\x00\x00\x01\x01n\x01\x0d", {"n": 13}, id="json"),
    ],
)
def test_dynamic_shared_compound_values(encoded, expected):
    assert dynamic.decode_shared_variant_value(encoded, QueryContext()) == expected


@pytest.mark.parametrize("decode", [dynamic.decode_shared_variant_value, dynamic.decode_shared_data_value])
@pytest.mark.parametrize("read_format,expected", [("native", "00ff80"), ("bytes", b"\x00\xff\x80")])
def test_dynamic_shared_non_utf8_string(decode, read_format, expected):
    ctx = QueryContext(query_formats={"String": read_format})
    assert decode(b"\x15\x03\x00\xff\x80", ctx) == expected


@pytest.mark.parametrize("decode", [dynamic.decode_shared_variant_value, dynamic.decode_shared_data_value])
def test_shared_string_bytes_with_numpy_string_limit(decode):
    np = pytest.importorskip("numpy")
    ctx = QueryContext(query_formats={"String": "bytes"}, use_numpy=True, max_str_len=4)
    value = decode(b"\x15\x08abcdefgh", ctx)
    assert isinstance(value, np.str_)
    assert value == "abcd"


@pytest.mark.parametrize("shape", ["scalar", "array", "tuple", "array_tuple", "nullable"])
@pytest.mark.parametrize("formatted", [False, True])
@pytest.mark.parametrize(
    "type_bytes, payload, type_name, read_format, native_value, formatted_value",
    [
        (b"\x0f", b"\x0cM", "Date", "int", datetime.date(2024, 1, 2), 19724),
        (b"\x10", (-1).to_bytes(4, "little", signed=True), "Date32", "int", datetime.date(1969, 12, 31), -1),
        (b"\x11", bytes(4), "DateTime", "int", datetime.datetime(1970, 1, 1), 0),
        (
            b"\x12\x10America/New_York",
            (1705321845).to_bytes(4, "little"),
            "DateTime",
            "int",
            datetime.datetime(2024, 1, 15, 7, 30, 45, tzinfo=ZoneInfo("America/New_York")),
            1705321845,
        ),
        (
            b"\x13\x03",
            (1705321845123).to_bytes(8, "little"),
            "DateTime64",
            "int",
            datetime.datetime(2024, 1, 15, 12, 30, 45, 123000),
            1705321845123,
        ),
        (
            b"\x14\x03\x10America/New_York",
            (1705321845123).to_bytes(8, "little"),
            "DateTime64",
            "int",
            datetime.datetime(2024, 1, 15, 7, 30, 45, 123000, tzinfo=ZoneInfo("America/New_York")),
            1705321845123,
        ),
        (
            b"\x1d",
            bytes(range(7, -1, -1)) + bytes(range(15, 7, -1)),
            "UUID",
            "string",
            UUID("00010203-0405-0607-0809-0a0b0c0d0e0f"),
            "00010203-0405-0607-0809-0a0b0c0d0e0f",
        ),
        (b"\x28", b"\x01\x02\x03\x04", "IPv4", "string", IPv4Address("4.3.2.1"), "4.3.2.1"),
        (b"\x29", IPv6Address("2001:db8::13").packed, "IPv6", "string", IPv6Address("2001:db8::13"), "2001:db8::13"),
        (b"\x31", bytes(2), "BFloat16", "native", 0.0, 0.0),
        (b"\x32", (-3723).to_bytes(4, "little", signed=True), "Time", "int", datetime.timedelta(seconds=-3723), -3723),
        (
            b"\x34\x03",
            (-3723125).to_bytes(8, "little", signed=True),
            "Time64",
            "int",
            datetime.timedelta(seconds=-3723, milliseconds=-125),
            -3723125,
        ),
    ],
    ids=["date", "date32", "datetime", "datetime-tz", "datetime64", "datetime64-tz", "uuid", "ipv4", "ipv6", "bfloat16", "time", "time64"],
)
def test_dynamic_shared_scalar_values(shape, formatted, type_bytes, payload, type_name, read_format, native_value, formatted_value):
    expected = formatted_value if formatted else native_value
    if shape == "nullable":
        type_bytes = b"\x23" + type_bytes
        payload = b"\x00" + payload
    if "tuple" in shape:
        type_bytes = b"\x1f\x01" + type_bytes
        expected = (expected,)
    if "array" in shape:
        type_bytes = b"\x1e" + type_bytes
        payload = b"\x01" + payload
        expected = [expected]
    ctx = QueryContext(query_formats={type_name.swapcase(): read_format} if formatted else None)
    assert dynamic.decode_shared_variant_value(type_bytes + payload, ctx) == expected


@pytest.mark.parametrize(
    "encoded, expected",
    [
        pytest.param(b"\x1e", b"\x1e", id="truncated-type"),
        pytest.param(b"\x1e\x01\x02\x0d", b"\x1e\x01\x02\x0d", id="truncated-array"),
        pytest.param(b"\x1e\x01\x01\x0d\xff", b"\x1e\x01\x01\x0d\xff", id="trailing-bytes"),
        pytest.param(b"\x1f\x01\x2a", b"\x1f\x01\x2a", id="unsupported-nested-type"),
        pytest.param(b"\x27\x15", "\x27\x15", id="printable-truncated-type"),
        pytest.param(b"\x27\x15\x01\x00z", "\x27\x15\x01\x00z", id="printable-trailing-bytes"),
        pytest.param(b"\x0f\x0c", b"\x0f\x0c", id="truncated-date"),
        pytest.param(b"\x28\x01\x02\x03", "\x28\x01\x02\x03", id="printable-truncated-scalar"),
        pytest.param(b"\x15\x05\x1e\x01\x02\x0d\x4f", "\x1e\x01\x02\x0d\x4f", id="encoded-string-collision"),
        pytest.param(b"\x01user_1", "\x01user_1", id="scalar-length-mismatch"),
        pytest.param(b"\xff", None, id="null-sentinel"),
        pytest.param(b"", "", id="empty-string"),
    ],
)
def test_dynamic_shared_compound_fallback(encoded, expected):
    assert dynamic.decode_shared_variant_value(encoded, QueryContext()) == expected


@pytest.mark.parametrize("prefix", [" ", "#", "&", "'", "+", "0", "-", ",", "6", "7"])
def test_dynamic_shared_plain_string(prefix):
    value = prefix + "user_1"
    assert dynamic.decode_shared_variant_value(value.encode(), QueryContext()) == value


@pytest.mark.parametrize("value", [b",user_1", b"," + b"u" * 256])
def test_dynamic_plain_comma_string_skips_binary_decoder(monkeypatch, value):
    def unexpected_decode(*_args, **_kwargs):
        pytest.fail("Plain text must not enter the binary decoder")

    monkeypatch.setattr(dynamic, "_decode_binary_value", unexpected_decode)
    assert dynamic.decode_shared_variant_value(value, QueryContext()) == value.decode("utf8")
