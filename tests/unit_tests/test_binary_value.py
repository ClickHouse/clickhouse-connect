import struct
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from clickhouse_connect.datatypes.binary_value import (
    MAX_ZERO_WIDTH_ELEMENTS,
    UnsupportedBinaryTypeError,
    _decode_binary_value,
)
from clickhouse_connect.datatypes.dynamic import decode_shared_data_value, decode_shared_variant_value
from clickhouse_connect.driver.exceptions import StreamCompleteException
from clickhouse_connect.driver.query import QueryContext


def _leb128(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _i32(value: int) -> bytes:
    return value.to_bytes(4, "little", signed=True)


def _i64(value: int) -> bytes:
    return value.to_bytes(8, "little", signed=True)


CTX = QueryContext()

DECODE_CASES = [
    pytest.param(b"\x01\x05", 5, id="uint8"),
    pytest.param(b"\x15\x05hello", "hello", id="string"),
    pytest.param(b"\x0f\x19\x4d", date(2024, 1, 15), id="date"),
    pytest.param(
        b"\x13\x03" + _i64(1705321845123),
        datetime(2024, 1, 15, 12, 30, 45, 123000),
        id="datetime64",
    ),
    pytest.param(
        b"\x12\x10America/New_York" + (1705321845).to_bytes(4, "little"),
        datetime(2024, 1, 15, 7, 30, 45, tzinfo=ZoneInfo("America/New_York")),
        id="datetime-tz",
    ),
    pytest.param(
        b"\x14\x03\x10America/New_York" + _i64(1705321845123),
        datetime(2024, 1, 15, 7, 30, 45, 123000, tzinfo=ZoneInfo("America/New_York")),
        id="datetime64-tz",
    ),
    pytest.param(
        b"\x34\x09" + _i64(3723123456789),
        timedelta(seconds=3723, microseconds=123456),
        id="time64",
    ),
    pytest.param(
        b"\x1d" + bytes(range(7, -1, -1)) + bytes(range(15, 7, -1)),
        UUID("00010203-0405-0607-0809-0a0b0c0d0e0f"),
        id="uuid-word-order",
    ),
    pytest.param(
        b"\x1e\x23\x09" + b"\x03" + b"\x00" + _i32(1) + b"\x01" + b"\x00" + _i32(3),
        [1, None, 3],
        id="array-nullable-int32",
    ),
    pytest.param(
        b"\x1e\x26\x23\x15" + b"\x02" + b"\x01" + b"\x00\x01x",
        [None, "x"],
        id="array-lowcardinality-nullable-string",
    ),
    pytest.param(
        b"\x27\x15\x04" + b"\x02" + b"\x01a" + (1).to_bytes(8, "little") + b"\x01b" + (2).to_bytes(8, "little"),
        {"a": 1, "b": 2},
        id="map-string-uint64",
    ),
    pytest.param(
        b"\x1f\x02\x09\x15" + _i32(13) + b"\x01x",
        (13, "x"),
        id="tuple-unnamed",
    ),
    pytest.param(
        b"\x20\x02\x01n\x09\x01s\x15" + _i32(13) + b"\x01x",
        {"n": 13, "s": "x"},
        id="tuple-named",
    ),
    pytest.param(
        b"\x1f\x01\x23\x15" + b"\x01",
        (None,),
        id="tuple-nullable-null-element",
    ),
    # Array(Dynamic) [7, "a", None]: each element self-describing, null as
    # the bare Nothing type, exactly as SerializationDynamic writes it
    pytest.param(
        b"\x1e\x2b\x20" + b"\x03" + b"\x0a" + _i64(7) + b"\x15\x01a" + b"\x00",
        [7, "a", None],
        id="array-dynamic-with-null",
    ),
    # the exact bytes from issue #897: Array(JSON) [{"k": "v"}]
    pytest.param(
        b"\x1e\x30\x00\x00\x10\x00\x00\x00" + b"\x01\x01\x01k\x15\x01v",
        [{"k": "v"}],
        id="array-json-dynamic-path",
    ),
    # JSON with a typed path (a Int32): the value is not self describing.
    # Dynamic shared storage retains these typed paths.
    pytest.param(
        b"\x30\x00\x00\x10\x01\x01a\x09\x00\x00" + b"\x01\x01a" + _i32(13),
        {"a": 13},
        id="json-typed-path",
    ),
    # JSON type encoding carrying SKIP and SKIP REGEXP entries, which the
    # parser must consume even though they do not affect the value
    pytest.param(
        b"\x30\x00\x00\x10\x00\x01\x01s\x01\x01r" + b"\x01\x01k\x15\x01v",
        {"k": "v"},
        id="json-skip-lists",
    ),
    pytest.param(b"\x1e\x00\x00", [], id="array-nothing-empty"),
    pytest.param(b"\x1e\x16\x20\x00", [], id="array-fixed-string-empty"),
    pytest.param(b"\x1e\x23\x16\x10\x01\x01", [None], id="array-nullable-fixed-string-null"),
    pytest.param(b"\x1f\x02\x23\x16\x40\x01\x01\x07", (None, 7), id="tuple-nullable-fixed-string-null"),
    pytest.param(b"\x27\x15\x16\x14\x00", {}, id="map-fixed-string-empty"),
    pytest.param(b"\x1e\x16" + _leb128(0xFFFFFF) + b"\x00", [], id="array-max-fixed-string-empty"),
    pytest.param(b"\x1e\x1e\x1f\x00" + b"\x02\x02\x01", [[(), ()], [()]], id="array-array-empty-tuple"),
]


@pytest.mark.parametrize("encoded,expected", DECODE_CASES)
def test_decode_binary_value(encoded: bytes, expected):
    assert _decode_binary_value(encoded, CTX) == expected


@pytest.mark.parametrize("decode", [decode_shared_data_value, decode_shared_variant_value])
@pytest.mark.parametrize(
    "encoded, query_formats, expected",
    [
        (b"\x27\x15\x01\x02\x01n\x0d\x01n\x4f", {"mAp": "pairs"}, [("n", 13), ("n", 79)]),
        (b"\x20\x02\x01n\x01\x01s\x15\x0d\x01x", {"tUpLe": "tuple"}, (13, "x")),
        (b"\x20\x02\x01n\x01\x01s\x15\x0d\x01x", {"Tuple": "json"}, b'{"n":13,"s":"x"}'),
        (b"\x1f\x02\x01\x15\x0d\x01x", {"Tuple": "json"}, (13, "x")),
        (b"\x1e\x15\x01\x01x", {"sTrInG": "bytes"}, [b"x"]),
        (b"\x23\x15\x00\x01x", {"String": "bytes"}, b"x"),
    ],
)
def test_shared_compound_read_formats(decode, encoded, query_formats, expected):
    assert decode(encoded, QueryContext(query_formats=query_formats)) == expected


def test_shared_json_string_format():
    encoded = b"\x30\x00\x00\x10\x00\x00\x00\x01\x01n\x01\x0d"
    ctx = QueryContext(query_formats={"jSoN": "string"})
    assert decode_shared_variant_value(encoded, ctx) == b'{"n":13}'
    # An enclosing JSON column applies its format after it assembles all paths.
    assert decode_shared_data_value(encoded, ctx) == {"n": 13}


@pytest.mark.parametrize("use_numpy", [False, True])
@pytest.mark.parametrize(
    "encoded, expected",
    [
        (b"\x1e\x01\x03\x0d\x00\x4f", [13, 0, 79]),
        (b"\x1f\x01\x0e" + bytes(8), (0.0,)),
        (b"\x1f\x01\x2d\x00", (False,)),
        (b"\x36\x0d\x01\x01" + bytes(4), [0.0]),
    ],
)
def test_shared_compound_zero_values(encoded, expected, use_numpy):
    if use_numpy:
        pytest.importorskip("numpy")
    assert decode_shared_variant_value(encoded, QueryContext(use_numpy=use_numpy)) == expected


REJECT_CASES = [
    # Array(Tuple()) with a count past the zero-width bound: elements occupy
    # zero bytes, so the count must be bounded explicitly
    pytest.param(b"\x1e\x1f\x00" + _leb128(MAX_ZERO_WIDTH_ELEMENTS + 1), id="zero-width-bomb"),
    # Array(Array(Tuple())) where no single count exceeds the bound but the
    # nested counts together exhaust the shared zero-width budget
    pytest.param(
        b"\x1e\x1e\x1f\x00" + b"\x02" + _leb128(1) + _leb128(MAX_ZERO_WIDTH_ELEMENTS),
        id="nested-zero-width-bomb",
    ),
    # Array(UInt8) count far past the remaining bytes
    pytest.param(b"\x1e\x01" + _leb128(2**40), id="count-exceeds-input"),
    # DateTime64 with a sub-second scale past 9
    pytest.param(b"\x13\x0a", id="scale-too-large"),
    # the server never serializes Nothing values
    pytest.param(b"\x1e\x00\x03", id="array-nothing-nonzero-count"),
    pytest.param(b"\x00", id="bare-nothing"),
    # trailing garbage after a complete value
    pytest.param(b"\x01\x05\xff", id="trailing-bytes"),
    pytest.param(b"\xfe", id="unsupported-index"),
    pytest.param(b"\x36\x01\x01\x01\x0d", id="qbit-invalid-element"),
    pytest.param(b"\x36\x0d\x00\x00", id="qbit-zero-dimension"),
    pytest.param(b"\x36\x0d\x02\x01" + bytes(4), id="qbit-dimension-mismatch"),
    pytest.param(b"\x37\x07\x10\x00\x10" + bytes(16), id="qbit-zero-stride"),
    pytest.param(b"\x37\x07\x0c\x08\x0c" + bytes(12), id="qbit-uneven-groups"),
    pytest.param(b"\x37\x07\x08\x04\x08" + bytes(8), id="qbit-unaligned-stride"),
    pytest.param(b"\x1e\x37\x07" + _leb128(8 * 1025) + b"\x08\x00", id="qbit-too-many-groups"),
    pytest.param(b"\x36\x0e" + _leb128(2**40) * 2, id="qbit-count-exceeds-input"),
    pytest.param(b"\x16\x20", id="fixed-string-value-exceeds-input"),
    pytest.param(b"\x1e\x16" + _leb128(0x1000000) + b"\x00", id="fixed-string-width-exceeds-limit"),
    pytest.param(b"\x30\x00\x00\x00\x00\x00\x00" + _leb128(2**40), id="json-value-path-count"),
    pytest.param(bytes.fromhex("300000000000000180808080808080804078"), id="json-value-path-length"),
    pytest.param(b"\x17" + _leb128(2**40), id="enum-label-count"),
    pytest.param(b"\x17\x01" + _leb128(2**40), id="enum8-label-length"),
    pytest.param(b"\x18\x01" + _leb128(2**40), id="enum16-label-length"),
    pytest.param(b"\x2c" + _leb128(2**40), id="custom-name-length"),
    pytest.param(b"\x12" + _leb128(2**40), id="timezone-name-length"),
    pytest.param(b"\x20\x01" + _leb128(2**40), id="tuple-name-length"),
]


@pytest.mark.parametrize("encoded", REJECT_CASES)
def test_decode_binary_value_rejects(encoded: bytes):
    with pytest.raises(UnsupportedBinaryTypeError):
        _decode_binary_value(encoded, CTX)


@pytest.mark.parametrize(
    "encoded",
    [
        # Array(Int32) declaring 2 elements but carrying 1
        pytest.param(b"\x1e\x09\x02" + _i32(1), id="truncated-value"),
        # Array type encoding with no element type
        pytest.param(b"\x1e", id="truncated-type"),
        pytest.param(b"\x36\x0d\x08", id="qbit-missing-count"),
        pytest.param(b"\x36\x0e\x01\x01" + bytes(7), id="qbit-truncated-value"),
    ],
)
def test_decode_binary_value_truncated(encoded: bytes):
    with pytest.raises(StreamCompleteException):
        _decode_binary_value(encoded, CTX)


@pytest.mark.parametrize(
    "encoded",
    [
        pytest.param(b"\x1e\x1f\x00" + _leb128(MAX_ZERO_WIDTH_ELEMENTS + 1), id="zero-width-bomb"),
        pytest.param(b"\x36\x0d\x08", id="qbit-missing-count"),
        pytest.param(b"\x1e\x09\x02" + _i32(1), id="truncated-value"),
    ],
)
def test_shared_data_value_falls_back_to_raw_bytes(encoded: bytes):
    # the public entry point never raises; undecodable input comes back verbatim
    assert decode_shared_data_value(encoded, CTX) == encoded


@pytest.mark.parametrize("index,precision,size", [(0x19, 9, 4), (0x1A, 18, 8), (0x1B, 38, 16), (0x1C, 76, 32)])
@pytest.mark.parametrize("scale", [0, 2, "max"])
@pytest.mark.parametrize("decoder", [_decode_binary_value, decode_shared_data_value, decode_shared_variant_value])
def test_decimal_single_values(index, precision, size, scale, decoder):
    scale = precision if scale == "max" else scale
    payload = bytes((index, precision, scale)) + (-13).to_bytes(size, "little", signed=True)
    assert decoder(payload, CTX) == Decimal((1, (1, 3), -scale))


@pytest.mark.parametrize(
    "encoded,expected",
    [
        (b"\x16\x03x\x00\xff", b"x\x00\xff"),
        (b"\x17\x01\x06user_1\xfd\xfd", "user_1"),
        (b"\x18\x01\x06user_2\x2d\x01\x2d\x01", "user_2"),
        (b"\x22\x0a" + _i64(-13), -13),
        (b"\x2c\x05Point" + struct.pack("<dd", 1.5, -2.5), (1.5, -2.5)),
        (b"\x2c\x04Ring\x01" + struct.pack("<dd", 1.5, -2.5), [(1.5, -2.5)]),
        (b"\x2c\x0aMultiPoint\x01" + struct.pack("<dd", 1.5, -2.5), [(1.5, -2.5)]),
        (b"\x1f\x01\x16\x01x", (b"x",)),
        (b"\x36\x0d\x04\x04" + struct.pack("<4f", 1, 2, 3, 4), [1.0, 2.0, 3.0, 4.0]),
        (b"\x36\x0e\x02\x02" + struct.pack("<2d", 0.5, -1.25), [0.5, -1.25]),
        (b"\x37\x07\x10\x08\x10" + struct.pack("<16b", *range(-8, 8)), list(range(-8, 8))),
        (b"\x1e\x36\x31\x01\x02\x01\xc0\x3f\x01\x00\xc0", [[1.5], [-2.0]]),
        (b"\x1e\x1f\x02\x36\x07\x01\x01\x01\x01\xff\x0d", [([-1], 13)]),
        (b"\x23\x36\x0d" + _leb128(128) + b"\x01", None),
    ],
)
def test_shared_scalar_prefixes(encoded, expected):
    assert _decode_binary_value(encoded, CTX) == expected
    assert decode_shared_variant_value(encoded, CTX) == expected
    assert decode_shared_data_value(encoded, CTX) == expected


@pytest.mark.parametrize("type_prefix,value_prefix", [(b"", b""), (b"\x1e", b"\x01"), (b"\x1f\x01", b""), (b"\x1e\x1f\x01", b"\x01")])
def test_shared_geometry_falls_back_to_raw_bytes(type_prefix, value_prefix):
    encoded = type_prefix + b"\x2c\x08Geometry" + value_prefix + b"\x03" + struct.pack("<dd", 1.5, -2.5)
    with pytest.raises(UnsupportedBinaryTypeError, match="Geometry"):
        _decode_binary_value(encoded, CTX)
    assert decode_shared_variant_value(encoded, CTX) == encoded
    assert decode_shared_data_value(encoded, CTX) == encoded


@pytest.mark.parametrize(
    "prefix,ticks,expected",
    [
        (b"\x13\x08", 170416464512345678, datetime(2024, 1, 2, 3, 4, 5, 123456)),
        (b"\x34\x01", -11, timedelta(seconds=-1.1)),
    ],
)
def test_shared_temporal_scale_without_numpy_unit(prefix, ticks, expected):
    pytest.importorskip("numpy")
    context = QueryContext(use_numpy=True)
    assert _decode_binary_value(prefix + _i64(ticks), context) == expected


@pytest.mark.parametrize(
    "prefix,ticks,query_formats,expected",
    [
        (b"\x13\x08", 170416464512345678, {"dAtEtImE64": "int"}, 170416464512345678),
        (b"\x34\x01", 11, {"Time64": "int"}, 11),
        (b"\x34\x01", -11, {"Time64": "string"}, "-000:00:01.1"),
        (b"\x34\x01", 11, {"Time64": "time"}, time(0, 0, 1, 100000)),
    ],
)
def test_shared_odd_scale_temporal_read_formats(prefix, ticks, query_formats, expected):
    pytest.importorskip("numpy")
    context = QueryContext(use_numpy=True, query_formats=query_formats)
    assert _decode_binary_value(prefix + _i64(ticks), context) == expected


@pytest.mark.parametrize("timezone_source", ["column", "response"])
def test_shared_odd_scale_preserves_active_timezone(timezone_source):
    pytest.importorskip("numpy")
    zone = ZoneInfo("Asia/Tokyo")
    context = QueryContext(use_numpy=True)
    if timezone_source == "column":
        context.column_tz = zone
    else:
        context.response_tz = zone
    encoded = b"\x13\x02" + _i64(170416464513)
    result = _decode_binary_value(encoded, context)
    assert result == datetime(2024, 1, 2, 12, 4, 5, 130000, tzinfo=zone)
    assert result.tzinfo == zone
