"""SimpleAggregateFunction values use the binary encoding of their storage type."""

import pytest

from clickhouse_connect.datatypes.binary_value import UnsupportedBinaryTypeError, _decode_binary_value
from clickhouse_connect.datatypes.dynamic import decode_shared_variant_value
from clickhouse_connect.driver.query import QueryContext


def _aggregate(name, storage, value, parameters=()):
    encoded_name = name.encode("ascii")
    return (
        b"\x2e" + bytes((len(encoded_name),)) + encoded_name + bytes((len(parameters),)) + b"".join(parameters) + b"\x01" + storage + value
    )


# v26.11.7.10-stable's encodeAggregateFunction writes parameters with
# encodeField: UInt64(10) is 01 0a, not a fixed-width UInt64 payload.
CASES = [
    pytest.param(_aggregate("sum", b"\x04", (7).to_bytes(8, "little")), 7, id="sum-uint64"),
    pytest.param(_aggregate("min", b"\x09", (-7).to_bytes(4, "little", signed=True)), -7, id="min-int32"),
    pytest.param(_aggregate("any", b"\x15", b"\x01x"), "x", id="any-string"),
    pytest.param(_aggregate("any", b"\x23\x15", b"\x01"), None, id="nullable-null"),
    pytest.param(_aggregate("any", b"\x23\x15", b"\x00\x01x"), "x", id="nullable-value"),
    pytest.param(_aggregate("groupUniqArrayArray", b"\x1e\x01", b"\x02\x03\x04", [b"\x01\x0a"]), [3, 4], id="uint64-parameter"),
    pytest.param(_aggregate("groupUniqArrayArray", b"\x1e\x01", b"\x02\x03\x04", [b"\x02\x14"]), [3, 4], id="int64-parameter"),
    pytest.param(
        _aggregate(
            "sumMap",
            b"\x1f\x02\x1e\x09\x1e\x0a",
            b"\x01" + (3).to_bytes(4, "little", signed=True) + b"\x01" + (7).to_bytes(8, "little", signed=True),
        ),
        ([3], [7]),
        id="summap-tuple-storage",
    ),
    pytest.param(
        b"\x1e" + _aggregate("sum", b"\x04", b"\x02" + (7).to_bytes(8, "little") + (13).to_bytes(8, "little")),
        [7, 13],
        id="array-of-aggregate",
    ),
    pytest.param(_aggregate("any", b"\x1f\x02\x01\x15", b"\x0d\x01x"), (13, "x"), id="aggregate-tuple"),
]


@pytest.mark.parametrize("encoded,expected", CASES)
@pytest.mark.parametrize("decode", [_decode_binary_value, decode_shared_variant_value])
def test_simpleaggregate_shared_value(decode, encoded, expected):
    assert decode(encoded, QueryContext()) == expected


@pytest.mark.parametrize("decode", [_decode_binary_value, decode_shared_variant_value])
def test_simpleaggregate_preserves_storage_read_format(decode):
    encoded = _aggregate("any", b"\x15", b"\x01x")
    assert decode(encoded, QueryContext(query_formats={"String": "bytes"})) == b"x"


@pytest.mark.parametrize(
    "encoded",
    [
        pytest.param(b"\x2e\x03sum\x00\x00", id="no-storage-type"),
        pytest.param(b"\x2e\x03sum\x00\x02\x01\x01\x07", id="multiple-arguments"),
        pytest.param(b"\x2e\x03sum\x01\x40", id="unknown-parameter"),
        pytest.param(b"\x2e\x03sum\x01\x0c\x7f", id="parameter-string-too-long"),
        pytest.param(b"\x2e\x03sum\x01\x0d\x7f", id="parameter-array-too-long"),
    ],
)
def test_unsupported_simpleaggregate_metadata_keeps_fallback(encoded):
    with pytest.raises(UnsupportedBinaryTypeError):
        _decode_binary_value(encoded, QueryContext())
    assert decode_shared_variant_value(encoded, QueryContext()) == encoded.decode("utf-8")


def test_plain_string_starting_with_type_index_remains_plain():
    assert decode_shared_variant_value(b".plain text", QueryContext()) == ".plain text"
