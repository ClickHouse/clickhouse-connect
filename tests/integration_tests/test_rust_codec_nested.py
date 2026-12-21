"""Native codecs preserve the same scalar types inside object-valued columns."""

import json
import struct
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from clickhouse_connect.driver.common import write_leb128
from clickhouse_connect.driver.exceptions import ProgrammingError
from tests.helpers import exact_cells

pytest.importorskip("_ch_core")
np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")


def _assert_outputs(client_factory, call, consume_stream, query, method, extended, **kwargs):
    python = client_factory(native_codec="python")
    rust = client_factory(native_codec="rust_strict")
    kwargs["settings"] = {"max_block_size": 2, "max_threads": 1, **kwargs.pop("settings", {})}
    if method == "query_df":
        kwargs["use_extended_dtypes"] = extended
    expected = call(getattr(python, method), query, **kwargs)
    result = call(getattr(rust, method), query, **kwargs)
    chunks = []
    consume_stream(call(getattr(rust, f"{method}_stream"), query, **kwargs), chunks.append)
    combined = pd.concat(chunks, ignore_index=True) if method == "query_df" else np.concatenate(chunks)
    for output in (result, combined):
        if method == "query_df":
            pd.testing.assert_frame_equal(output, expected)
            rows = list(output.itertuples(index=False, name=None))
            expected_rows = list(expected.itertuples(index=False, name=None))
        else:
            assert output.dtype == expected.dtype
            rows, expected_rows = list(output), list(expected)
        assert len(rows) == len(expected_rows)
        for row, expected_row in zip(rows, expected_rows):
            assert exact_cells(tuple(row)) == exact_cells(tuple(expected_row))
    return result


@pytest.mark.parametrize("native_codec", ["python", "rust_strict"])
@pytest.mark.parametrize(
    "method,expression,expected",
    [
        ("query", "CAST([] AS Array(FixedString(32)))", []),
        ("query_np", "CAST([NULL] AS Array(Nullable(FixedString(16))))", [None]),
        ("query_df", "CAST((NULL, 7) AS Tuple(Nullable(FixedString(64)), UInt8))", (None, np.uint8(7))),
        ("query", "CAST(map() AS Map(String, FixedString(20)))", {}),
    ],
)
def test_shared_fixed_string_without_payload(client_factory, call, native_codec, method, expression, expected):
    client = client_factory(native_codec=native_codec)
    result = call(getattr(client, method), f"SELECT CAST({expression} AS Dynamic(max_types=0)) AS v")
    if method == "query":
        value = result.result_rows[0][0]
    elif method == "query_df":
        value = result.iloc[0, 0]
    else:
        value = result[0][0]
    assert exact_cells(value) == exact_cells(expected)


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
def test_nested_numeric_scalar_types(client_factory, call, consume_stream, method, extended):
    types = ["Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float32", "Float64", "BFloat16", "Bool"]
    columns = []
    for type_name in types:
        value = f"CAST(number + 13, '{type_name}')"
        columns.extend([f"[{value}]", f"tuple({value})", f"map('user_1', {value})", f"[tuple({value})]"])
    columns.extend(
        [
            "CAST([NULL, 13], 'Array(LowCardinality(Nullable(Int64)))')",
            "CAST([NULL, 1.5], 'Array(LowCardinality(Nullable(Float32)))')",
            "[13, NULL]::Array(Nullable(Int16))",
            "[13, NULL]::Array(Nullable(UInt16))",
            "[18446744073709551615]::Array(Nullable(UInt64))",
            "tuple(CAST(18446744073709551615 AS Nullable(UInt64)))",
            "map('user_1', CAST(18446744073709551615 AS Nullable(UInt64)))",
            "[true, NULL]::Array(Nullable(Bool))",
            "[1.5, NULL]::Array(Nullable(BFloat16))",
            "[1.5, NULL]::Array(Nullable(Float32))",
            "[1.5, NULL]::Array(Nullable(Float64))",
            "[CAST(NULL AS Nullable(SimpleAggregateFunction(anyLast, Int64)))]",
            "[CAST(NULL AS Nullable(SimpleAggregateFunction(anyLast, String)))]",
            "[CAST(NULL AS Nullable(SimpleAggregateFunction(anyLast, Float64)))]",
            "[CAST(NULL AS Nullable(SimpleAggregateFunction(anyLast, DateTime64(9))))]",
            "map('user_1', NULL)::Map(String, SimpleAggregateFunction(max, Nullable(String)))",
            "(1.5, 2.5)::Point",
            "[(1.5, 2.5)]::Ring",
            "CAST('{\"n\":13}', 'JSON(n UInt16)')",
            "CAST([tuple(13)], 'Nested(n UInt16)')",
        ]
    )
    query = "SELECT " + ", ".join(f"{value} AS c{index}" for index, value in enumerate(columns)) + " FROM numbers(3)"
    result = _assert_outputs(
        client_factory, call, consume_stream, query, method, extended, settings={"allow_suspicious_low_cardinality_types": 1}
    )
    first = result.iloc[0, 0] if method == "query_df" else result[0][0]
    assert type(first[0]) is np.int8


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
@pytest.mark.parametrize("with_null", [False, True], ids=["no-null", "with-null"])
def test_nested_low_cardinality_nullable_bool(client_factory, call, consume_stream, method, extended, with_null):
    leaf = "LowCardinality(Nullable(Bool))"
    value = "if(number = 1, NULL, true)" if with_null else "number = 0"
    query = (
        f"SELECT CAST([{value}] AS Array({leaf})) AS a, "
        f"CAST(tuple({value}) AS Tuple({leaf})) AS t, "
        f"CAST(map('user_1', {value}) AS Map(String, {leaf})) AS m FROM numbers(2)"
    )
    _assert_outputs(client_factory, call, consume_stream, query, method, extended, settings={"allow_suspicious_low_cardinality_types": 1})


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
@pytest.mark.parametrize("zone", ["UTC", "America/Denver"])
def test_nested_temporal_precision(client_factory, call, consume_stream, method, extended, zone):
    columns = []
    for scale in (0, 3, 6, 9):
        dtype = f"DateTime64({scale}, '{zone}')"
        ticks = 1700000000 * 10**scale + 123456789 % 10**scale
        value = (
            f"CAST(if(number = 1, -1, {ticks}) AS {dtype})"
            if scale == 0
            else (f"fromUnixTimestamp64{ {3: 'Milli', 6: 'Micro', 9: 'Nano'}[scale] }(if(number = 1, -1, {ticks}), '{zone}')")
        )
        columns.extend(
            [f"[{value}]", f"tuple({value})", f"map('user_1', {value})", f"[CAST(if(number = 2, NULL, {value}) AS Nullable({dtype}))]"]
        )
    columns.extend(["[toDate('2024-01-02')]", "[toDate32('1969-12-31')]", f"[toDateTime(13, '{zone}')]"])
    query = "SELECT " + ", ".join(f"{value} AS c{index}" for index, value in enumerate(columns)) + " FROM numbers(3)"
    _assert_outputs(client_factory, call, consume_stream, query, method, extended)


@pytest.mark.parametrize(("nullable", "alias"), [(False, False), (True, True)])
def test_low_cardinality_named_zone_dataframe(client_factory, call, consume_stream, nullable, alias):
    type_name = "DateTime('America/Denver')"
    if nullable:
        type_name = f"Nullable({type_name})"
    type_name = f"LowCardinality({type_name})"
    if alias:
        type_name = f"SimpleAggregateFunction(anyLast, {type_name})"
    value = "if(number = 1, NULL, 1700000000 + number)" if nullable else "1700000000 + number"
    query = f"SELECT CAST({value} AS {type_name}) AS value FROM numbers(3)"
    _assert_outputs(
        client_factory,
        call,
        consume_stream,
        query,
        "query_df",
        True,
        settings={"allow_suspicious_low_cardinality_types": 1},
    )


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
@pytest.mark.parametrize("max_str_len", [0, 3])
def test_variant_dynamic_and_json_leaf_types(client_factory, call, consume_stream, method, extended, max_str_len):
    expressions = [
        "13::Int16::Variant(Int16, String)",
        "13::Int16::Dynamic",
        "13::Int16::Dynamic(max_types=0)",
        "CAST(CAST('user_1' AS Enum8('user_1' = 1)) AS Dynamic(max_types=0))",
        "[13::Int16, 79]::Dynamic(max_types=0)",
        "'long_value'::Variant(Int16, String)",
        "'long_value'::Dynamic",
        "'long_value'::Dynamic(max_types=0)",
        "fromUnixTimestamp64Nano(-1)::Variant(DateTime64(9), String)",
        "fromUnixTimestamp64Nano(-1)::Dynamic",
        "fromUnixTimestamp64Nano(-1)::Dynamic(max_types=0)",
        '\'{"long_path": "long_value", "n": [13, 79]}\'::JSON(max_dynamic_paths=0)',
        '\'{"long_path": "long_value", "n": [13, 79]}\'::JSON',
        "CAST(map('n', toInt64(-13)), 'JSON(max_dynamic_paths=0)')",
        "CAST(map('n', toInt64(-13)), 'JSON(max_dynamic_paths=0)')::Dynamic",
        "CAST(map('n', toInt64(-13)), 'JSON(max_dynamic_paths=0)')::Dynamic(max_types=0)",
    ]
    query = "SELECT " + ", ".join(f"{value} AS c{index}" for index, value in enumerate(expressions)) + " FROM numbers(3)"
    result = _assert_outputs(client_factory, call, consume_stream, query, method, extended, max_str_len=max_str_len)
    row = result[0] if method == "query_np" else result.iloc[0]
    for cell in tuple(row)[-3:]:
        assert exact_cells(cell["n"]) == (np.int64, -13)


@pytest.mark.parametrize(("method", "shape"), [("query", "scalar"), ("query_np", "array"), ("query_df", "tuple")])
@pytest.mark.parametrize("bits,precision", [(32, 9), (64, 18), (128, 38), (256, 76)])
def test_shared_decimal_values(client_factory, call, consume_stream, method, bits, precision, shape):
    python = client_factory(native_codec="python")
    rust = client_factory(native_codec="rust_strict")
    expression = f"toDecimal{bits}('-0.{'0' * (precision - 1)}1', {precision})"
    expected = Decimal((1, (1,), -precision))
    if shape == "array":
        expression, expected = f"[{expression}]", [expected]
    elif shape == "tuple":
        expression, expected = f"tuple({expression}, 'user_1')", (expected, "user_1")
    query = f"SELECT CAST({expression}, 'Dynamic(max_types=0)') AS d FROM numbers(3)"
    for client in (python, rust):
        result = call(getattr(client, method), query)
        values = result.result_columns[0] if method == "query" else result.iloc[:, 0] if method == "query_df" else result[:, 0]
        assert list(values) == [expected] * 3
        assert all(exact_cells(value) == exact_cells(expected) for value in values)
        chunks = []
        stream_method = "query_column_block_stream" if method == "query" else f"{method}_stream"
        consume_stream(call(getattr(client, stream_method), query, settings={"max_block_size": 2, "max_threads": 1}), chunks.append)
        streamed = [
            value
            for chunk in chunks
            for value in (chunk[0] if method == "query" else chunk.iloc[:, 0] if method == "query_df" else chunk[:, 0])
        ]
        assert streamed == [expected] * 3
        assert all(exact_cells(value) == exact_cells(expected) for value in streamed)


@pytest.mark.parametrize("codec", ["python", "rust_strict"])
@pytest.mark.parametrize("method", ["query_np", "query_df"])
def test_nested_datetime64_unsupported_scale(client_factory, call, codec, method):
    client = client_factory(native_codec=codec)
    with pytest.raises(ProgrammingError, match="Only milliseconds"):
        call(getattr(client, method), "SELECT [CAST(13, 'DateTime64(1)')]")


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
def test_dynamic_time64_units(client_factory, call, consume_stream, method, extended, test_config):
    if test_config.cloud:
        pytest.skip("Time64 settings are locked in Cloud")
    columns = []
    for scale in (0, 3, 6, 9):
        value = f"CAST('-00:00:01.123456789' AS Time64({scale}))"
        columns.extend(
            [
                f"CAST({value} AS Dynamic)",
                f"CAST({value} AS Dynamic(max_types=0))",
                f"CAST(if(number = 1, NULL, {value}) AS Dynamic)",
            ]
        )
    columns.append(
        """CAST(if(number = 1, '{"v":"00:00:13","items":[]}',
            '{"v":"-00:00:01","nested":{"t":"00:00:13"},"items":["00:00:13","00:01:19"]}')
            AS JSON(v Time64(0), nested.t Nullable(Time64(0)), items Array(Time64(0)), max_dynamic_paths=0))"""
    )
    query = "SELECT " + ", ".join(f"{value} AS c{index}" for index, value in enumerate(columns)) + " FROM numbers(3)"
    _assert_outputs(client_factory, call, consume_stream, query, method, extended, settings={"enable_time_time64_type": 1})


@pytest.mark.parametrize("codec", ["python", "rust_strict"])
def test_dynamic_time64_unsupported_scale(client_factory, call, codec, test_config):
    if test_config.cloud:
        pytest.skip("Time64 settings are locked in Cloud")
    client = client_factory(native_codec=codec)
    with pytest.raises(ProgrammingError):
        call(client.query_np, "SELECT CAST(CAST('-00:00:01' AS Time64(1)) AS Dynamic)", settings={"enable_time_time64_type": 1})


def test_unused_datetime64_precision(client_factory, call, consume_stream):
    expressions = [
        "CAST([], 'Array(DateTime64(1))')",
        "CAST([], 'Array(Tuple(DateTime64(1)))')",
        "CAST('user_1', 'Variant(String, DateTime64(1))')",
    ]
    query = "SELECT " + ", ".join(f"{value} AS c{index}" for index, value in enumerate(expressions)) + " FROM numbers(3)"
    _assert_outputs(client_factory, call, consume_stream, query, "query_np", False)


@pytest.mark.parametrize("method", ["query", "query_np", "query_df"])
@pytest.mark.parametrize(
    "expression,expected",
    [
        ("CAST('user_1' AS Enum8('user_1' = -3))", "user_1"),
        ("CAST('user_2' AS Enum16('user_2' = 301))", "user_2"),
        ("CAST('user_1' AS FixedString(8))", "user_1\x00\x00"),
        ("toIntervalDay(-13)", -13),
        ("CAST((1.5, 2.5) AS Point)", (1.5, 2.5)),
        ("CAST([(1.5, 2.5)] AS Ring)", [(1.5, 2.5)]),
        ("CAST('2024-01-02 03:04:05.12345678' AS DateTime64(8))", datetime(2024, 1, 2, 3, 4, 5, 123456)),
        ("CAST('-00:00:01.1' AS Time64(1))", timedelta(seconds=-1.1)),
    ],
)
def test_shared_scalar_decoders(client_factory, call, method, expression, expected, test_config):
    is_time64 = "AS Time64(" in expression
    if is_time64 and test_config.cloud:
        pytest.skip("Time64 is not available in Cloud")
    settings = {"enable_time_time64_type": 1} if is_time64 else None
    values = []
    for codec in ("python", "rust_strict"):
        client = client_factory(native_codec=codec)
        result = call(getattr(client, method), f"SELECT CAST({expression} AS Dynamic(max_types=0)) AS v", settings=settings)
        value = result.first_row[0] if method == "query" else result.iloc[0, 0] if method == "query_df" else result[0][0]
        assert value == expected
        assert not isinstance(value, str) or type(expected) is str
        values.append(value)
    assert exact_cells(values[0]) == exact_cells(values[1])


@pytest.mark.parametrize("codec", ["python", "rust_strict"])
@pytest.mark.parametrize("method", ["query_df", "query_df_stream"])
def test_nested_timezone_range_error(client_factory, call, consume_stream, codec, method):
    client = client_factory(native_codec=codec)
    query = "SELECT [fromUnixTimestamp64Nano(9223372036854775807, 'Asia/Tokyo')] AS v"
    try:
        reference = pd.DatetimeIndex(np.array([9223372036854775807], dtype="datetime64[ns]"), tz="UTC").tz_convert("Asia/Tokyo")
        expected = list(reference)[0]
    except pd.errors.OutOfBoundsDatetime:
        with pytest.raises(pd.errors.OutOfBoundsDatetime):
            result = call(getattr(client, method), query)
            if method.endswith("_stream"):
                consume_stream(result, lambda _: None)
    else:
        result = call(getattr(client, method), query)
        chunks = []
        if method.endswith("_stream"):
            consume_stream(result, chunks.append)
        else:
            chunks.append(result)
        assert len(chunks) == 1
        value = chunks[0].iloc[0, 0][0]
        assert type(value) is pd.Timestamp
        assert value.value == expected.value == 9223372036854775807
        assert str(value.tz) == "Asia/Tokyo"


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", True)])
def test_low_cardinality_bfloat16(client_factory, call, consume_stream, method, extended):
    query = """SELECT toLowCardinality(CAST(1.5 AS BFloat16)) AS b,
        toLowCardinality(CAST(if(number = 1, NULL, -1.5) AS Nullable(BFloat16))) AS n FROM numbers(3)"""
    _assert_outputs(client_factory, call, consume_stream, query, method, extended, settings={"allow_suspicious_low_cardinality_types": 1})


@pytest.mark.parametrize("method,extended", [("query_np", False), ("query_df", False), ("query_df", True)])
def test_low_cardinality_interval(client_factory, call, consume_stream, method, extended):
    query = """SELECT toLowCardinality(toIntervalDay(13)) AS day,
        toLowCardinality(toIntervalSecond(-79)) AS second,
        toLowCardinality(if(number = 1, NULL, toIntervalSecond(-79))) AS nullable_second
        FROM numbers(3)"""
    _assert_outputs(client_factory, call, consume_stream, query, method, extended, settings={"allow_suspicious_low_cardinality_types": 1})


@pytest.mark.parametrize("method", ["query", "query_np", "query_df"])
@pytest.mark.parametrize("json_storage", [False, True], ids=["dynamic", "json"])
@pytest.mark.parametrize(
    "encoded,expected",
    [
        pytest.param(b"\x16\x03x\x00\xff", b"x\x00\xff", id="fixed-string"),
        pytest.param(b"\x19\x09\x02" + (-13).to_bytes(4, "little", signed=True), Decimal("-0.13"), id="decimal"),
        pytest.param(b"\x30\x00\x80\x08\x20\x00\x00\x00\x01\x05value\x0a" + struct.pack("<q", 79), {"value": 79}, id="json-cell"),
        pytest.param(
            b"\x2c\x08Geometry\x03" + struct.pack("<dd", 1.5, -2.5),
            b"\x2c\x08Geometry\x03" + struct.pack("<dd", 1.5, -2.5),
            id="geometry",
        ),
    ],
)
def test_shared_binary_prefixes(client_factory, call, method, json_storage, encoded, expected):
    type_name = "JSON(max_dynamic_paths=0)" if json_storage else "Dynamic(max_types=0)"

    def string(value):
        result = bytearray()
        write_leb128(len(value), result)
        return bytes(result) + value

    header = b"\x01\x01" + string(b"v") + string(type_name.encode())
    body = struct.pack("<Q", 2) + b"\x00"
    body += struct.pack("<Q", 1) + string(b"value") if json_storage else bytes(8) + b"\x00"
    native = header + body + string(encoded)
    expected = {"value": expected} if json_storage else expected
    for codec in ("python", "rust_strict"):
        result = call(
            getattr(client_factory(native_codec=codec), method),
            "SELECT v FROM format(Native, unhex({h:String}))",
            parameters={"h": native.hex()},
        )
        value = result.first_row[0] if method == "query" else result.iloc[0, 0] if method == "query_df" else result[0][0]
        assert value == expected


@pytest.mark.parametrize(
    "expression,expected",
    [
        pytest.param("""'{"g":[13,"x"]}'::JSON::Dynamic(max_types=0)""", {"g": [13, "x"]}, id="mixed-json"),
        pytest.param("[13::Int64::Dynamic, 'x'::Dynamic, NULL::Dynamic]::Dynamic(max_types=0)", [13, "x", None], id="array"),
        pytest.param("[[13::Int64::Dynamic], ['x'::Dynamic]]::Dynamic(max_types=0)", [[13], ["x"]], id="nested-array"),
        pytest.param("map('a', 13::Int64::Dynamic, 'b', NULL::Dynamic)::Dynamic(max_types=0)", {"a": 13, "b": None}, id="map"),
        pytest.param("tuple(13::Int64::Dynamic, 'x')::Dynamic(max_types=0)", (13, "x"), id="tuple"),
        pytest.param("""'{"a":13}'::JSON(a Dynamic)::Dynamic(max_types=0)""", {"a": 13}, id="typed-path"),
        pytest.param("'{}'::JSON(a Dynamic)::Dynamic(max_types=0)", {"a": None}, id="missing-typed-path"),
        pytest.param("""'{"g":[13,"x"]}'::JSON(max_dynamic_paths=0)::Dynamic""", {"g": [13, "x"]}, id="json-shared-path"),
    ],
)
def test_shared_nested_dynamic_values(client_factory, call, expression, expected):
    query = f"SELECT {expression} SETTINGS input_format_json_infer_array_of_dynamic_from_array_of_different_types = 1"
    for codec in ("python", "rust_strict"):
        result = call(client_factory(native_codec=codec).query, query)
        assert exact_cells(result.first_row[0]) == exact_cells(expected)


@pytest.mark.parametrize("declared_json", [True, False], ids=["declared-json", "array-dynamic"])
def test_shared_nested_dynamic_depth_fallback(client_factory, call, declared_json):
    nested = 13
    for _ in range(49):
        nested = [{"a": nested}]
    if declared_json:
        document = json.dumps({"g": [{"a": nested}, 1]})
        expression = f"'{document}'::JSON(max_dynamic_paths=0)"
        expected = {"g": [{"a": nested}, 1]}
    else:
        document = json.dumps({"a": nested})
        expression = f"['{document}'::JSON::Dynamic, 1::Int64::Dynamic]::Dynamic(max_types=0)"
        expected = [{"a": nested}, 1]

    query = f"SELECT {expression} SETTINGS input_format_json_infer_array_of_dynamic_from_array_of_different_types = 1"
    python = call(client_factory(native_codec="python").query, query).first_row[0]
    rust = call(client_factory(native_codec="rust_strict").query, query).first_row[0]
    assert python == expected
    if declared_json:
        assert rust == expected
    else:
        assert isinstance(rust, bytes)
