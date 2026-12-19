import array
import asyncio
import gc
import logging
import time
import weakref
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from clickhouse_connect.datatypes.dynamic import typed_variant
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import rustcodec, rustnumpy, tzutil
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.exceptions import (
    DatabaseError,
    DataError,
    NotSupportedError,
    ProgrammingError,
    StreamFailureError,
)
from clickhouse_connect.driver.insert import InsertContext
from tests.helpers import exact_cells
from tests.integration_tests.conftest import nullable_tuple_settings, supports_multi_point, type_available

pytest.importorskip("_ch_core")

# These tests require a UTC-configured server. On a non-UTC server bare DateTime values render in the server
# zone instead of the naive UTC values asserted here, or the eligibility gate reports "server timezone header"
# and rust_strict raises instead of exercising the codec.

SCALAR_QUERY = (
    "SELECT number AS n, toString(number) AS s, toDateTime(number) AS dt, "
    "toDate(number) AS d, toInt32(number) - 5 AS i, CAST(number AS Bool) AS b FROM numbers(100)"
)

# Decoder-supported type shapes, including the higher-risk timezone-materialization paths.
DECODE_MATRIX = {
    "nullable_nothing": "NULL",
    "array_nothing": "[]",
    "array_nullable_nothing": "[NULL]",
    "tuple_nullable_nothing": "tuple(NULL, toUInt8(number))",
    "array_tuple_nullable_nothing": "[tuple(NULL, toUInt8(number))]",
    "tuple_array_nothing": "tuple([], toUInt8(number))",
    "map_nothing": "map()",
    "map_nullable_nothing_value": "mapFromArrays([toUInt8(number)], [NULL])",
    "int128": "toInt128(number) - toInt128('170141183460469231731687303715884105000')",
    "uint128": "toUInt128('340282366920938463463374607431768211000') + number",
    "int256": "toInt256(number) - toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819000')",
    "uint256": "toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639000') + number",
    "nullable_wide_int": "CAST(if(number % 3 = 0, NULL, toInt256(number) - 2) AS Nullable(Int256))",
    "array_wide_int": "arrayMap(x -> toUInt128(x) + toUInt128('18446744073709551616'), range(number % 4))",
    "tuple_wide_int": "tuple(toInt128(number) - 2, toUInt256(number) + toUInt256('340282366920938463463374607431768211456'))",
    "array_tuple_wide_int": ("arrayMap(x -> tuple(toInt256(x) - 2, toUInt128(x) + toUInt128('18446744073709551616')), range(number % 4))"),
    "nullable_int": "CAST(if(number % 3 = 0, NULL, toInt32(number)) AS Nullable(Int32))",
    "low_card_string": "CAST(toString(number % 3) AS LowCardinality(String))",
    "low_card_nullable_string": "CAST(if(number % 2 = 0, NULL, toString(number)) AS LowCardinality(Nullable(String)))",
    "enum8": "CAST(if(number % 2 = 0, 'a', 'b') AS Enum8('a' = 1, 'b' = 2))",
    "enum16": "CAST(if(number % 2 = 0, 'x', 'y') AS Enum16('x' = 100, 'y' = 200))",
    "datetime64": "toDateTime64(number, 3)",
    "datetime64_utc": "toDateTime64(number, 3, 'UTC')",
    "fixed_string": "CAST(leftPad(toString(number), 6, '0') AS FixedString(6))",
    "datetime_utc": "toDateTime(number, 'UTC')",
    "datetime_named_tz": "toDateTime(number, 'America/New_York')",
    "float64": "toFloat64(number) / 2",
    "uuid": "toUUID(concat(leftPad(lower(hex(number)), 8, '0'), '-1122-3344-5566-778899aabbcc'))",
    "nullable_uuid": (
        "CAST(if(number % 3 = 0, NULL, toUUID(concat(leftPad(lower(hex(number)), 8, '0'), "
        "'-1122-3344-5566-778899aabbcc'))) AS Nullable(UUID))"
    ),
    "decimal32": "toDecimal32(number / 3 - 1, 2)",
    "decimal64": "toDecimal64(number / 3 - 2, 4)",
    "decimal128": "toDecimal128(number / 3 - 2, 10)",
    "decimal256": "toDecimal256(number / 3 - 2, 20)",
    "nullable_decimal": "CAST(if(number % 3 = 0, NULL, toDecimal64(number / 3, 4)) AS Nullable(Decimal(18, 4)))",
    "ipv4": "toIPv4(toUInt32(number * 16909060))",
    "nullable_ipv4": "CAST(if(number % 3 = 0, NULL, toIPv4(toUInt32(number * 16909060))) AS Nullable(IPv4))",
    "ipv6": "toIPv6(concat('2001:db8::', lower(hex(toUInt16(number + 1)))))",
    "ipv6_v4_mapped": "toIPv6(toIPv4(toUInt32(number + 1)))",
    "array_int": "range(number % 4)",
    "array_string": "arrayMap(x -> toString(x), range(number % 4))",
    "array_nullable_int": "arrayMap(x -> if(x % 2 = 0, NULL, toInt64(x)), range(number % 4))",
    "array_low_card_string": "CAST(arrayMap(x -> toString(x % 3), range(number % 4)) AS Array(LowCardinality(String)))",
    "array_nested": "arrayMap(x -> range(x % 3), range(number % 4))",
    "array_uuid": "arrayMap(x -> toUUID(concat(leftPad(lower(hex(x)), 8, '0'), '-1122-3344-5566-778899aabbcc')), range(number % 4))",
    "array_datetime": "arrayMap(x -> toDateTime(x), range(number % 4))",
    "array_decimal": "arrayMap(x -> toDecimal64(x, 4), range(number % 4))",
    "tuple_unnamed": "tuple(number, toString(number))",
    "tuple_named": "CAST((toInt64(number), toString(number)), 'Tuple(a Int64, b String)')",
    "tuple_low_card": "CAST((toString(number % 3), number), 'Tuple(LowCardinality(String), UInt64)')",
    "tuple_nullable_element": "tuple(if(number % 2 = 0, NULL, toString(number)))",
    "map_string_int": "mapFromArrays(arrayMap(x -> concat('k', toString(x)), range(number % 4)), range(number % 4))",
    "map_array_value": "CAST(map('a', range(number % 4)), 'Map(String, Array(UInt64))')",
    "map_low_card_key": "CAST(map(toString(number % 3), number), 'Map(LowCardinality(String), UInt64)')",
    "array_of_tuple": "arrayMap(x -> (x, toString(x)), range(number % 4))",
    "map_of_tuple_value": "CAST(map('a', (number, toString(number))), 'Map(String, Tuple(UInt64, String))')",
    "point": "(toFloat64(number), toFloat64(number) / 2)::Point",
    "ring": "[(toFloat64(number), toFloat64(number) / 2), (toFloat64(number) + 1, toFloat64(number))]::Ring",
    "linestring": "[(toFloat64(number), toFloat64(number)), (toFloat64(number) + 1, 0.)]::LineString",
    "polygon": "[[(toFloat64(number), 0.), (0., toFloat64(number)), (1., 1.)]]::Polygon",
    "multilinestring": "[[(toFloat64(number), 0.), (1., toFloat64(number))]]::MultiLineString",
    "multipolygon": "[[[(toFloat64(number), 0.), (0., 1.), (1., 0.)]]]::MultiPolygon",
    "simple_agg_uint64": "CAST(number AS SimpleAggregateFunction(sum, UInt64))",
    "simple_agg_string": "CAST(toString(number) AS SimpleAggregateFunction(anyLast, String))",
    "simple_agg_low_card": "CAST(toString(number % 3) AS SimpleAggregateFunction(anyLast, LowCardinality(String)))",
    "simple_agg_array": "CAST(range(number % 4) AS SimpleAggregateFunction(groupArrayArray, Array(UInt64)))",
}


def test_rust_codec_ab_parity(client_factory, call):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    rust_result = call(rust_client.query, SCALAR_QUERY)
    python_result = call(python_client.query, SCALAR_QUERY)

    assert rust_result.result_rows == python_result.result_rows
    assert rust_result.column_names == python_result.column_names
    assert [t.name for t in rust_result.column_types] == [t.name for t in python_result.column_types]


def test_rust_codec_qbit_cross_codec_round_trip(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    if not python_client.min_version("25.10"):
        pytest.skip("QBit requires ClickHouse 25.10+")

    setting = python_client.server_settings.get("allow_experimental_qbit_type")
    if setting is not None and setting.value != "1":
        try:
            call(rust_client.set_client_setting, "allow_experimental_qbit_type", "1")
            call(python_client.set_client_setting, "allow_experimental_qbit_type", "1")
            call(python_client.command, "SELECT 1")
        except DatabaseError:
            pytest.skip("QBit is experimental and cannot be enabled on this server")

    rust_table = f"rc_qbit_rust_{client_mode}"
    python_table = f"rc_qbit_python_{client_mode}"
    schema = (
        "id UInt8, f32 QBit(Float32, 9), f64 QBit(Float64, 5), bf Nullable(QBit(BFloat16, 3)), nested Array(Tuple(QBit(Float32, 9), UInt8))"
    )
    names = ["id", "f32", "f64", "bf", "nested"]
    rows = [
        [
            1,
            [-1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, -8.0, -9.0],
            [-0.99105519, 1.28887844, -0.43526649, -0.98520696, 0.66154391],
            [0.1, -2.5, 3.25],
            [([-1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, -8.0, -9.0], 13)],
        ],
        [
            2,
            [0.25, 1.5, -2.75, 3.0, 4.125, -5.5, 6.75, 7.0, 8.5],
            [float("inf"), float("-inf"), -0.0, 13.0, 79.0],
            None,
            [],
        ],
    ]

    def assert_rows(actual, expected):
        assert [row[0] for row in actual] == [row[0] for row in expected]
        for actual_row, expected_row in zip(actual, expected):
            assert actual_row[1] == pytest.approx(expected_row[1], rel=1e-6)
            assert actual_row[2] == pytest.approx(expected_row[2])
            if expected_row[3] is None:
                assert actual_row[3] is None
            else:
                assert actual_row[3] == pytest.approx(expected_row[3], rel=1e-2, abs=1e-2)
            assert len(actual_row[4]) == len(expected_row[4])
            for (actual_vector, actual_tag), (expected_vector, expected_tag) in zip(actual_row[4], expected_row[4]):
                assert actual_tag == expected_tag
                assert actual_vector == pytest.approx(expected_vector, rel=1e-6)

    def cross_read(insert_client, table):
        call(insert_client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(insert_client.insert, table, rows, column_names=names)
        query = f"SELECT * FROM {table} ORDER BY id"
        rust_rows = call(rust_client.query, query).result_rows
        python_rows = call(python_client.query, query).result_rows
        assert rust_rows == python_rows
        assert_rows(rust_rows, rows)
        distance = call(
            python_client.query,
            f"SELECT L2DistanceTransposed(f32, %(reference)s, 32) FROM {table} WHERE id = 1",
            parameters={"reference": rows[0][1]},
        ).result_rows[0][0]
        assert distance == pytest.approx(0.0, abs=1e-7)

    try:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")
        cross_read(rust_client, rust_table)
        cross_read(python_client, python_table)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


def test_rust_codec_variant_round_trip_parity(client_factory, call, client_mode):
    pytest.importorskip("pandas")
    probe = client_factory(native_codec="python")
    type_available(probe, "variant")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    rust_table = f"rc_variant_rust_{client_mode}"
    python_table = f"rc_variant_python_{client_mode}"
    schema = (
        "id UInt8, v Variant(String, UInt64), "
        "a Array(Variant(Bool, Int32, String)), "
        "m Map(String, Variant(String, UInt64)), "
        "va Variant(Array(String), Array(UInt32))"
    )
    rows = [
        [
            0,
            None,
            [True, 13, "a", None],
            {"a": "x", "b": 13, "c": "y"},
            typed_variant([13, 79], "Array(UInt32)"),
        ],
        [
            1,
            "user_1",
            [],
            {},
            typed_variant(["a", "b"], "Array(String)"),
        ],
        [
            2,
            79,
            [False, -13, "b"],
            {"d": 79, "e": "z"},
            typed_variant([], "Array(UInt32)"),
        ],
    ]
    names = ["id", "v", "a", "m", "va"]
    expected = [
        (0, None, [True, 13, "a", None], {"a": "x", "b": 13, "c": "y"}, [13, 79]),
        (1, "user_1", [], {}, ["a", "b"]),
        (2, 79, [False, -13, "b"], {"d": 79, "e": "z"}, []),
    ]

    def round_trip(insert_client, table):
        call(insert_client.command, f"DROP TABLE IF EXISTS {table}")
        call(insert_client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(insert_client.insert, table, rows, column_names=names)
        query = f"SELECT * FROM {table} ORDER BY id"
        rust_result = call(rust_client.query, query)
        python_result = call(python_client.query, query)
        assert rust_result.result_rows == python_result.result_rows == expected
        assert [ch_type.name for ch_type in rust_result.column_types] == [ch_type.name for ch_type in python_result.column_types]
        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        assert rust_np.tolist() == python_np.tolist()
        rust_df = call(rust_client.query_df, query)
        python_df = call(python_client.query_df, query)
        assert list(rust_df.dtypes) == list(python_df.dtypes)
        assert rust_df.equals(python_df)

    try:
        round_trip(rust_client, rust_table)
        round_trip(python_client, python_table)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


def test_rust_codec_main_type_overlap(client_factory, call, client_mode):
    client = client_factory(native_codec="rust_strict")
    type_available(client, "variant")
    call(client.set_client_setting, "allow_experimental_variant_type", 1)
    table = f"rc_main_type_overlap_{client_mode}"
    schema = (
        "id UInt8, root Tuple(), items Array(Tuple()), "
        "wrapped Tuple(empty Tuple(), sentinel UInt8), value Variant(String, UInt32, Array(UInt32)), "
        "status Enum8('low' = 1, 'high' = 2)"
    )
    names = ["id", "root", "items", "wrapped", "value", "status"]
    type_names = [
        "UInt8",
        "Tuple()",
        "Array(Tuple())",
        "Tuple(Tuple(), UInt8)",
        "Variant(UInt32, String, Array(UInt32))",
        "Enum('low' = 1, 'high' = 2)",
    ]
    rows = [
        [1, (), [(), ()], ((), 13), typed_variant(13, "UInt32"), "low"],
        [2, (), [], ((), 79), "user_2", "high"],
        [3, (), [()], ((), 80), typed_variant([13, 79], "Array(UInt32)"), "low"],
    ]
    try:
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(client.insert, table, rows, column_names=names, column_type_names=type_names)

        result = call(client.query, f"SELECT * FROM {table} ORDER BY id")
        assert result.result_rows == [
            (1, (), [(), ()], {"empty": (), "sentinel": 13}, 13, "low"),
            (2, (), [], {"empty": (), "sentinel": 79}, "user_2", "high"),
            (3, (), [()], {"empty": (), "sentinel": 80}, [13, 79], "low"),
        ]
        assert [ch_type.name for ch_type in result.column_types] == [
            "UInt8",
            "Tuple()",
            "Array(Tuple())",
            "Tuple(`empty` Tuple(), `sentinel` UInt8)",
            "Variant(Array(UInt32), String, UInt32)",
            "Enum8('low' = 1, 'high' = 2)",
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_nullable_empty_tuple(client_factory, call, client_mode, test_config):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    client = client_factory(native_codec="rust_strict")
    settings = nullable_tuple_settings(client)

    table = f"rc_nullable_empty_tuple_{client_mode}"
    try:
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(
            client.command,
            f"CREATE TABLE {table} (value Nullable(Tuple()), sentinel UInt8) ENGINE Memory",
            settings=settings,
        )
        call(client.insert, table, [[None, 13], [(), 79], [None, 80]])
        assert call(client.query, f"SELECT * FROM {table} ORDER BY sentinel").result_rows == [
            (None, 13),
            ((), 79),
            (None, 80),
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


DYNAMIC_QUERY = """
    SELECT id, d, s, [d, CAST('tail', 'Dynamic')] AS a,
           tuple(d, id) AS t, map('v', d) AS m
    FROM
    (
        SELECT toUInt8(0) AS id, CAST(NULL, 'Dynamic') AS d,
               CAST(NULL, 'Dynamic(max_types=0)') AS s
        UNION ALL
        SELECT 1, CAST('user_1', 'Dynamic'),
               CAST(toDate('2024-01-02'), 'Dynamic(max_types=0)')
        UNION ALL
        SELECT 2, CAST(toUInt64(79), 'Dynamic'),
               CAST([toUInt8(1), 2, 3], 'Dynamic(max_types=0)')
        UNION ALL
        SELECT 3, CAST(toInt32(-13), 'Dynamic'),
               CAST('hello', 'Dynamic(max_types=0)')
        UNION ALL
        SELECT 4, CAST(toFloat64(2.5), 'Dynamic'),
               CAST(toUInt64(79), 'Dynamic(max_types=0)')
        UNION ALL
        SELECT 5, CAST(true, 'Dynamic'),
               CAST(toFloat64(-0.5), 'Dynamic(max_types=0)')
        UNION ALL
        SELECT 6, CAST(toInt64(7), 'Dynamic'),
               CAST(true, 'Dynamic(max_types=0)')
    )
    ORDER BY id
"""

# Typed SharedVariant decode: date/list/str/int/float/bool.
DYNAMIC_SHARED_TYPED = [None, date(2024, 1, 2), [1, 2, 3], "hello", 79, -0.5, True]
DYNAMIC_DIRECT = [None, "user_1", 79, -13, 2.5, True, 7]


def test_rust_codec_dynamic_decode_parity(client_factory, call, consume_stream):
    np = pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    probe = client_factory(native_codec="python")
    type_available(probe, "dynamic")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    rust_result = call(rust_client.query, DYNAMIC_QUERY, settings={"max_block_size": 1})
    python_result = call(python_client.query, DYNAMIC_QUERY)
    rust_rows = rust_result.result_rows
    python_rows = python_result.result_rows
    assert [t.name for t in rust_result.column_types] == [t.name for t in python_result.column_types]

    # The direct Dynamic column and every container built from it are full parity.
    for ix in (0, 1, 3, 4, 5):  # id, d, a, t, m
        assert [row[ix] for row in rust_rows] == [row[ix] for row in python_rows]
    assert [row[1] for row in rust_rows] == DYNAMIC_DIRECT
    assert [row[3] for row in rust_rows] == [[value, "tail"] for value in DYNAMIC_DIRECT]
    assert [row[4] for row in rust_rows] == list(zip(DYNAMIC_DIRECT, range(7)))
    assert [row[5] for row in rust_rows] == [{"v": value} for value in DYNAMIC_DIRECT]

    assert [row[2] for row in rust_rows] == DYNAMIC_SHARED_TYPED
    assert [row[2] for row in python_rows] == DYNAMIC_SHARED_TYPED

    python_shared = [None, np.datetime64("2024-01-02", "D"), [1, 2, 3], "hello", 79, -0.5, True]
    # max_block_size=1 forces one row per block, exercising block-local child unification.
    for settings in (None, {"max_block_size": 1}):
        rust_np = call(rust_client.query_np, DYNAMIC_QUERY, settings=settings)
        python_np = call(python_client.query_np, DYNAMIC_QUERY, settings=settings)
        assert rust_np.dtype == python_np.dtype
        assert rust_np["s"].tolist() == python_shared
        assert python_np["s"].tolist() == python_shared
        assert exact_cells(rust_np.tolist()) == exact_cells(python_np.tolist())
        assert isinstance(rust_np["d"][2], np.unsignedinteger)

        rust_df = call(rust_client.query_df, DYNAMIC_QUERY, settings=settings)
        python_df = call(python_client.query_df, DYNAMIC_QUERY, settings=settings)
        assert list(rust_df.dtypes) == list(python_df.dtypes)
        assert rust_df["s"].tolist() == python_shared
        assert python_df["s"].tolist() == python_shared
        assert exact_cells(list(rust_df.itertuples(index=False, name=None))) == exact_cells(
            list(python_df.itertuples(index=False, name=None))
        )
        assert isinstance(rust_df["a"].iloc[2][0], np.unsignedinteger)

    streamed = []
    consume_stream(call(rust_client.query_rows_stream, DYNAMIC_QUERY, settings={"max_block_size": 1}), streamed.append)
    assert [row[1] for row in streamed] == DYNAMIC_DIRECT
    assert [row[2] for row in streamed] == DYNAMIC_SHARED_TYPED


def test_rust_codec_json_round_trip_parity(client_factory, call, consume_stream, client_mode):
    pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    probe = client_factory(native_codec="python")
    type_available(probe, "json")
    if not probe.min_version("25.3"):
        pytest.skip("Nullable(JSON) requires ClickHouse 25.3+")

    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    rust_table = f"rc_json_rust_{client_mode}"
    python_table = f"rc_json_python_{client_mode}"
    schema = (
        "id UInt8, "
        "payload json(max_dynamic_paths=2, `typed.value` Int64), "
        "shared_payload JSON(max_dynamic_paths=0), "
        "nullable_payload Nullable(JSON), "
        "items Array(JSON), "
        "wrapped Tuple(payload JSON)"
    )
    names = ["id", "payload", "shared_payload", "nullable_payload", "items", "wrapped"]
    rows = [
        [
            0,
            {"typed": {"value": 13}, "name": "user_1", "active": True, "score": 17},
            {"items": [{"kind": "shared"}]},
            None,
            [{"kind": "first"}, {"count": 13}],
            ({"nested": {"value": "a"}},),
        ],
        [
            1,
            {"typed": {"value": 79}, "ratio": 2.5, "deep": {"value": "x"}, "extra": -13},
            {"mix": [1, "a", None]},
            {"nullable": "present"},
            [],
            ({"nested": {"value": "b"}},),
        ],
        [
            2,
            {"typed": {"value": 5}, "other": 79, "flag": False, "tail": "shared"},
            {"empty": []},
            {"array": [1, None, 3]},
            [{"kind": "last"}],
            ({"nested": {"value": "c"}},),
        ],
    ]
    expected = [
        (
            0,
            {"typed": {"value": 13}, "name": "user_1", "active": True, "score": 17},
            {"items": [{"kind": "shared"}]},
            None,
            [{"kind": "first"}, {"count": 13}],
            {"payload": {"nested": {"value": "a"}}},
        ),
        (
            1,
            {"typed": {"value": 79}, "ratio": 2.5, "deep": {"value": "x"}, "extra": -13},
            {"mix": [1, "a", None]},
            {"nullable": "present"},
            [],
            {"payload": {"nested": {"value": "b"}}},
        ),
        (
            2,
            {"typed": {"value": 5}, "other": 79, "flag": False, "tail": "shared"},
            {"empty": []},
            {"array": [1, None, 3]},
            [{"kind": "last"}],
            {"payload": {"nested": {"value": "c"}}},
        ),
    ]

    def create_and_insert(client, table):
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
        call(python_client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(client.insert, table, rows, column_names=names)

    try:
        create_and_insert(rust_client, rust_table)
        create_and_insert(python_client, python_table)
        rust_query = f"SELECT * FROM {rust_table} ORDER BY id"
        python_query = f"SELECT * FROM {python_table} ORDER BY id"

        # max_block_size=1 varies the block-local dynamic path set and forces
        # shared-data overflow under max_dynamic_paths=2.
        settings = {"max_block_size": 1}
        rust_result = call(rust_client.query, rust_query, settings=settings)
        python_result = call(python_client.query, python_query, settings=settings)
        assert rust_result.result_rows == python_result.result_rows == expected
        assert [ch_type.name for ch_type in rust_result.column_types] == [ch_type.name for ch_type in python_result.column_types]

        rust_np = call(rust_client.query_np, rust_query, settings=settings)
        python_np = call(python_client.query_np, python_query, settings=settings)
        assert rust_np.dtype == python_np.dtype
        assert exact_cells(rust_np.tolist()) == exact_cells(python_np.tolist())

        rust_df = call(rust_client.query_df, rust_query, settings=settings)
        python_df = call(python_client.query_df, python_query, settings=settings)
        assert list(rust_df.dtypes) == list(python_df.dtypes)
        assert exact_cells(list(rust_df.itertuples(index=False, name=None))) == exact_cells(
            list(python_df.itertuples(index=False, name=None))
        )

        streamed = []
        consume_stream(
            call(rust_client.query_rows_stream, rust_query, settings=settings),
            streamed.append,
        )
        assert streamed == rust_result.result_rows
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


@pytest.mark.parametrize("streaming", [False, True], ids=["buffered", "streaming"])
def test_rust_codec_json_shared_walk(client_factory, call, consume_stream, monkeypatch, streaming):
    core = rustcodec._ch_core_module()
    track_json = getattr(core, "JSON_SHARED_COLUMNS_API_VERSION", 0) >= rustcodec.JSON_SHARED_COLUMNS_API_VERSION
    python_client = client_factory(native_codec="python")
    type_available(python_client, "json")
    if not python_client.min_version("25.3"):
        pytest.skip("Nullable(JSON) requires ClickHouse 25.3+")
    rust_client = client_factory(native_codec="rust_strict")

    clean_document = '{"n":13,"profile":{"name":"user_1"},"scores":[13,79]}'
    clean = {"n": 13, "profile": {"name": "user_1"}, "scores": [13, 79]}
    document = '{"items":[{"value":13},{"value":79}]}'
    expected = {"items": [{"value": 13}, {"value": 79}]}
    query = (
        f"SELECT CAST('{document}', 'JSON(max_dynamic_paths=0)') AS payload, [payload] AS items, tuple(payload) AS wrapped, "
        "[wrapped] AS wrapped_items, if(number % 2 = 0, NULL, payload) AS nullable_payload, "
        f"CAST('{clean_document}', 'json(n UInt8)') AS clean_payload FROM numbers(4)"
    )
    settings = {"max_block_size": 1, "max_threads": 1}
    expected_rows = call(python_client.query, query, settings=settings).result_rows
    assert expected_rows == [(expected, [expected], (expected,), [(expected,)], expected if i % 2 else None, clean) for i in range(4)]

    normalize = rustcodec._normalize_json_shared_column
    saw_shared_bytes = False
    walked_clean = False

    def check_walk(ch_type, column, context):
        nonlocal saw_shared_bytes, walked_clean
        walked_clean |= clean in column
        if ch_type.base_type == "JSON":
            saw_shared_bytes |= any(isinstance(value.get("items"), bytes) for value in column if value is not None)
        return normalize(ch_type, column, context)

    monkeypatch.setattr(rustcodec, "_normalize_json_shared_column", check_walk)
    if streaming:
        rows = []
        consume_stream(call(rust_client.query_rows_stream, query, settings=settings), rows.append)
    else:
        rows = call(rust_client.query, query, settings=settings).result_rows

    assert rows == expected_rows
    assert saw_shared_bytes
    assert walked_clean is not track_json


def test_rust_codec_json_skip_regexp_round_trip(client_factory, call, client_mode):
    probe = client_factory(native_codec="python")
    type_available(probe, "json")

    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    table = f"rc_json_skip_regexp_{client_mode}"
    # SQL literal renders the regex skip'me\..* with both a single quote and a backslash.
    schema = "id UInt8, payload JSON(SKIP REGEXP 'skip\\'me\\\\..*')"
    rows = [
        [0, {"kept": 13, "skip'me": {"inner": 79}}],
        [1, {"kept": "user_1", "skip'me": {"inner": "x"}, "other": 2.5}],
    ]
    expected = [
        (0, {"kept": 13}),
        (1, {"kept": "user_1", "other": 2.5}),
    ]
    try:
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
        call(python_client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(rust_client.insert, table, rows, column_names=["id", "payload"])
        query = f"SELECT * FROM {table} ORDER BY id"
        rust_result = call(rust_client.query, query)
        python_result = call(python_client.query, query)
        assert rust_result.result_rows == python_result.result_rows == expected
        assert [ch_type.name for ch_type in rust_result.column_types] == [ch_type.name for ch_type in python_result.column_types]
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
def test_rust_codec_dynamic_insert_parity(client_factory, call, client_mode, native_codec):
    probe = client_factory(native_codec="python")
    type_available(probe, "dynamic")
    python_client = client_factory(native_codec="python")
    rows = [[0, None], [1, True], [2, 13], [3, 2.5], [4, "user_1"], [5, [1, 2]]]

    def roundtrip(codec):
        client = client_factory(native_codec=codec)
        table = f"rc_ins_dynamic_{codec}_{client_mode}"
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
        try:
            call(python_client.command, f"CREATE TABLE {table} (id UInt8, d Dynamic) ENGINE Memory")
            call(client.insert, table, rows, column_names=["id", "d"])
            return call(python_client.query, f"SELECT id, d, dynamicType(d) FROM {table} ORDER BY id").result_rows
        finally:
            call(python_client.command, f"DROP TABLE IF EXISTS {table}")

    # Dynamic inserts send str(value) with None as the literal "NULL"; the rust
    # encoder now builds that String column natively with exact wire parity, so
    # both rust and rust_strict insert without the python fallback.
    expected = roundtrip("python")
    assert roundtrip(native_codec) == expected
    assert [row[1] for row in expected] == ["NULL", "True", "13", "2.5", "user_1", "[1, 2]"]


@pytest.mark.local_only
@pytest.mark.parametrize(
    "type_name, expression, values, expected",
    [
        pytest.param(
            "Nullable(Tuple(Dynamic))",
            "value",
            [None, (13,)],
            [None, ("13",)],
            id="nullable",
        ),
        pytest.param(
            "Array(Nullable(Tuple(Dynamic)))",
            "value[1]",
            [[None], [(13,)]],
            [[None], [("13",)]],
            id="array",
        ),
        pytest.param(
            "Nullable(SimpleAggregateFunction(anyLast, Tuple(Dynamic)))",
            "value",
            [None, (13,)],
            [None, ("13",)],
            id="simple-aggregate",
        ),
        pytest.param(
            "Map(String, Nullable(Tuple(Dynamic)))",
            "value['user_1']",
            [{"user_1": None}, {"user_1": (13,)}],
            [{"user_1": None}, {"user_1": ("13",)}],
            id="map",
        ),
    ],
)
def test_rust_codec_nullable_tuple_dynamic_insert_parity(
    client_factory, call, client_mode, table_context, type_name, expression, values, expected
):
    python_client = client_factory(native_codec="python")
    type_available(python_client, "dynamic")
    settings = nullable_tuple_settings(python_client)
    rust_client = client_factory(native_codec="rust_strict")
    table = f"rc_nullable_tuple_dynamic_{client_mode}"
    with table_context(table, ["id UInt8", f"value {type_name}"], settings=settings):
        for offset, client in enumerate((python_client, rust_client)):
            context = InsertContext(
                table,
                ["id", "value"],
                [get_from_name("UInt8"), get_from_name(type_name)],
                [[2 * offset + i, value] for i, value in enumerate(values)],
                block_size=2,
            )
            call(client.insert, context=context)
        result = call(
            rust_client.query,
            f"SELECT value, if(isNull({expression}), 'None', dynamicType(tupleElement(assumeNotNull({expression}), 1))) "
            f"FROM {table} ORDER BY id",
        )
        assert result.result_rows == [(expected[0], "None"), (expected[1], "String")] * 2


@pytest.mark.parametrize(
    "type_name, rows, query, expected",
    [
        pytest.param(
            "Int256", "numpy_ints", "SELECT value FROM {table} ORDER BY value", [(13,), (2**64 - 1,)], marks=pytest.mark.local_only
        ),
        pytest.param(
            "UInt256", "numpy_ints", "SELECT value FROM {table} ORDER BY value", [(13,), (2**64 - 1,)], marks=pytest.mark.local_only
        ),
        pytest.param(
            "BFloat16", "float32_frame", "SELECT value FROM {table} ORDER BY value", [(1.5,), (2.0,)], marks=pytest.mark.local_only
        ),
        (
            "Map(String, Nested(f1 Dynamic(max_types=1)))",
            [[{"k": [{"f1": 13}, {"f1": "x"}]}]],
            "SELECT value FROM {table}",
            [({"k": [{"f1": "13"}, {"f1": "x"}]},)],
        ),
        pytest.param(
            "SimpleAggregateFunction(anyLast, Dynamic)", [[13]], "SELECT value FROM {table}", [("13",)], marks=pytest.mark.local_only
        ),
        pytest.param(
            "SimpleAggregateFunction(anyLast, Array(Dynamic))",
            [[[13, "x"]]],
            "SELECT value FROM {table}",
            [(["13", "x"],)],
            marks=pytest.mark.local_only,
        ),
    ],
)
def test_rust_codec_numpy_and_nested_dynamic_insert_parity(client_factory, call, client_mode, type_name, rows, query, expected):
    np = pytest.importorskip("numpy")
    python_client = client_factory(native_codec="python")
    if "Dynamic" in type_name:
        type_available(python_client, "dynamic")
    if rows == "numpy_ints":
        rows = [[np.int64(13)], [np.uint64(2**64 - 1)]]
    elif rows == "float32_frame":
        pd = pytest.importorskip("pandas")
        rows = pd.DataFrame({"value": np.array([1.5, 2.0], dtype=np.float32)})

    def roundtrip(codec, client):
        table = f"rc_ins_numpy_nested_{codec}_{client_mode}"
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
        try:
            call(python_client.command, f"CREATE TABLE {table} (value {type_name}) ENGINE MergeTree ORDER BY tuple()")
            if isinstance(rows, list):
                call(client.insert, table, rows, column_names=["value"])
            else:
                call(client.insert_df, table, rows)
            return call(python_client.query, query.format(table=table)).result_rows
        finally:
            call(python_client.command, f"DROP TABLE IF EXISTS {table}")

    assert roundtrip("python", python_client) == roundtrip("rust_strict", client_factory(native_codec="rust_strict")) == expected


def test_rust_codec_time_parity(client_factory, call, test_config):
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    settings = {"allow_suspicious_low_cardinality_types": 1, "enable_time_time64_type": 1}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)

    cases = [
        (
            "CAST(v AS Time)",
            ["-000:00:05", "000:00:00", "030:00:00"],
            [timedelta(seconds=-5), timedelta(0), timedelta(hours=30)],
        ),
        (
            "CAST(v AS Time64(9))",
            ["-000:00:05.500000000", "000:00:00.000000001", "001:02:03.123456789"],
            [timedelta(seconds=-5, microseconds=-500_000), timedelta(0), timedelta(seconds=3_723, microseconds=123_456)],
        ),
    ]
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    for expression, values, expected in cases:
        rows = ", ".join(f"('{value}')" for value in values)
        query = f"SELECT {expression} AS c FROM values('v String', {rows})"

        rust_result = call(rust_client.query, query)
        python_result = call(python_client.query, query)
        assert rust_result.result_rows == python_result.result_rows == [(value,) for value in expected]

        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)

        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)
    nullable_cases = [
        ("Time", ["000:00:13", None, "-000:00:05"]),
        ("Time64(6)", ["000:00:13.000079", None, "-000:00:05.500000"]),
        ("Time64(9)", ["-000:00:00.000000001", None, "000:00:00.000000001"]),
    ]
    for type_name, values in nullable_cases:
        rows = ", ".join("(NULL)" if value is None else f"('{value}')" for value in values)
        query = f"SELECT CAST(v AS Nullable({type_name})) AS c FROM values('v Nullable(String)', {rows})"

        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)

        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)

    low_card_queries = [
        ("SELECT CAST(v AS LowCardinality(Time)) AS c FROM values('v String', ('000:00:13'), ('-000:00:05'), ('000:00:13'))"),
        ("SELECT CAST(v AS LowCardinality(Nullable(Time))) AS c FROM values('v Nullable(String)', ('000:00:13'), (NULL), ('-000:00:05'))"),
    ]
    for query in low_card_queries:
        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)
        rust_df = call(rust_client.query_df, query)
        python_df = call(python_client.query_df, query)
        assert rust_df["c"].dtype == python_df["c"].dtype
        pd.testing.assert_frame_equal(rust_df, python_df)

    nested_queries = [
        ("SELECT [CAST('-000:00:00.000000001' AS Time64(9)), CAST('000:00:00.000000001' AS Time64(9))] AS c"),
        ("SELECT tuple(CAST('-000:00:05' AS Time), CAST('000:00:00.000000001' AS Time64(9))) AS c"),
        (
            "SELECT [tuple(CAST('-000:00:05' AS Time), "
            "CAST('-000:00:00.000000001' AS Time64(9))), "
            "tuple(CAST('000:00:13' AS Time), "
            "CAST('000:00:00.000000001' AS Time64(9)))] AS c"
        ),
        ("SELECT map('key', CAST('000:00:00.000000001' AS Time64(9)), 'key', CAST('000:00:00.000000002' AS Time64(9))) AS c"),
        ("SELECT [CAST(NULL AS Nullable(Time64(9))), CAST('000:00:00.000000001' AS Nullable(Time64(9)))] AS c"),
    ]
    for query in nested_queries:
        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)

        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            pd.testing.assert_frame_equal(rust_df, python_df)


@pytest.mark.parametrize(
    "type_name",
    [
        "Nullable(Time)",
        "Nullable(Time64(3))",
        "Nullable(Time64(6))",
        "Nullable(Time64(9))",
        "LowCardinality(Nullable(Time))",
        "SimpleAggregateFunction(anyLast, Nullable(Time64(6)))",
    ],
)
def test_rust_codec_all_null_time_block_df_parity(client_factory, call, test_config, type_name):
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    pd = pytest.importorskip("pandas")
    settings = {"allow_suspicious_low_cardinality_types": 1, "enable_time_time64_type": 1}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)

    all_null = f"SELECT CAST(NULL AS {type_name}) AS c FROM numbers(2)"
    one_null_block = f"SELECT CAST(if(number < 2, NULL, number) AS {type_name}) AS c FROM numbers(4)"
    for query in (all_null, one_null_block):
        for use_extended_dtypes in (False, True):
            kwargs = {"settings": {"max_block_size": 2}, "use_extended_dtypes": use_extended_dtypes}
            rust_df = call(rust_client.query_df, query, **kwargs)
            python_df = call(python_client.query_df, query, **kwargs)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)


def test_rust_codec_time64_zero_numpy_parity(client_factory, call, test_config):
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    settings = {"enable_json_type": 1, "enable_time_time64_type": 1, "flatten_nested": 0}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)

    scalar_query = "SELECT CAST(v AS Time64(0)) AS c FROM values('v String', ('-000:00:05'), ('000:00:00'), ('001:02:03'))"
    rust_np = call(rust_client.query_np, scalar_query)
    python_np = call(python_client.query_np, scalar_query)
    assert rust_np.dtype == python_np.dtype == np.dtype("timedelta64[s]")
    np.testing.assert_array_equal(rust_np, python_np)

    nullable_query = "SELECT CAST(v AS Nullable(Time64(0))) AS c FROM values('v Nullable(String)', ('-000:00:05'), (NULL), ('000:00:13'))"
    rust_np = call(rust_client.query_np, nullable_query)
    python_np = call(python_client.query_np, nullable_query)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)

    container_query = (
        "SELECT [CAST('-000:00:05' AS Time64(0)), CAST('000:00:13' AS Time64(0))] AS a, "
        "tuple(CAST('000:00:13' AS Time64(0)), CAST(NULL AS Nullable(Time64(0)))) AS t, "
        "[tuple(CAST('-000:00:05' AS Time64(0)), CAST(NULL AS Nullable(Time64(0))))] AS n, "
        "CAST([tuple(CAST('-000:00:05' AS Time64(0)), CAST(NULL AS Nullable(Time64(0))))] "
        "AS Nested(v Time64(0), n Nullable(Time64(0)))) AS nested_value"
    )
    rust_np = call(rust_client.query_np, container_query)
    python_np = call(python_client.query_np, container_query)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)

    nested_query = (
        "SELECT CAST([tuple(CAST('-000:00:05' AS Time64(0)), CAST(NULL AS Nullable(Time64(0))))] "
        "AS Nested(v Time64(0), n Nullable(Time64(0)))) AS c"
    )
    nested_result = call(rust_client.query, nested_query)
    assert nested_result.column_types[0].base_type == "Nested"
    rust_np = call(rust_client.query_np, nested_query)
    python_np = call(python_client.query_np, nested_query)
    np.testing.assert_array_equal(rust_np, python_np)
    nested_item = rust_np[0, 0][0]
    assert isinstance(nested_item["v"], np.timedelta64)
    assert nested_item["v"].dtype == np.dtype("timedelta64[s]")

    json_query = (
        'SELECT CAST(\'{"v":"-000:00:05","nested":{"t":"000:00:13"},'
        '"shared":[{"value":13},{"value":79}]}\' AS JSON(max_dynamic_paths=0, '
        "`v` Time64(0), `nested.t` Nullable(Time64(0)))) AS c"
    )
    rust_np = call(rust_client.query_np, json_query)
    python_np = call(python_client.query_np, json_query)
    np.testing.assert_array_equal(rust_np, python_np)
    json_item = rust_np.flatten()[0]
    assert isinstance(json_item["v"], np.timedelta64)
    assert json_item["v"].dtype == np.dtype("timedelta64[s]")
    assert isinstance(json_item["nested"]["t"], np.timedelta64)
    assert json_item["nested"]["t"].dtype == np.dtype("timedelta64[s]")
    assert json_item["shared"] == [{"value": np.int64(13)}, {"value": np.int64(79)}]
    assert all(type(item["value"]) is np.int64 for item in json_item["shared"])

    for query in (scalar_query, nullable_query, container_query, nested_query):
        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            pd.testing.assert_frame_equal(rust_df, python_df)

    # The Python query_df path stringifies compound JSON shared data. Keep the Rust path decoded,
    # matching query_np and the Rust codec's JSON shared-data contract.
    for use_extended_dtypes in (False, True):
        rust_df = call(rust_client.query_df, json_query, use_extended_dtypes=use_extended_dtypes)
        json_df_item = rust_df.iloc[0, 0]
        assert isinstance(json_df_item["v"], np.timedelta64)
        assert json_df_item["v"].dtype == np.dtype("timedelta64[s]")
        assert isinstance(json_df_item["nested"]["t"], np.timedelta64)
        assert json_df_item["nested"]["t"].dtype == np.dtype("timedelta64[s]")
        assert json_df_item["shared"] == [{"value": np.int64(13)}, {"value": np.int64(79)}]
        assert all(type(item["value"]) is np.int64 for item in json_df_item["shared"])


@pytest.mark.parametrize(
    "query",
    [
        "SELECT CAST('000:00:13.12' AS Time64(2)) AS c",
        "SELECT CAST('000:00:13.12' AS Nullable(Time64(2))) AS c",
        "SELECT [CAST('000:00:13.12' AS Time64(2))] AS c",
        "SELECT tuple(CAST('000:00:13.12' AS Time64(2)), CAST(NULL AS Nullable(Time64(2)))) AS c",
        "SELECT CAST([tuple(CAST('000:00:13.12' AS Time64(2)))] AS Nested(v Time64(2))) AS c",
        "SELECT CAST(CAST('000:00:13.12' AS Time64(2)) AS Variant(String, Time64(2))) AS c",
        'SELECT CAST(\'{"v":"000:00:13.12"}\' AS JSON(`v` Time64(2))) AS c',
    ],
    ids=["scalar", "nullable", "array", "tuple", "nested", "variant", "json"],
)
@pytest.mark.parametrize("method_name", ["query_np", "query_df"])
def test_rust_codec_time64_unsupported_numpy_scale_parity(client_factory, call, test_config, query, method_name):
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    settings = {"enable_json_type": 1, "enable_time_time64_type": 1, "flatten_nested": 0}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)

    for client in (rust_client, python_client):
        with pytest.raises(ProgrammingError, match=r"Cannot use .*Time64\(2\).* as a numpy or Pandas datatype"):
            call(getattr(client, method_name), query)


def test_rust_codec_interval_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = (
        "SELECT toIntervalYear(-13), toIntervalQuarter(79), toIntervalMonth(-13), "
        "toIntervalWeek(79), toIntervalDay(-13), toIntervalHour(79), "
        "toIntervalMinute(-13), toIntervalSecond(79), toIntervalMillisecond(-13), "
        "toIntervalMicrosecond(79), toIntervalNanosecond(-13), 'sentinel'"
    )

    rust_result = call(rust_client.query, query)
    python_result = call(python_client.query, query)
    assert rust_result.result_rows == python_result.result_rows
    assert [ch_type.name for ch_type in rust_result.column_types] == [ch_type.name for ch_type in python_result.column_types]

    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    parity_queries = [
        "SELECT toIntervalDay(v) AS c FROM values('v Int64', (-13), (0), (79))",
        "SELECT toIntervalSecond(v) AS c FROM values('v Int64', (-13), (0), (79))",
        "SELECT toIntervalDay(v) AS c FROM values('v Nullable(Int64)', (-13), (NULL), (79))",
        "SELECT toIntervalNanosecond(v) AS c FROM values('v Nullable(Int64)', (-13), (NULL), (79))",
        "SELECT [toIntervalMinute(-13), toIntervalMinute(79)] AS c",
        "SELECT tuple(toIntervalSecond(-13), 'x') AS c",
        "SELECT [CAST(NULL AS Nullable(IntervalHour)), toIntervalHour(79)] AS c",
        "SELECT map(toIntervalDay(-13), 'x') AS c",
    ]
    for parity_query in parity_queries:
        rust_np = call(rust_client.query_np, parity_query)
        python_np = call(python_client.query_np, parity_query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)

        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, parity_query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, parity_query, use_extended_dtypes=use_extended_dtypes)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)

    lc_query = "SELECT toLowCardinality(toIntervalHour(v)) AS c FROM values('v Int64', (13), (79), (13))"
    rust_df = call(rust_client.query_df, lc_query)
    python_df = call(python_client.query_df, lc_query)
    pd.testing.assert_frame_equal(rust_df, python_df)

    table = f"rc_ins_interval_{client_mode}"
    schema = (
        "id UInt32, d IntervalDay, n Nullable(IntervalHour), a Array(IntervalMinute), "
        "t Tuple(IntervalSecond, String), "
        "at Array(Tuple(IntervalMillisecond, IntervalMonth)), m Map(IntervalDay, String)"
    )
    rows = [
        [0, -13, None, [-13, 79], (-13, "x"), [(-13, 1), (79, -2)], {-13: "x"}],
        [1, 79, 13, [], (79, "y"), [], {}],
    ]
    try:
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
        call(python_client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(rust_client.insert, table, rows, column_names=["id", "d", "n", "a", "t", "at", "m"])

        expected = [tuple(row) for row in rows]
        assert call(rust_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == expected
        assert call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == expected
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "expr",
    [
        "CAST((CAST('000:00:13' AS Time), if(number = 0, NULL, toInt64(13))), 'Tuple(t Time, v Nullable(Int64))')",
        "CAST((CAST('000:00:13' AS Time), toDate(13)), 'Tuple(t Time, d Date)')",
    ],
    ids=["nullable_int", "date"],
)
def test_rust_codec_nested_time_sibling_df_parity(client_factory, call, test_config, expr):
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    pd = pytest.importorskip("pandas")
    settings = {"enable_time_time64_type": 1}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)
    query = f"SELECT {expr} AS c FROM numbers(2)"

    rust_df = call(rust_client.query_df, query, use_extended_dtypes=True)
    python_df = call(python_client.query_df, query, use_extended_dtypes=True)
    pd.testing.assert_frame_equal(rust_df, python_df)
    if "Nullable(Int64)" in expr:
        assert rust_df.iloc[0, 0]["v"] is pd.NA


@pytest.mark.parametrize("expr", DECODE_MATRIX.values(), ids=list(DECODE_MATRIX))
def test_rust_codec_decode_matrix_parity(client_factory, call, expr):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = f"SELECT {expr} AS c FROM numbers(13)"

    rust_result = call(rust_client.query, query)
    python_result = call(python_client.query, query)

    assert rust_result.result_rows == python_result.result_rows
    assert [t.name for t in rust_result.column_types] == [t.name for t in python_result.column_types]


def test_rust_codec_nothing_insert_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = "id UInt8, tn Tuple(Nullable(Nothing), UInt8), at Array(Tuple(Nullable(Nothing), UInt8)), an Tuple(Array(Nothing), UInt8)"
    rows = [
        [0, (None, 13), [(None, 5), (None, 7)], ([], 79)],
        [1, (None, 79), [], ([], 13)],
    ]
    names = ["id", "tn", "at", "an"]
    rust_table = f"rc_ins_nothing_rust_{client_mode}"
    py_table = f"rc_ins_nothing_py_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(client.insert, table, rows, column_names=names)
        select = f"SELECT * FROM {table} ORDER BY id"
        assert call(rust_client.query, select).result_rows == call(python_client.query, select).result_rows
        return call(rust_client.query, select).result_rows

    try:
        expected = [tuple(row) for row in rows]
        assert roundtrip(rust_client, rust_table) == expected
        assert roundtrip(python_client, py_table) == expected
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_nothing_np_df_parity(client_factory, call):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")

    # Sibling scalars inside tuples/maps are the accepted value-equal residue
    # (rust python int vs numpy scalar); assert_array_equal and
    # assert_frame_equal compare by value.
    parity_queries = [
        "SELECT NULL AS c FROM numbers(3)",
        "SELECT [NULL] AS c FROM numbers(3)",
        "SELECT tuple(NULL, toUInt8(number)) AS c FROM numbers(3)",
        "SELECT map() AS c FROM numbers(3)",
        "SELECT mapFromArrays([toUInt8(number)], [NULL]) AS c FROM numbers(3)",
    ]
    for query in parity_queries:
        rust_np = call(rust_client.query_np, query)
        python_np = call(python_client.query_np, query)
        assert rust_np.dtype == python_np.dtype
        np.testing.assert_array_equal(rust_np, python_np)

        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)

    # Empty flat Array runs break query_np identically in both codecs, so these
    # shapes are df-only.
    df_only_queries = [
        "SELECT array() AS c FROM numbers(3)",
        "SELECT tuple([], toUInt8(number)) AS c FROM numbers(3)",
    ]
    for query in df_only_queries:
        for use_extended_dtypes in (False, True):
            rust_df = call(rust_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            python_df = call(python_client.query_df, query, use_extended_dtypes=use_extended_dtypes)
            assert rust_df["c"].dtype == python_df["c"].dtype
            pd.testing.assert_frame_equal(rust_df, python_df)


def test_rust_codec_streaming_parity(client_factory, call, consume_stream):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = "SELECT number AS n, toString(number) AS s FROM numbers(5000)"

    def totals(client):
        block_rows = 0

        def on_block(block):
            nonlocal block_rows
            block_rows += len(block[0])

        consume_stream(call(client.query_column_block_stream, query, settings={"max_block_size": 1000}), on_block)

        row_count = 0

        def on_row(_row):
            nonlocal row_count
            row_count += 1

        consume_stream(call(client.query_rows_stream, query), on_row)
        return block_rows, row_count

    rust_totals = totals(rust_client)
    assert rust_totals == totals(python_client)
    assert rust_totals == (5000, 5000)


@pytest.mark.parametrize("client_mode", ["sync"], indirect=True)
@pytest.mark.parametrize(
    "method",
    ["query_rows_stream", "query_row_block_stream", "query_column_block_stream", "query_np_stream", "query_df_stream"],
)
@pytest.mark.http_only("HTTP sessions and session IDs")
def test_rust_codec_sync_early_close_releases_session(client_factory, call, method):
    """The sync transport drains the HTTP response before the same session can run another query."""
    if method in ("query_np_stream", "query_df_stream"):
        pytest.importorskip("numpy")
    if method == "query_df_stream":
        pytest.importorskip("pandas")
    client = client_factory(native_codec="rust_strict", compress=False)
    assert client.get_client_setting("session_id")
    query = "SELECT number, repeat('x', 512) AS s, sleepEachRow(0.00001) AS pause FROM numbers(100000)"
    stream = call(getattr(client, method), query, settings={"max_block_size": 1024, "max_threads": 1})
    source = stream.source.source
    with stream:
        for _ in stream:
            if source._thread is not None:
                break
    assert source._thread is not None
    assert not source._thread.is_alive()
    assert call(client.query, "SELECT 13").first_row == (13,)


def test_rust_codec_numeric_column_blocks_keep_typed_arrays(client_factory, call, consume_stream):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    expressions = [
        "toInt8(number) AS i8",
        "toInt16(number) AS i16",
        "toInt32(number) AS i32",
        "toInt64(number) AS i64",
        "toUInt8(number) AS u8",
        "toUInt16(number) AS u16",
        "toUInt32(number) AS u32",
        "toUInt64(number) AS u64",
        "toFloat32(number / 2) AS f32",
        "toFloat64(number) / 2 AS f64",
        "CAST(if(number = 1, NULL, number), 'Nullable(Int32)') AS nullable_i32",
    ]
    query = f"SELECT {', '.join(expressions)} FROM numbers(3)"

    def blocks(client):
        output = []
        consume_stream(call(client.query_column_block_stream, query), output.append)
        return output

    rust_blocks = blocks(rust_client)
    python_blocks = blocks(python_client)
    assert len(rust_blocks) == len(python_blocks) == 1
    expected_typecodes = ["b", "h", "i", "q", "B", "H", "I", "Q", "f", "d"]
    for rust_column, python_column, typecode in zip(rust_blocks[0][:-1], python_blocks[0][:-1], expected_typecodes):
        assert isinstance(rust_column, array.array)
        assert rust_column.typecode == python_column.typecode == typecode
        assert list(rust_column) == list(python_column)
    assert isinstance(rust_blocks[0][-1], list)
    assert rust_blocks[0][-1] == python_blocks[0][-1]


def test_rust_codec_column_block_container_parity(client_factory, call, consume_stream):
    from clickhouse_connect.driver.ctypes import data_conv

    if "driverc" not in data_conv.__name__:
        pytest.skip("container parity targets the C-accelerated python readers")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    expressions = [
        "toString(number) AS s",
        "CAST(if(number % 2 = 0, NULL, toString(number)) AS Nullable(String)) AS ns",
        "CAST(leftPad(toString(number), 6, '0') AS FixedString(6)) AS fs",
        "toDate(number) AS d",
        "toDateTime(number) AS dt",
        "toDateTime64(number, 3, 'UTC') AS dt64",
        "CAST(if(number % 2 = 0, NULL, number) AS Nullable(UInt64)) AS n",
        "CAST(if(number % 2 = 0, NULL, toDateTime(number)) AS Nullable(DateTime)) AS ndt",
        "CAST(toString(number % 3) AS LowCardinality(String)) AS lc",
        "CAST(if(number % 2 = 0, NULL, toString(number)) AS LowCardinality(Nullable(String))) AS lcn",
        "toUUID(concat(leftPad(lower(hex(number)), 8, '0'), '-1122-3344-5566-778899aabbcc')) AS u",
        "toIPv4(toUInt32(number)) AS ip",
        "tuple(number, toString(number)) AS tup",
        "CAST((toInt64(number), toString(number)), 'Tuple(a Int64, b String)') AS ntup",
        "range(number % 4) AS arr",
        "number AS num",
    ]
    query = f"SELECT {', '.join(expressions)} FROM numbers(10)"

    def blocks(client):
        output = []
        consume_stream(call(client.query_column_block_stream, query), output.append)
        return output

    rust_blocks = blocks(rust_client)
    python_blocks = blocks(python_client)
    assert len(rust_blocks) == len(python_blocks) == 1
    for rust_column, python_column in zip(rust_blocks[0], python_blocks[0]):
        assert type(rust_column) is type(python_column)
        assert list(rust_column) == list(python_column)


@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
def test_rust_codec_aggregate_function_decode(client_factory, call, native_codec):
    client = client_factory(native_codec=native_codec)
    result = call(
        client.query,
        "SELECT countState() AS count_state, "
        "sumState(toUInt64(number)) AS sum_state, "
        "sumState(CAST(number, 'Nullable(UInt64)')) AS nullable_sum_state, "
        "sumState(CAST(NULL, 'Nullable(UInt64)')) AS empty_nullable_sum_state "
        "FROM numbers(13)",
    )

    assert result.result_rows == [
        (
            b"\x0d",
            (78).to_bytes(8, "little"),
            b"\x01" + (78).to_bytes(8, "little"),
            b"\x00",
        )
    ]
    assert [column_type.name for column_type in result.column_types] == [
        "AggregateFunction(count)",
        "AggregateFunction(sum, UInt64)",
        "AggregateFunction(sum, Nullable(UInt64))",
        "AggregateFunction(sum, Nullable(UInt64))",
    ]


def test_rust_codec_aggregate_function_streaming(client_factory, call, consume_stream):
    client = client_factory(native_codec="rust_strict")
    query = (
        "SELECT number, sumState(toUInt64(number)) AS state, "
        "sumState(CAST(number, 'Nullable(UInt64)')) AS nullable_state "
        "FROM numbers(3) GROUP BY number ORDER BY number"
    )
    expected = [
        (
            number,
            number.to_bytes(8, "little"),
            b"\x01" + number.to_bytes(8, "little"),
        )
        for number in range(3)
    ]
    rows = []
    consume_stream(call(client.query_rows_stream, query), rows.append)

    assert rows == expected


def test_rust_codec_aggregate_function_np_df(client_factory, call):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    client = client_factory(native_codec="rust_strict")
    query = (
        "SELECT number, sumState(toUInt64(number)) AS state, "
        "sumState(CAST(number, 'Nullable(UInt64)')) AS nullable_state "
        "FROM numbers(3) GROUP BY number ORDER BY number"
    )
    expected_states = [number.to_bytes(8, "little") for number in range(3)]
    expected_nullable_states = [b"\x01" + state for state in expected_states]

    array = call(client.query_np, query)
    assert array.dtype["state"] == np.dtype("O")
    assert array.dtype["nullable_state"] == np.dtype("O")
    assert array["state"].tolist() == expected_states
    assert array["nullable_state"].tolist() == expected_nullable_states

    frame = call(client.query_df, query)
    assert frame["state"].dtype == np.dtype("O")
    assert frame["nullable_state"].dtype == np.dtype("O")
    pd.testing.assert_series_equal(
        frame["state"],
        pd.Series(expected_states, name="state", dtype=object),
    )
    pd.testing.assert_series_equal(
        frame["nullable_state"],
        pd.Series(expected_nullable_states, name="nullable_state", dtype=object),
    )


@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
def test_rust_codec_unsupported_aggregate_function_decode(client_factory, call, native_codec):
    client = client_factory(native_codec=native_codec)
    with pytest.raises(NotSupportedError):
        call(client.query, "SELECT avgState(number) AS agg FROM numbers(3)")


def test_rust_codec_nullable_tuple_decode(client_factory, call):
    client = client_factory(native_codec="rust_strict")
    query = "SELECT if(number % 2 = 0, CAST((number, 'x'), 'Nullable(Tuple(UInt64, String))'), NULL) AS t FROM numbers(4)"
    result = call(client.query, query, settings=nullable_tuple_settings(client))
    assert result.result_rows == [((0, "x"),), (None,), ((2, "x"),), (None,)]


def test_rust_codec_nullable_tuple_aggregate_function_decode(client_factory, call):
    # Null rows carry server-written placeholder states under the null mask,
    # so boundary recovery must stay correct across the masked rows.
    client = client_factory(native_codec="rust_strict")
    query = "SELECT if(number % 2 = 0, tuple(initializeAggregation('countState', number)), NULL) AS t FROM numbers(4)"
    result = call(client.query, query, settings=nullable_tuple_settings(client))
    assert result.result_rows == [((b"\x01",),), (None,), ((b"\x01",),), (None,)]


def test_rust_codec_nullable_tuple_column_block_container_parity(client_factory, call, consume_stream):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    settings = nullable_tuple_settings(rust_client)
    query = (
        "SELECT if(number % 2 = 0, CAST(tuple(number), 'Nullable(Tuple(UInt64))'), NULL) AS t, "
        "if(number % 2 = 0, CAST(tuple(), 'Nullable(Tuple())'), NULL) AS e FROM numbers(4)"
    )

    def blocks(client):
        output = []
        consume_stream(call(client.query_column_block_stream, query, settings=settings), output.append)
        return output

    rust_blocks = blocks(rust_client)
    python_blocks = blocks(python_client)
    assert python_blocks == [[[(0,), None, (2,), None], [(), None, (), None]]]
    assert len(rust_blocks) == 1
    for rust_column, python_column in zip(rust_blocks[0], python_blocks[0]):
        assert type(rust_column) is type(python_column)
        assert list(rust_column) == list(python_column)


def test_rust_codec_eligibility_routing(client_factory, call):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust")
    strict_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    python_df = call(python_client.query_df, "SELECT number FROM numbers(10)")
    # numpy/pandas output is now served by the rust codec, so both rust and rust_strict route through it.
    pd.testing.assert_frame_equal(call(rust_client.query_df, "SELECT number FROM numbers(10)"), python_df)
    pd.testing.assert_frame_equal(call(strict_client.query_df, "SELECT number FROM numbers(10)"), python_df)

    # Timezone contexts remain a Python fallback until type/tz coverage lands.
    with pytest.raises(NotSupportedError):
        call(strict_client.query, "SELECT toDateTime(number) FROM numbers(3)", query_tz="America/New_York")


@pytest.mark.local_only
def test_rust_codec_insert_refusal_surfaces_directly(client_factory, call, caplog, table_context):
    client = client_factory(native_codec="rust_strict")
    context = InsertContext(
        "rust_codec_insert_refusal",
        ["v"],
        [get_from_name("UInt8")],
        [(13,)],
        query_formats={"UInt8": "string"},
    )

    with (
        table_context("rust_codec_insert_refusal", ["v UInt8"], order_by="v"),
        caplog.at_level(logging.DEBUG, logger="clickhouse_connect.driver.streaming"),
    ):
        with pytest.raises(NotSupportedError, match="per-column or per-type write formats"):
            call(client.data_insert, context)

    # An expected refusal is quiet: no ERROR-level records and no rebuilt second attempt.
    streaming_records = [r for r in caplog.records if r.name == "clickhouse_connect.driver.streaming"]
    assert not [r for r in streaming_records if r.levelno >= logging.ERROR]
    assert sum("Insert producer error" in r.getMessage() for r in streaming_records) == 1


@pytest.mark.parametrize("method", ["query_row_block_stream", "query_df_stream"])
def test_rust_codec_midstream_error_parity(client_factory, call, consume_stream, method):
    if method == "query_df_stream":
        pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = "SELECT number, sleepEachRow(0.01), throwIf(number = 20) FROM numbers(40)"
    settings = {"max_block_size": 1, "wait_end_of_query": 0}
    for client in (rust_client, python_client):
        blocks = []
        with pytest.raises(StreamFailureError) as error:
            consume_stream(call(getattr(client, method), query, settings=settings), blocks.append)
        assert blocks
        assert error.value.code == 395


def test_rust_codec_columns_only_limit_zero(client_factory, call):
    strict_client = client_factory(native_codec="rust_strict")

    result = call(strict_client.query, "SELECT number AS n, toString(number) AS s FROM numbers(10) LIMIT 0")

    assert result.column_names == ("n", "s")
    assert [t.name for t in result.column_types] == ["UInt64", "String"]
    assert result.result_rows == []


# numpy/pandas dtype parity matrix. Values chosen to exercise nulls, tz materialization, and dtype width.
NP_DF_MATRIX = {
    "int128": "toInt128(number) - toInt128('170141183460469231731687303715884105000')",
    "uint256": "toUInt256('115792089237316195423570985008687907853269984665640564039457584007913129639000') + number",
    "int32": "toInt32(number) - 5",
    "uint64": "number",
    "float64": "toFloat64(number) / 2",
    "bool": "CAST(number % 2 AS Bool)",
    "string": "toString(number)",
    "fixed_string": "CAST(leftPad(toString(number), 6, '0') AS FixedString(6))",
    "date": "toDate(number)",
    "date32": "toDate32(number)",
    "datetime": "toDateTime(number)",
    "datetime_utc": "toDateTime(number, 'UTC')",
    "datetime_named_tz": "toDateTime(number, 'America/New_York')",
    "datetime64_3": "toDateTime64(number, 3)",
    "datetime64_6": "toDateTime64(number, 6)",
    "datetime64_9": "toDateTime64(number, 9)",
    "datetime64_named_tz": "toDateTime64(number, 3, 'America/New_York')",
    "nullable_int": "CAST(if(number % 3 = 0, NULL, toInt32(number)) AS Nullable(Int32))",
    "nullable_uint64": "CAST(if(number % 3 = 0, NULL, number) AS Nullable(UInt64))",
    "nullable_float": "CAST(if(number % 3 = 0, NULL, toFloat64(number) / 2) AS Nullable(Float64))",
    "nullable_string": "CAST(if(number % 3 = 0, NULL, toString(number)) AS Nullable(String))",
    "invalid_utf8_string": "if(number % 2 = 0, unhex('ff'), toString(number))",
    "nullable_datetime": "CAST(if(number % 3 = 0, NULL, toDateTime(number)) AS Nullable(DateTime))",
    "nullable_datetime64": "CAST(if(number % 3 = 0, NULL, toDateTime64(number, 3)) AS Nullable(DateTime64(3)))",
    "low_card_string": "CAST(toString(number % 3) AS LowCardinality(String))",
    "low_card_nullable_string": "CAST(if(number % 2 = 0, NULL, toString(number)) AS LowCardinality(Nullable(String)))",
    "enum8": "CAST(if(number % 2 = 0, 'a', 'b') AS Enum8('a' = 1, 'b' = 2))",
    "enum16": "CAST(if(number % 2 = 0, 'x', 'y') AS Enum16('x' = 100, 'y' = 200))",
    "uuid": "toUUID(concat(leftPad(lower(hex(number)), 8, '0'), '-1122-3344-5566-778899aabbcc'))",
    "nullable_uuid": (
        "CAST(if(number % 3 = 0, NULL, toUUID(concat(leftPad(lower(hex(number)), 8, '0'), "
        "'-1122-3344-5566-778899aabbcc'))) AS Nullable(UUID))"
    ),
    "decimal64": "toDecimal64(number / 3 - 2, 4)",
    "decimal128": "toDecimal128(number / 3 - 2, 10)",
    "ipv4": "toIPv4(toUInt32(number * 16909060))",
    "ipv6": "toIPv6(concat('2001:db8::', lower(hex(toUInt16(number + 1)))))",
    # Non-null nested scalars stay python-native under rust (value-equal to python's numpy scalars).
    "array_int": "range(number % 4)",
    "array_string": "arrayMap(x -> toString(x), range(number % 4))",
    # Nested nulls are refinalized to match the python codec per leaf type (pd.NA, NaN, NaT, numpy scalars).
    "array_nullable_int": "arrayMap(x -> if(x % 2 = 0, NULL, toInt64(x)), range(number % 4))",
    "array_nullable_string": "arrayMap(x -> if(x % 2 = 0, NULL, toString(x)), range(number % 4))",
    "array_nullable_float": "arrayMap(x -> if(x % 2 = 0, NULL, toFloat64(x) / 2), range(number % 4))",
    "array_nullable_date": "arrayMap(x -> if(x % 2 = 0, NULL, toDate(x)), range(number % 4))",
    "array_nullable_datetime": "arrayMap(x -> if(x % 2 = 0, NULL, toDateTime(x, 'UTC')), range(number % 4))",
    "tuple_unnamed": "tuple(number, toString(number))",
    "tuple_named": "CAST((toInt64(number), toString(number)), 'Tuple(a Int64, b String)')",
    "tuple_nullable_int": "tuple(if(number % 2 = 0, NULL, toInt64(number)), toString(number))",
    "map_string_int": "mapFromArrays(arrayMap(x -> concat('k', toString(x)), range(number % 4)), range(number % 4))",
    "map_nullable_int": "CAST(map('k', if(number % 2 = 0, NULL, toInt64(number))), 'Map(String, Nullable(Int64))')",
    "array_tuple_nullable": "arrayMap(x -> tuple(if(x % 2 = 0, NULL, toInt64(x)), toString(x)), range(number % 4))",
    # Non-nullable and null-free temporal leaves are still rewrapped to numpy datetime64 to match python.
    "array_date_nonnull": "arrayMap(x -> toDate(x), range(number % 4))",
    "tuple_nullable_int_date": "CAST((if(number % 2 = 0, NULL, toInt64(number)), toDate(number)), 'Tuple(a Nullable(Int64), b Date)')",
    # SimpleAggregateFunction converts as its element type. Geo aliases take the object exit on both codecs.
    "simple_agg_uint64": "CAST(number AS SimpleAggregateFunction(sum, UInt64))",
    "simple_agg_string": "CAST(toString(number) AS SimpleAggregateFunction(anyLast, String))",
    "simple_agg_date": "CAST(toDate(number + 13) AS SimpleAggregateFunction(anyLast, Date))",
    "simple_agg_datetime": "CAST(toDateTime(number, 'UTC') AS SimpleAggregateFunction(anyLast, DateTime('UTC')))",
    "point": "(toFloat64(number), toFloat64(number) / 2)::Point",
    "ring": "[(toFloat64(number), toFloat64(number) / 2), (toFloat64(number) + 1, toFloat64(number))]::Ring",
}


@pytest.mark.parametrize("expr", NP_DF_MATRIX.values(), ids=list(NP_DF_MATRIX))
def test_rust_codec_np_df_parity(client_factory, call, expr):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = f"SELECT {expr} AS c FROM numbers(13)"

    rust_np = call(rust_client.query_np, query)
    python_np = call(python_client.query_np, query)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)

    rust_df = call(rust_client.query_df, query)
    python_df = call(python_client.query_df, query)
    assert rust_df["c"].dtype == python_df["c"].dtype
    pd.testing.assert_frame_equal(rust_df, python_df)


def test_rust_codec_bfloat16_parity(client_factory, call, client_mode):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    settings = {"allow_suspicious_low_cardinality_types": 1}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)
    if not python_client.min_version("24.11"):
        pytest.skip("BFloat16 requires ClickHouse 24.11+")

    query = (
        "SELECT "
        "CAST(toFloat32(number) + 0.1 AS BFloat16) AS bf, "
        "CAST(if(number = 1, NULL, toFloat32(number) + 0.1) AS Nullable(BFloat16)) AS nbf, "
        "[CAST(toFloat32(number) + 0.1 AS BFloat16)] AS abf, "
        "tuple(CAST(toFloat32(number) + 0.1 AS BFloat16), toString(number)) AS tbf, "
        "[tuple(CAST(toFloat32(number) + 0.1 AS BFloat16), toUInt8(number))] AS atbf, "
        "CAST(toFloat32(number % 2) + 0.1 AS LowCardinality(BFloat16)) AS lcbf "
        "FROM numbers(3)"
    )
    rust_result = call(rust_client.query, query)
    python_result = call(python_client.query, query)
    assert rust_result.result_rows == python_result.result_rows
    assert [ch_type.name for ch_type in rust_result.column_types] == [ch_type.name for ch_type in python_result.column_types]

    numpy_query = (
        "SELECT "
        "CAST(toFloat32(number) + 0.1 AS BFloat16) AS bf, "
        "CAST(if(number = 1, NULL, toFloat32(number) + 0.1) AS Nullable(BFloat16)) AS nbf "
        "FROM numbers(3)"
    )
    rust_np = call(rust_client.query_np, numpy_query)
    python_np = call(python_client.query_np, numpy_query)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_equal(rust_np, python_np)

    for use_extended_dtypes in (False, True):
        rust_df = call(rust_client.query_df, numpy_query, use_extended_dtypes=use_extended_dtypes)
        python_df = call(python_client.query_df, numpy_query, use_extended_dtypes=use_extended_dtypes)
        pd.testing.assert_frame_equal(rust_df, python_df)

    # Nested nullable BFloat16 leaves densify to np.float32 with NaN in numpy output and pd.NA in
    # extended output. The Nullable(Float32) tuple sibling keeps python float/None in numpy output.
    nested_query = (
        "SELECT "
        "CAST(multiIf(number = 0, [toFloat32(1.5), NULL, toFloat32(-0.0)], number = 1, [NULL], number = 2, [], "
        "[toFloat32(nan), toFloat32(79)]), 'Array(Nullable(BFloat16))') AS anbf, "
        "CAST((if(number = 0, NULL, toFloat32(1.5)), if(number = 1, NULL, toFloat32(2.5))), "
        "'Tuple(Nullable(BFloat16), Nullable(Float32))') AS tnbf "
        "FROM numbers(4)"
    )

    rust_nested_np = call(rust_client.query_np, nested_query)
    python_nested_np = call(python_client.query_np, nested_query)
    assert exact_cells(rust_nested_np.tolist()) == exact_cells(python_nested_np.tolist())
    assert [type(leaf) for leaf in rust_nested_np[0, 0]] == [np.float32, np.float32, np.float32]
    assert np.isnan(rust_nested_np[0, 0][1])
    assert isinstance(rust_nested_np[0, 1][0], np.float32) and np.isnan(rust_nested_np[0, 1][0])
    assert rust_nested_np[1, 1][1] is None

    for use_extended_dtypes in (False, True):
        rust_df = call(rust_client.query_df, nested_query, use_extended_dtypes=use_extended_dtypes)
        python_df = call(python_client.query_df, nested_query, use_extended_dtypes=use_extended_dtypes)
        pd.testing.assert_frame_equal(rust_df, python_df)
        cell = rust_df["anbf"].iloc[0]
        if use_extended_dtypes:
            assert cell[1] is pd.NA
        else:
            assert np.isnan(cell[1])

    schema = (
        "id UInt8, bf BFloat16, nbf Nullable(BFloat16), abf Array(BFloat16), "
        "tbf Tuple(BFloat16, String), atbf Array(Tuple(BFloat16, UInt8)), "
        "lcbf LowCardinality(BFloat16)"
    )
    rows = [
        [0, 1.1, None, [1.1, -1.1], (1.1, "user_1"), [(1.1, 13)], 1.1],
        [1, -1.1, -1.1, [], (-1.1, "user_2"), [], -1.1],
        [2, 13.0, 79.0, [13.0], (13.0, "user_3"), [(13.0, 79)], 1.1],
    ]
    names = ["id", "bf", "nbf", "abf", "tbf", "atbf", "lcbf"]
    rust_table = f"rc_ins_bf16_rust_{client_mode}"
    python_table = f"rc_ins_bf16_python_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=names)
        return call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert roundtrip(rust_client, rust_table) == roundtrip(python_client, python_table)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


@pytest.mark.parametrize(
    "expr",
    [
        "arrayMap(x -> if(x % 2 = 0, NULL, toDateTime(x, 'America/Denver')), range(number % 4))",
        "tuple(if(number % 2 = 0, NULL, toDateTime64(number, 3, 'America/Denver')), toString(number))",
    ],
    ids=["array_nullable_datetime_named_tz", "tuple_nullable_datetime64_named_tz"],
)
def test_rust_codec_nested_named_tz_df_parity(client_factory, call, expr):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = f"SELECT {expr} AS c FROM numbers(13)"

    rust_df = call(rust_client.query_df, query, use_extended_dtypes=True)
    python_df = call(python_client.query_df, query, use_extended_dtypes=True)
    pd.testing.assert_frame_equal(rust_df, python_df)


@pytest.mark.parametrize("type_name", ["DateTime('America/Denver')", "DateTime64(3, 'America/Denver')"])
def test_rust_codec_nullable_named_tz_df_parity(client_factory, call, type_name):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = f"SELECT CAST(if(number = 0, NULL, number) AS Nullable({type_name})) AS c FROM numbers(3)"

    rust_df = call(rust_client.query_df, query)
    python_df = call(python_client.query_df, query)
    pd.testing.assert_frame_equal(rust_df, python_df)


@pytest.mark.parametrize("type_name", ["DateTime('America/Denver')", "DateTime64(3, 'America/Denver')"])
def test_rust_codec_nullable_named_tz_np_scalar_parity(client_factory, call, type_name):
    np = pytest.importorskip("numpy")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = f"SELECT CAST(if(number = 0, NULL, number) AS Nullable({type_name})) AS c FROM numbers(3)"

    rust_values = call(rust_client.query_np, query).flatten().tolist()
    python_values = call(python_client.query_np, query).flatten().tolist()

    assert rust_values[0] is None and python_values[0] is None
    for rust_value, python_value in zip(rust_values[1:], python_values[1:]):
        assert type(rust_value) is type(python_value) is np.datetime64
        assert rust_value.dtype == python_value.dtype
        assert rust_value == python_value


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("block_size", [3, 79])
@pytest.mark.parametrize("nulls", ["none", "some", "first", "last", "all", "empty"])
def test_rust_codec_nullable_temporal_buffer_parity(client_factory, call, consume_stream, extended, block_size, nulls):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    columns = [
        ("Date", "toDate('2024-01-01') + number", "D"),
        ("Date32", "toDate32('2299-01-01') + number", "D"),
        ("DateTime", "toDateTime(1700000000 + number)", "s"),
        ("DateTime64(3)", "toDateTime64(-1000000000 + number, 3)", "ms"),
        *[
            (
                f"DateTime64({scale}, 'America/Santiago')",
                f"toDateTime64(1700000000 + number, {scale}, 'America/Santiago')",
                unit,
            )
            for scale, unit in [(0, "s"), (3, "ms"), (6, "us"), (9, "ns")]
        ],
        ("DateTime('America/Santiago')", "toDateTime(1700000000 + number, 'America/Santiago')", "s"),
        ("SimpleAggregateFunction(anyLast, Nullable(Date))", "toDate('2024-01-01') + number", "D"),
        (
            "SimpleAggregateFunction(anyLast, Nullable(DateTime64(3, 'America/Santiago')))",
            "toDateTime64(1700000000 + number, 3, 'America/Santiago')",
            "ms",
        ),
    ]
    condition = {"none": "0", "some": "number % 3 = 1", "first": "number < 3", "last": "number >= 6", "all": "1", "empty": "0"}[nulls]
    expressions = [
        f"CAST(if({condition}, NULL, {value}) AS "
        f"{type_name if type_name.startswith('SimpleAggregateFunction') else f'Nullable({type_name})'}) AS c{index}"
        for index, (type_name, value, _unit) in enumerate(columns)
    ]
    query = f"SELECT {', '.join(expressions)} FROM numbers({0 if nulls == 'empty' else 9})"
    settings = {"max_block_size": block_size, "max_threads": 1}
    kwargs = {"settings": settings, "use_extended_dtypes": extended}
    frame = call(rust_client.query_df, query, **kwargs)
    pd.testing.assert_frame_equal(frame, call(python_client.query_df, query, **kwargs))
    rust_frames, python_frames = [], []
    consume_stream(call(rust_client.query_df_stream, query, **kwargs), rust_frames.append)
    consume_stream(call(python_client.query_df_stream, query, **kwargs), python_frames.append)
    assert len(rust_frames) == len(python_frames)
    for actual, expected in zip(rust_frames, python_frames):
        pd.testing.assert_frame_equal(actual, expected)
    if extended and nulls != "empty":
        for index in [4, 5, 6, 7, 8, 10]:
            assert str(frame[f"c{index}"].dtype).endswith(", America/Santiago]")
    output = call(rust_client.query_np, query, settings=settings)
    expected = call(python_client.query_np, query, settings=settings)
    assert output.dtype == expected.dtype and output.shape == expected.shape
    np.testing.assert_array_equal(output, expected)
    for row in output:
        for value, (_type_name, _expression, unit) in zip(row, columns):
            assert value is None or type(value) is np.datetime64 and value.dtype == np.dtype(f"datetime64[{unit}]")
    pieces = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), pieces.append)
    if pieces:
        np.testing.assert_array_equal(np.concatenate(pieces), output)


def test_rust_codec_np_df_stream_parity(client_factory, call, consume_stream):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = "SELECT number AS n, toString(number) AS s, toDateTime64(number, 3) AS dt FROM numbers(5000)"

    def np_blocks(client):
        blocks = []
        consume_stream(call(client.query_np_stream, query, settings={"max_block_size": 1000}), blocks.append)
        return blocks

    def df_blocks(client):
        parts = []
        consume_stream(call(client.query_df_stream, query, settings={"max_block_size": 1000}), parts.append)
        return parts

    rust_np, python_np = np_blocks(rust_client), np_blocks(python_client)
    assert len(rust_np) > 1  # max_block_size forced multiple blocks
    for name in ("n", "s", "dt"):
        np.testing.assert_array_equal(np.concatenate([b[name] for b in rust_np]), np.concatenate([b[name] for b in python_np]))

    rust_df = pd.concat(df_blocks(rust_client), ignore_index=True)
    python_df = pd.concat(df_blocks(python_client), ignore_index=True)
    pd.testing.assert_frame_equal(rust_df, python_df)


def test_rust_codec_empty_df_parity(client_factory, call):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = "SELECT number AS n, toString(number) AS s FROM numbers(0)"
    pd.testing.assert_frame_equal(call(rust_client.query_df, query), call(python_client.query_df, query))


@pytest.mark.parametrize("mixed", [False, True], ids=["homogeneous", "mixed"])
def test_rust_codec_buffer_numeric_results(client_factory, call, consume_stream, mixed):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    extra = ", CAST(number % 3 AS Bool) AS b, toDate(number) AS d, toString(number) AS s" if mixed else ", toInt32(number) AS n"
    query = f"SELECT toInt32(toInt64(number) - 13) AS i{extra} FROM numbers(79)"
    settings = {"max_block_size": 7}

    rust_np = call(rust_client.query_np, query, settings=settings)
    python_np = call(python_client.query_np, query, settings=settings)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)
    assert rust_np.flags.writeable
    if mixed:
        rust_np["i"][0] = 79
    else:
        rust_np[0, 0] = 79
    for extended in (False, True):
        rust_df = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
        python_df = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
        pd.testing.assert_frame_equal(rust_df, python_df)
        assert [getattr(dtype, "byteorder", None) for dtype in rust_df.dtypes] == [
            getattr(dtype, "byteorder", None) for dtype in python_df.dtypes
        ]
        rust_df.iloc[0, 0] = 79

    numpy_blocks = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), numpy_blocks.append)
    assert len(numpy_blocks) > 1
    np.testing.assert_array_equal(np.concatenate(numpy_blocks), python_np)
    assert all(block.flags.writeable for block in numpy_blocks)
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=True), frames.append)
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), python_df)
    for frame in frames:
        frame.iloc[0, 0] = 79


@pytest.mark.parametrize("extended", [False, True])
def test_rust_codec_buffer_nullable_numeric_results(client_factory, call, consume_stream, extended):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = """
        SELECT
            CAST(if(number % 3 = 0, NULL, toUInt64(18446744073709551615) - number) AS Nullable(UInt64)) AS u,
            CAST(if(number % 3 = 0, NULL, toInt32(number) - 13) AS Nullable(Int32)) AS i,
            CAST(if(number % 3 = 0, NULL, number / 4.0) AS Nullable(Float32)) AS f,
            CAST(if(number % 3 = 0, NULL, number % 2) AS Nullable(Bool)) AS b,
            [toInt32(number)] AS a
        FROM numbers(79)
    """
    settings = {"max_block_size": 7}
    rust_df = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    python_df = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    pd.testing.assert_frame_equal(rust_df, python_df)
    if extended:
        assert rust_df["u"].iloc[1] == 18446744073709551614
        assert str(rust_df["u"].dtype) == "UInt64"
        assert rust_df["f"].dtype == np.dtype("float64")
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=extended), frames.append)
    assert len(frames) > 1
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), python_df)
    for frame in [rust_df, *frames]:
        frame.iloc[0, 0] = 79
        frame.iloc[0, 2] = 13.5
        frame.iloc[0, 3] = True

    rust_np = call(rust_client.query_np, query, settings=settings)
    python_np = call(python_client.query_np, query, settings=settings)
    assert rust_np.dtype == python_np.dtype
    numpy_blocks = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), numpy_blocks.append)
    assert len(numpy_blocks) > 1
    for output in (rust_np, np.concatenate(numpy_blocks)):
        assert output.shape == python_np.shape == (79, 5)
        for index in range(5):
            if index == 2:
                np.testing.assert_array_equal(output[:, index].astype("float64"), python_np[:, index].astype("float64"))
            else:
                np.testing.assert_array_equal(output[:, index], python_np[:, index])
    for block in [rust_np, *numpy_blocks]:
        assert block.flags.writeable
        block[0, 0] = 79


@pytest.mark.parametrize("family", ["bfloat16", "interval"])
@pytest.mark.parametrize("extended", [False, True])
def test_rust_codec_buffer_bfloat16_interval_results(client_factory, call, consume_stream, family, extended):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    if family == "bfloat16":
        if not python_client.min_version("24.11"):
            pytest.skip("BFloat16 requires ClickHouse 24.11+")
        projection = (
            "CAST(multiIf(number = 0, -0.0, number = 1, nan, number / 4) AS BFloat16) AS bf, "
            "CAST(multiIf(number % 3 = 0, NULL, number = 1, nan, number / 4) AS Nullable(BFloat16)) AS nbf"
        )
    else:
        units = ["Nanosecond", "Microsecond", "Millisecond", "Second", "Minute", "Hour", "Day", "Week", "Month", "Quarter", "Year"]
        projection = ", ".join(
            f"toInterval{unit}(toInt64(number) - 39) AS i{index}, "
            f"toInterval{unit}(if(number % 3 = 0, NULL, toInt64(number) - 39)) AS n{index}"
            for index, unit in enumerate(units)
        )
    query = f"SELECT {projection} FROM numbers(79)"
    settings = {"max_block_size": 7}
    rust_np = call(rust_client.query_np, query, settings=settings)
    python_np = call(python_client.query_np, query, settings=settings)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)
    arrays = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), arrays.append)
    assert len(arrays) > 1
    np.testing.assert_array_equal(np.concatenate(arrays), python_np)
    for output in [rust_np, *arrays]:
        assert output.flags.writeable
        if output.dtype.names:
            output[output.dtype.names[0]][0] = 13
        else:
            output[0, 0] = 13

    rust_df = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    python_df = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    pd.testing.assert_frame_equal(rust_df, python_df)
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=extended), frames.append)
    assert len(frames) > 1
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), python_df)
    if family == "bfloat16":
        assert rust_df["bf"].dtype == np.dtype("float32")
        assert rust_df["nbf"].dtype == (pd.Float32Dtype() if extended else np.dtype("float32"))
        assert pd.isna(rust_df["nbf"].iloc[0]) and pd.isna(rust_df["nbf"].iloc[1])
    else:
        assert all(rust_df[f"i{index}"].dtype == np.dtype("int64") for index in range(11))
        if extended:
            assert all(rust_df[f"n{index}"].dtype == pd.Int64Dtype() for index in range(11))
    for frame in [rust_df, *frames]:
        frame.iloc[0, 0] = 13
        frame.iloc[0, 1] = 79


@pytest.mark.parametrize("family", ["calendar", "duration"])
@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("block_size", [7, 79])
def test_rust_codec_buffer_temporal_results(client_factory, call, consume_stream, test_config, family, extended, block_size):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    python_client = client_factory(native_codec="python")
    settings = {"max_block_size": block_size}
    if family == "duration":
        if test_config.cloud:
            pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")
        if not python_client.min_version("25.6"):
            pytest.skip("Time and Time64 require ClickHouse 25.6+")
        settings["enable_time_time64_type"] = 1
        expressions = ["CAST(toInt32(number) * 3000 - 90000 AS Time)"]
        expressions.extend(
            f"CAST(concat(if(number % 2 = 0, '-', ''), '000:00:13.', leftPad(toString(number * 1234567 + 13), 9, '0')) AS Time64({scale}))"
            for scale in (0, 3, 6, 9)
        )
        projection = ", ".join(
            f"{expression} AS v{index}, if(number % 3 = 0, NULL, {expression}) AS n{index}" for index, expression in enumerate(expressions)
        )
    else:
        projection = ", ".join(
            ["toDate(number) AS d", "toDate32('1969-12-31') + toIntervalDay(number) AS d32", "toDateTime(number) AS dt"]
            + [f"toDateTime64(toInt64(number) - 39, {scale}, 'UTC') AS dt{scale}" for scale in (0, 3, 6, 9)]
            + ["fromUnixTimestamp64Nano(toInt64(number) - 39, 'America/New_York') AS tz"]
        )
    rust_client = client_factory(native_codec="rust_strict")
    query = f"SELECT {projection} FROM numbers(79)"
    rust_np = call(rust_client.query_np, query, settings=settings)
    python_np = call(python_client.query_np, query, settings=settings)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)
    arrays = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), arrays.append)
    assert len(arrays) > 1 if block_size == 7 else len(arrays) == 1
    np.testing.assert_array_equal(np.concatenate(arrays), python_np)
    rust_df = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    python_df = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    pd.testing.assert_frame_equal(rust_df, python_df)
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=extended), frames.append)
    assert len(frames) > 1 if block_size == 7 else len(frames) == 1
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), python_df)
    for output in [rust_np, *arrays]:
        assert output.flags.writeable
        if output.dtype.names:
            output[output.dtype.names[0]][0] = output[output.dtype.names[0]][-1]
        else:
            output[0, 0] = output[-1, 0]
    for frame in [rust_df, *frames]:
        for index in range(len(frame.columns)):
            frame.iloc[0, index] = frame.iloc[-1, index]
    empty_query = f"SELECT {projection} FROM numbers(0)"
    np.testing.assert_array_equal(
        call(rust_client.query_np, empty_query, settings=settings), call(python_client.query_np, empty_query, settings=settings)
    )
    pd.testing.assert_frame_equal(
        call(rust_client.query_df, empty_query, settings=settings, use_extended_dtypes=extended),
        call(python_client.query_df, empty_query, settings=settings, use_extended_dtypes=extended),
    )


def test_rust_codec_buffer_nullable_alias_results(client_factory, call):
    np = pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    query = """
        SELECT
            CAST(if(number % 3 = 0, NULL, toInt32(number) - 13) AS Nullable(SimpleAggregateFunction(anyLast, Int32))) AS i,
            CAST(if(number % 3 = 0, NULL, number % 2 = 0) AS Nullable(SimpleAggregateFunction(anyLast, Bool))) AS b,
            CAST(if(number % 3 = 0, NULL, number / 4) AS Nullable(SimpleAggregateFunction(anyLast, Float32))) AS f
        FROM numbers(20)
    """
    expected_i = np.array([np.nan if n % 3 == 0 else n - 13 for n in range(20)], dtype="float64")
    expected_b = [None if n % 3 == 0 else n % 2 == 0 for n in range(20)]
    expected_f = np.array([np.nan if n % 3 == 0 else n / 4 for n in range(20)], dtype="float32")
    result = call(rust_client.query_np, query)
    assert result.dtype == np.dtype([("i", "float64"), ("b", "object"), ("f", "float32")])
    np.testing.assert_array_equal(result["i"], expected_i)
    assert list(result["b"]) == expected_b
    np.testing.assert_array_equal(result["f"], expected_f)
    frame = call(rust_client.query_df, query)
    assert frame["i"].dtype == np.dtype("float64") and frame["f"].dtype == np.dtype("float32")
    np.testing.assert_array_equal(frame["i"].to_numpy(), expected_i)
    assert list(frame["b"]) == expected_b
    np.testing.assert_array_equal(frame["f"].to_numpy(), expected_f)
    frame.iloc[0, 0] = 79


def test_rust_codec_buffer_nullable_time_alias_results(client_factory, call, test_config):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")
    python_client = client_factory(native_codec="python")
    if not python_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")
    settings = {"enable_time_time64_type": 1}
    rust_client = client_factory(native_codec="rust_strict")
    query = """
        SELECT
            CAST(if(number % 3 = 0, NULL, toInt64(number) - 39) AS Nullable(SimpleAggregateFunction(anyLast, Time64(9)))) AS t9,
            CAST(if(number % 3 = 0, NULL, toInt32(number) - 13) AS Nullable(SimpleAggregateFunction(anyLast, Time))) AS t
        FROM numbers(20)
    """
    expected_t9 = np.array([None if n % 3 == 0 else n - 39 for n in range(20)], dtype="timedelta64[s]").astype("timedelta64[ns]")
    expected_t = np.array([None if n % 3 == 0 else n - 13 for n in range(20)], dtype="timedelta64[s]")
    result = call(rust_client.query_np, query, settings=settings)
    assert result.dtype == np.dtype([("t9", "timedelta64[ns]"), ("t", "timedelta64[s]")])
    np.testing.assert_array_equal(result["t9"], expected_t9)
    np.testing.assert_array_equal(result["t"], expected_t)
    for extended in (False, True):
        frame = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
        python_frame = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
        pd.testing.assert_series_equal(frame["t9"], python_frame["t9"])
        np.testing.assert_array_equal(frame["t"].to_numpy(), expected_t)
        frame.iloc[0, 0] = pd.Timedelta(13, "ns")


def test_rust_codec_dt64_unsupported_precision_parity(client_factory, call):
    pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = "SELECT toDateTime64(number, 1) AS c FROM numbers(3)"
    with pytest.raises(ProgrammingError):
        call(rust_client.query_df, query)
    with pytest.raises(ProgrammingError):
        call(python_client.query_df, query)


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("block_size", [1, 79])
def test_rust_codec_nullable_datetime64_nanoseconds(client_factory, call, consume_stream, extended, block_size):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    expressions = []
    expected = {}
    ticks = [None if number % 3 == 0 else (number - 7) * 1000000000 + 123456789 for number in range(13)]
    wrappers = [
        "Nullable({})",
        "SimpleAggregateFunction(anyLast, Nullable({}))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, Nullable({})))",
        "SimpleAggregateFunction(anyLast, Nullable(SimpleAggregateFunction(anyLast, {})))",
    ]
    for timezone_name in ["UTC", "America/New_York"]:
        values = pd.DatetimeIndex(np.array(ticks, dtype="datetime64[ns]"))
        if timezone_name != "UTC":
            values = values.tz_localize("UTC").tz_convert(ZoneInfo(timezone_name))
        for wrapper in wrappers:
            name = f"c{len(expressions)}"
            declared = wrapper.format(f"DateTime64(9, '{timezone_name}')")
            expressions.append(
                f"CAST(if(number % 3 = 0, NULL, fromUnixTimestamp64Nano((toInt64(number) - 7) * 1000000000 + 123456789, "
                f"'{timezone_name}')) AS {declared}) AS {name}"
            )
            expected[name] = values
    query = f"SELECT {', '.join(expressions)} FROM numbers(13)"
    kwargs = {"settings": {"max_block_size": block_size}, "use_extended_dtypes": extended}
    expected_frame = pd.DataFrame(expected)
    frame = call(rust_client.query_df, query, **kwargs)
    python_frame = call(python_client.query_df, query, **kwargs)
    for index, name in enumerate(frame):
        object_blocks = block_size == 1 and (not extended or index % len(wrappers) >= 2)
        assert frame[name].dtype == (np.dtype(object) if object_blocks else expected_frame[name].dtype)
        pd.testing.assert_index_equal(pd.DatetimeIndex(frame[name]), pd.DatetimeIndex(expected_frame[name]))
        pd.testing.assert_index_equal(pd.DatetimeIndex(python_frame[name]), pd.DatetimeIndex(expected_frame[name]))
        if object_blocks:
            for tick, value in zip(ticks, frame[name]):
                if tick is not None:
                    assert isinstance(value, pd.Timestamp)
                    assert value.value == tick
                    assert value.tzinfo == (None if index < len(wrappers) else ZoneInfo("America/New_York"))
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, **kwargs), frames.append)
    assert len(frames) > 1 if block_size == 1 else len(frames) == 1
    if block_size == 1:
        # pandas 2 concat ignores the dtype of all-NA pieces, so compare each piece with its buffered rows.
        offset = 0
        for piece in frames:
            rows = frame.iloc[offset : offset + len(piece)]
            for name in frame:
                pd.testing.assert_index_equal(
                    pd.DatetimeIndex(piece[name]).as_unit("ns"), pd.DatetimeIndex(rows[name]).as_unit("ns"), check_names=False
                )
            offset += len(piece)
        assert offset == len(frame)
    else:
        pd.testing.assert_frame_equal(frames[0], frame)
    for output in [frame, *frames]:
        for index in range(len(output.columns)):
            value = expected_frame.iloc[1, index]
            if output.iloc[:, index].dtype == np.dtype("datetime64[ns]") and value.tzinfo is not None:
                value = value.tz_convert("UTC").tz_localize(None)
            output.iloc[0, index] = value


@pytest.mark.parametrize("scale", [1, 8])
@pytest.mark.parametrize(
    "wrapper",
    [
        "Nullable({})",
        "SimpleAggregateFunction(anyLast, Nullable({}))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, Nullable({})))",
        "SimpleAggregateFunction(anyLast, Nullable(SimpleAggregateFunction(anyLast, {})))",
    ],
)
def test_rust_codec_nullable_datetime64_unsupported_precision(client_factory, call, scale, wrapper):
    pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    declared = wrapper.format(f"DateTime64({scale})")
    query = f"SELECT CAST(if(number = 1, NULL, toDateTime64(number, {scale})) AS {declared}) AS c FROM numbers(3)"
    for codec in ["python", "rust_strict"]:
        client = client_factory(native_codec=codec)
        for method in [client.query_np, client.query_df]:
            with pytest.raises(ProgrammingError, match="Cannot use .* as a numpy or Pandas datatype"):
                call(method, query)


def test_rust_codec_nullable_datetime64_timezone_range(client_factory, call, consume_stream):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    query = """
        SELECT CAST(if(number = 1, NULL, fromUnixTimestamp64Nano(9223360000000000000, 'Asia/Kathmandu'))
                    AS Nullable(DateTime64(9, 'Asia/Kathmandu'))) AS c0
        FROM numbers(2)
    """
    expected_value = datetime(2262, 4, 12, 2, 11, 40, tzinfo=ZoneInfo("Asia/Kathmandu"))
    expected = pd.DataFrame({"c0": [expected_value, None]})
    frame = call(rust_client.query_df, query, use_extended_dtypes=False)
    pd.testing.assert_frame_equal(frame, expected)
    assert frame.c0.iloc[0] == expected_value
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, use_extended_dtypes=False), frames.append)
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), expected)
    for output in [frame, *frames]:
        output.iloc[0, 0] = expected_value


@pytest.mark.parametrize("block_size", [1, 79])
@pytest.mark.parametrize("nulls", ["none", "some", "all"])
def test_rust_codec_nullable_datetime64_numpy_nanoseconds(client_factory, call, consume_stream, block_size, nulls):
    np = pytest.importorskip("numpy")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    wrappers = [
        "Nullable({})",
        "SimpleAggregateFunction(anyLast, Nullable({}))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, Nullable({})))",
        "SimpleAggregateFunction(anyLast, Nullable(SimpleAggregateFunction(anyLast, {})))",
    ]
    expressions = []
    for timezone_name in ["UTC", "America/New_York"]:
        for wrapper in wrappers:
            declared = wrapper.format(f"DateTime64(9, '{timezone_name}')")
            value = f"fromUnixTimestamp64Nano((toInt64(number) - 7) * 1000000000 + 123456789, '{timezone_name}')"
            if nulls == "all":
                value = "NULL"
            elif nulls == "some":
                value = f"if(number % 3 = 0, NULL, {value})"
            expressions.append(f"CAST({value} AS {declared}) AS c{len(expressions)}")
    query = f"SELECT {', '.join(expressions)} FROM numbers(13)"
    kwargs = {"settings": {"max_block_size": block_size}}
    output = call(rust_client.query_np, query, **kwargs)
    python_output = call(python_client.query_np, query, **kwargs)
    assert output.shape == (13, len(expressions))
    assert output.dtype == np.dtype(object)
    np.testing.assert_array_equal(output, python_output)
    for number, row in enumerate(output):
        for value in row:
            if nulls == "all" or nulls == "some" and number % 3 == 0:
                assert value is None
            else:
                assert type(value) is np.datetime64
                assert value.dtype == np.dtype("datetime64[ns]")
                assert value.astype("int64") == (number - 7) * 1000000000 + 123456789
    pieces = []
    consume_stream(call(rust_client.query_np_stream, query, **kwargs), pieces.append)
    assert len(pieces) > 1 if block_size == 1 else len(pieces) == 1
    np.testing.assert_array_equal(np.concatenate(pieces), output)
    for block in [output, *pieces]:
        assert block.flags.writeable
        block[0, 0] = np.datetime64(13, "ns")


def test_rust_codec_uuid_df_parity(client_factory, call):
    pd = pytest.importorskip("pandas")
    python_client = client_factory(native_codec="python")
    query = "SELECT toUUID(concat(leftPad(lower(hex(number)), 8, '0'), '-1122-3344-5566-778899aabbcc')) AS u FROM numbers(3)"
    python_df = call(python_client.query_df, query)
    for codec in ("rust", "rust_strict"):
        client = client_factory(native_codec=codec)
        pd.testing.assert_frame_equal(call(client.query_df, query), python_df)


@pytest.mark.parametrize(
    "client_mode",
    ["sync", pytest.param("async", marks=pytest.mark.http_only("Rust read-ahead thread for async HTTP"))],
    indirect=True,
)
def test_rust_codec_abandoned_stream_no_read_ahead_thread(client_factory, call, client_mode):
    gc_was_enabled = gc.isenabled()
    gc.disable()
    read_source_ref = None
    try:
        rust_client = client_factory(native_codec="rust_strict")
        # The result must exceed the read-ahead queue capacity so the producer thread is still blocked at
        # abandonment. A small result the producer fully buffers would exit on its own and hide a close() leak.
        stream = call(rust_client.query_column_block_stream, "SELECT number FROM numbers(20000000)")
        read_source = stream.source.source
        read_source_ref = weakref.ref(read_source)

        def start_read_ahead(stream_context):
            # Decode until the second transport chunk starts the producer, then abandon the active stream.
            while stream_context.source.source._thread is None:
                next(stream_context.gen)

        if client_mode == "sync":
            start_read_ahead(stream)
        else:
            call(asyncio.to_thread, start_read_ahead, stream)
        thread = read_source._thread
        assert thread is not None
        del read_source

        if client_mode == "sync":
            with pytest.raises(ProgrammingError, match="Stream should be used within a context"):
                next(stream)
        else:

            async def abandon(stream_context):
                with pytest.raises(ProgrammingError, match="Stream should be used within a context"):
                    await stream_context.__anext__()

            call(abandon, stream)

        del stream
        if client_mode == "sync":
            thread.join(timeout=2.0)
        else:

            async def wait_for_cleanup():
                # Let the transport's event loop run while the producer and source finalize.
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and (thread.is_alive() or read_source_ref() is not None):
                    await asyncio.sleep(0.05)

            call(wait_for_cleanup)

        assert thread.is_alive() is False
        assert read_source_ref() is None
    finally:
        if read_source_ref is not None:
            leaked_source = read_source_ref()
            if leaked_source is not None:
                leaked_source.close()
        if gc_was_enabled:
            gc.enable()


def _insert_df_roundtrip(client, python_client, call, table, schema, df):
    call(client.command, f"DROP TABLE IF EXISTS {table}")
    call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
    call(client.insert_df, table, df)
    return call(python_client.query_df, f"SELECT * FROM {table} ORDER BY id")


def test_rust_codec_insert_df_parity(client_factory, call, client_mode):
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = "id UInt32, i Int64, f Float64, b Bool, s String, dt DateTime"
    # Exercises _convert_pandas shapes: int list, float to_numpy array, np.bool_ array, string object array,
    # and the datetime "int" tick list injected post-init.
    df = pd.DataFrame(
        {
            "id": pd.Series([0, 1, 2], dtype="uint32"),
            "i": pd.Series([13, 79, -5], dtype="int64"),
            "f": pd.Series([1.5, 2.5, 3.5], dtype="float64"),
            "b": pd.Series([True, False, True], dtype="bool"),
            "s": pd.Series(["user_1", "user_2", "user_3"]),
            "dt": pd.to_datetime(["2020-01-01 00:00:13", "2021-06-15 12:00:00", "2022-12-31 23:59:59"]),
        }
    )
    rust_table = f"rc_ins_basic_rust_{client_mode}"
    py_table = f"rc_ins_basic_py_{client_mode}"
    try:
        rust_back = _insert_df_roundtrip(rust_client, python_client, call, rust_table, schema, df)
        python_back = _insert_df_roundtrip(python_client, python_client, call, py_table, schema, df)
        pd.testing.assert_frame_equal(rust_back, python_back)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_insert_df_nullable_parity(client_factory, call, client_mode):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = "id UInt32, ni Nullable(Int64), nf Nullable(Float64), ns Nullable(String), ndt Nullable(DateTime)"
    # Exercises nullable object arrays, NaN->None float lists, and NaT->None datetime tick lists.
    df = pd.DataFrame(
        {
            "id": pd.Series([0, 1, 2], dtype="uint32"),
            "ni": pd.array([13, None, 79], dtype="Int64"),
            "nf": pd.Series([1.5, np.nan, 3.5]),
            "ns": pd.Series(["user_1", None, "user_2"]),
            "ndt": pd.to_datetime(["2020-01-01 00:00:13", None, "2022-12-31 23:59:59"]),
        }
    )
    rust_table = f"rc_ins_nul_rust_{client_mode}"
    py_table = f"rc_ins_nul_py_{client_mode}"
    try:
        rust_back = _insert_df_roundtrip(rust_client, python_client, call, rust_table, schema, df)
        python_back = _insert_df_roundtrip(python_client, python_client, call, py_table, schema, df)
        pd.testing.assert_frame_equal(rust_back, python_back)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_extended_time64_insert_df(client_factory, call, client_mode):
    pd = pytest.importorskip("pandas")
    client = client_factory(native_codec="rust_strict", settings={"enable_time_time64_type": 1})
    table = f"rc_time64_extended_{client_mode}"
    frame = pd.DataFrame(
        {
            "id": [1, 2],
            "value": pd.to_timedelta(["00:00:05.12", "-00:00:07.89"]),
            "nullable": pd.to_timedelta([None, "00:00:01.5"]),
        }
    )
    try:
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} (id UInt8, value Time64(2), nullable Nullable(Time64(2))) ENGINE Memory")
        call(client.insert_df, table, frame)

        assert call(client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == [
            (1, timedelta(seconds=5, milliseconds=120), None),
            (2, timedelta(seconds=-8, milliseconds=110), timedelta(seconds=1, milliseconds=500)),
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("native_codec", ["python", "rust_strict"])
def test_native_codec_insert_df_enum_nan(client_factory, call, client_mode, native_codec):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    client = client_factory(native_codec=native_codec)
    table = f"rc_ins_enum_nan_{native_codec}_{client_mode}"
    df = pd.DataFrame({"id": [0, 1, 2], "e": [1, np.nan, 2]})

    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            client.command,
            f"CREATE TABLE {table} (id UInt8, e Enum8('missing' = 0, 'one' = 1, 'two' = 2)) ENGINE Memory",
        )
        call(client.insert_df, table, df)
        assert call(client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == [
            (0, "one"),
            (1, "missing"),
            (2, "two"),
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("native_codec", ["python", "rust_strict"])
def test_native_codec_insert_df_enum_int_dtype(client_factory, call, client_mode, native_codec):
    pd = pytest.importorskip("pandas")
    client = client_factory(native_codec=native_codec)
    table = f"fixa_ins_enum_int_{native_codec}_{client_mode}"
    df = pd.DataFrame({"id": [0, 1, 2], "e": pd.Series([1, 2, 1], dtype="int64")})

    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            client.command,
            f"CREATE TABLE {table} (id UInt8, e Enum8('missing' = 0, 'one' = 1, 'two' = 2)) ENGINE Memory",
        )
        call(client.insert_df, table, df)
        assert call(client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == [
            (0, "one"),
            (1, "two"),
            (2, "one"),
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_integer_coercion_matrix(client_factory, call, client_mode):
    client = client_factory(native_codec="rust_strict")
    table = f"rc_ins_integer_coercion_{client_mode}"
    schema = (
        "id UInt8, scalar Int32, nullable Nullable(Int32), array Array(Int32), "
        "tuple Tuple(Int32, Int32), array_tuple Array(Tuple(Int32, Int32))"
    )
    rows = [
        [0, 13.0, None, [13.0, Decimal("79.000")], (13.0, Decimal("79.000")), [(13.0, Decimal("79.000"))]],
        [1, Decimal("-13.000"), 79.0, [], (Decimal("-13.000"), 79.0), []],
    ]
    expected = [
        (0, 13, None, [13, 79], (13, 79), [(13, 79)]),
        (1, -13, 79, [], (-13, 79), []),
    ]

    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE Memory")
        call(
            client.insert,
            table,
            rows,
            column_names=["id", "scalar", "nullable", "array", "tuple", "array_tuple"],
        )
        assert call(client.query, f"SELECT * FROM {table} ORDER BY id").result_rows == expected
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "value,message",
    [
        (13.5, "would lose fractional data; pass an integer value"),
        (Decimal("79.5"), "would lose fractional data; pass an integer value"),
        ("13", "strings are not accepted; pass an int instead"),
    ],
)
def test_rust_codec_integer_coercion_errors(client_factory, call, client_mode, value, message):
    client = client_factory(native_codec="rust_strict")
    table = f"rc_ins_integer_coercion_error_{client_mode}"

    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(client.command, f"CREATE TABLE {table} (v Int32) ENGINE Memory")
        with pytest.raises(DataError, match=message):
            call(client.insert, table, [[value]], column_names=["v"])
        assert call(client.query, f"SELECT count() FROM {table}").result_rows == [(0,)]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_wide_integer_insert_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = (
        "id UInt8, i128 Int128, u128 UInt128, i256 Int256, u256 UInt256, "
        "ni Nullable(Int256), a Array(UInt128), t Tuple(Int128, UInt256), "
        "at Array(Tuple(Int256, UInt128)), m Map(UInt8, Int256)"
    )
    i128_min, i128_max = -(2**127), 2**127 - 1
    u128_max = 2**128 - 1
    i256_min, i256_max = -(2**255), 2**255 - 1
    u256_max = 2**256 - 1
    rows = [
        [0, i128_min, 0, i256_min, 0, None, [], (i128_min, u256_max), [], {}],
        [
            1,
            -1,
            2**127,
            -1,
            2**255,
            i256_max,
            [0, u128_max],
            (-1, 2**255),
            [(i256_min, 0), (-1, u128_max)],
            {1: i256_min, 2: -1},
        ],
        [
            2,
            i128_max,
            u128_max,
            i256_max,
            u256_max,
            i256_min,
            [79],
            (i128_max, 79),
            [(i256_max, 79)],
            {13: i256_max},
        ],
    ]
    names = ["id", "i128", "u128", "i256", "u256", "ni", "a", "t", "at", "m"]
    rust_table = f"rc_ins_wide_rust_{client_mode}"
    py_table = f"rc_ins_wide_py_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=names)
        return call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert roundtrip(rust_client, rust_table) == roundtrip(python_client, py_table)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_wide_integer_string_insert_rejected(client_factory, call, client_mode):
    client = client_factory(native_codec="rust_strict")
    table = f"rc_ins_wide_str_{client_mode}"

    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(client.command, f"CREATE TABLE {table} (v Int256) ENGINE Memory")
        with pytest.raises(DataError, match="strings are not accepted; pass an int instead"):
            call(client.insert, table, [["79"]], column_names=["v"])
        assert call(client.query, f"SELECT count() FROM {table}").result_rows == [(0,)]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_tuple_map_insert_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = (
        "id UInt32, tu Tuple(Int64, String), tn Tuple(a Int64, b Nullable(String)), "
        "ms Map(String, Int64), ma Map(String, Array(Int64)), at Array(Tuple(Int64, String))"
    )
    rows = [
        [0, (1, "x"), {"a": 5, "b": "named"}, {"k1": 1, "k2": 2}, {"m": [1, 2]}, [(1, "a"), (2, "b")]],
        [1, (2, "y"), {"a": 6}, {}, {"n": []}, []],
        [2, (3, "z"), {"a": 7, "b": None}, {"k": -1}, {"p": [3]}, [(3, "c")]],
    ]
    names = ["id", "tu", "tn", "ms", "ma", "at"]
    rust_table = f"rc_ins_nested_rust_{client_mode}"
    py_table = f"rc_ins_nested_py_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=names)
        return call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert roundtrip(rust_client, rust_table) == roundtrip(python_client, py_table)
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_nullable_tuple_insert(client_factory, call, client_mode):
    # The python codec cannot insert Nullable(Tuple) at all, so the rust path is
    # the reference. Requires the true type name to reach the encoder because
    # Tuple.insert_name drops the Nullable wrapper.
    client = client_factory(native_codec="rust_strict")
    settings = nullable_tuple_settings(client)
    table = f"rc_ins_ntup_{client_mode}"
    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            client.command,
            f"CREATE TABLE {table} (id UInt32, t Nullable(Tuple(a Int64, b String))) ENGINE Memory",
            settings=settings,
        )
        call(client.insert, table, [[0, (1, "x")], [1, None], [2, (3, "z")]], column_names=["id", "t"])
        result = call(client.query, f"SELECT * FROM {table} ORDER BY id")
        assert result.result_rows == [(0, {"a": 1, "b": "x"}), (1, None), (2, {"a": 3, "b": "z"})]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_geo_insert_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = "id UInt32, pt Point, rg Ring, ls LineString, pg Polygon, mls MultiLineString, mpg MultiPolygon"
    rows = [
        [
            0,
            (3.55, 3.55),
            [(5.522, 58.472), (3.55, 3.55)],
            [(1.0, 2.0), (3.0, 4.0)],
            [[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]],
            [[(0.0, 0.0), (1.0, 1.0)], [(2.0, 2.0), (3.0, 3.0)]],
            [[[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)]]],
        ],
        [1, (4.55, 4.55), [(4.55, 4.55)], [(7.0, 8.0)], [[(2.0, 2.0)]], [[(9.0, 9.0)]], [[[(5.0, 5.0)]]]],
    ]
    names = ["id", "pt", "rg", "ls", "pg", "mls", "mpg"]
    rust_table = f"rc_ins_geo_rust_{client_mode}"
    py_table = f"rc_ins_geo_py_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=names)
        return call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert roundtrip(rust_client, rust_table) == roundtrip(python_client, py_table) == [tuple(r) for r in rows]
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_multi_point_round_trip_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    if not supports_multi_point(python_client, call):
        pytest.skip(f"MultiPoint is not supported by server {python_client.server_version}")

    schema = (
        "id UInt8, mp MultiPoint, a Array(MultiPoint), t Tuple(MultiPoint, UInt8), "
        "at Array(Tuple(MultiPoint, UInt8)), m Map(String, MultiPoint)"
    )
    rows = [
        [
            0,
            [(13.0, 23.0), (14.0, 24.0)],
            [[(31.0, 41.0)], []],
            ([(51.0, 61.0)], 7),
            [([(71.0, 81.0)], 13)],
            {"value": [(91.0, 101.0)]},
        ],
        [1, [], [], ([], 79), [], {}],
    ]
    expected = [tuple(row) for row in rows]
    rust_table = f"rc_multi_point_rust_{client_mode}"
    python_table = f"rc_multi_point_python_{client_mode}"

    def create_insert_query(write_client, read_client, table):
        call(write_client.command, f"DROP TABLE IF EXISTS {table}")
        call(write_client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(write_client.insert, table, rows, column_names=["id", "mp", "a", "t", "at", "m"])
        return call(read_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert create_insert_query(rust_client, python_client, rust_table) == expected
        assert create_insert_query(python_client, rust_client, python_table) == expected
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


def test_rust_codec_geometry_round_trip_parity(client_factory, call, client_mode):
    probe = client_factory(native_codec="python")
    try:
        resolved_type = call(probe.command, "SELECT toTypeName(defaultValueOfTypeName('Geometry'))")
    except DatabaseError as ex:
        if ex.name != "UNKNOWN_TYPE":
            raise
        pytest.skip(f"Geometry is not supported by server {probe.server_version}")
    if resolved_type != "Geometry":
        pytest.skip(f"Geometry is not supported by server {probe.server_version}")

    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    rust_table = f"rc_geometry_rust_{client_mode}"
    python_table = f"rc_geometry_python_{client_mode}"
    has_multi_point = supports_multi_point(python_client, call)
    tagged = [
        typed_variant([(13.0, 23.0), (14.0, 24.0)], "LineString"),
        typed_variant([[(31.0, 41.0), (32.0, 42.0)]], "MultiLineString"),
        typed_variant([[[(51.0, 61.0)]]], "MultiPolygon"),
        typed_variant((71.0, 81.0), "Point"),
        typed_variant([[(91.0, 101.0), (92.0, 102.0)]], "Polygon"),
        typed_variant([(111.0, 121.0)], "Ring"),
    ]
    if has_multi_point:
        tagged.append(typed_variant([(131.0, 141.0), (132.0, 142.0)], "MultiPoint"))
    tagged.append(None)
    rows = [[index, value] for index, value in enumerate(tagged)]
    expected = [(index, value.value if value is not None else None) for index, value in enumerate(tagged)]
    expanded_geometry = (
        "Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon, Ring)"
        if has_multi_point
        else "Variant(LineString, MultiLineString, MultiPolygon, Point, Polygon, Ring)"
    )
    expected_variant_types = [
        ("LineString",),
        ("MultiLineString",),
        ("MultiPolygon",),
        ("Point",),
        ("Polygon",),
        ("Ring",),
    ]
    if has_multi_point:
        expected_variant_types.append(("MultiPoint",))
    expected_variant_types.append(("None",))

    def create_and_insert(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} (id UInt8, g Geometry) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=["id", "g"])

    try:
        create_and_insert(rust_client, rust_table)
        assert call(rust_client.query, f"SELECT * FROM {rust_table} ORDER BY id").result_rows == expected
        assert call(python_client.query, f"SELECT * FROM {rust_table} ORDER BY id").result_rows == expected
        assert call(rust_client.query, f"SELECT variantType(g) FROM {rust_table} ORDER BY id").result_rows == expected_variant_types
        expanded_result = call(
            rust_client.query,
            f"SELECT CAST(g, '{expanded_geometry}') FROM {rust_table} ORDER BY id",
            settings={"allow_suspicious_variant_types": 1},
        )
        assert expanded_result.column_types[0].name == expanded_geometry
        assert expanded_result.result_rows == [(value,) for _, value in expected]

        create_and_insert(python_client, python_table)
        assert call(python_client.query, f"SELECT * FROM {python_table} ORDER BY id").result_rows == expected
        assert call(rust_client.query, f"SELECT * FROM {python_table} ORDER BY id").result_rows == expected
        assert call(python_client.query, f"SELECT variantType(g) FROM {python_table} ORDER BY id").result_rows == expected_variant_types
    finally:
        call(rust_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {python_table}")


def test_rust_codec_nested_insert_parity(client_factory, call, client_mode):
    # A single Nested(...) typed column only appears with flatten_nested=0; the
    # default splits it into sibling Array columns. Nested reads as a list of
    # dicts keyed by the field names in both codecs.
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = "id UInt32, n Nested(sku String, qty UInt32)"
    rows = [
        [0, []],
        [1, [{"sku": "sku_1", "qty": 5}, {"sku": "sku_2", "qty": 77}]],
        [2, [{"sku": "sku_3", "qty": 13}]],
    ]
    expected = [
        (0, []),
        (1, [{"sku": "sku_1", "qty": 5}, {"sku": "sku_2", "qty": 77}]),
        (2, [{"sku": "sku_3", "qty": 13}]),
    ]
    rust_table = f"rc_ins_nested_col_rust_{client_mode}"
    py_table = f"rc_ins_nested_col_py_{client_mode}"

    def roundtrip(client, read_client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id", settings={"flatten_nested": 0})
        call(client.insert, table, rows, column_names=["id", "n"])
        return call(read_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        # rust->rust exercises encode and decode end to end; python->python is the reference.
        assert roundtrip(rust_client, rust_client, rust_table) == expected
        assert roundtrip(python_client, python_client, py_table) == expected
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_simple_agg_insert_parity(client_factory, call, client_mode):
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    schema = (
        "id UInt32, s SimpleAggregateFunction(anyLast, String), "
        "lc SimpleAggregateFunction(anyLast, LowCardinality(String)), "
        "n SimpleAggregateFunction(sum, UInt64), f SimpleAggregateFunction(max, Float64), "
        "arr SimpleAggregateFunction(groupArrayArray, Array(UInt64))"
    )
    rows = [
        [0, "first", "lc_1", 100, 3.5, [1, 2, 3]],
        [1, "second", "lc_2", 79, -1.5, []],
    ]
    names = ["id", "s", "lc", "n", "f", "arr"]
    rust_table = f"rc_ins_saf_rust_{client_mode}"
    py_table = f"rc_ins_saf_py_{client_mode}"

    def roundtrip(client, table):
        call(client.command, f"DROP TABLE IF EXISTS {table}")
        call(client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
        call(client.insert, table, rows, column_names=names)
        return call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows

    try:
        assert roundtrip(rust_client, rust_table) == roundtrip(python_client, py_table) == [tuple(r) for r in rows]
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {rust_table}")
        call(python_client.command, f"DROP TABLE IF EXISTS {py_table}")


def test_rust_codec_aggregate_function_insert(client_factory, call, client_mode):
    client = client_factory(native_codec="rust_strict")
    table = f"rc_ins_aggregate_function_{client_mode}"
    rows = [
        [0, b"\x00", (13).to_bytes(8, "little"), b"\x00"],
        [
            1,
            b"\x0d",
            (79).to_bytes(8, "little"),
            b"\x01" + (-13).to_bytes(8, "little", signed=True),
        ],
        [
            2,
            b"\x80\x01",
            (258).to_bytes(8, "little"),
            b"\x80" + (79).to_bytes(8, "little"),
        ],
    ]
    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            client.command,
            f"CREATE TABLE {table} ("
            "id UInt8, count_state AggregateFunction(count), "
            "sum_state AggregateFunction(sum, UInt64), "
            "nullable_sum_state AggregateFunction(sum, Nullable(Int32))) ENGINE Memory",
        )
        call(
            client.insert,
            table,
            rows,
            column_names=["id", "count_state", "sum_state", "nullable_sum_state"],
        )
        result = call(
            client.query,
            f"SELECT id, finalizeAggregation(count_state), finalizeAggregation(sum_state), "
            f"finalizeAggregation(nullable_sum_state) FROM {table} ORDER BY id",
        )
        assert result.result_rows == [
            (0, 0, 13, None),
            (1, 13, 79, -13),
            (2, 128, 258, 79),
        ]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_aggregate_function_insert_failure(client_factory, call, client_mode):
    client = client_factory(native_codec="rust_strict")
    table = f"rc_ins_aggregate_function_bad_{client_mode}"
    call(client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            client.command,
            f"CREATE TABLE {table} (s AggregateFunction(sum, UInt64)) ENGINE Memory",
        )
        with pytest.raises(DataError, match="not exactly one valid serialized"):
            call(client.insert, table, [[b"\x00" * 7]], column_names=["s"])
        assert call(client.query, f"SELECT count() FROM {table}").result_rows == [(0,)]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("mode", [True, "scrub", False])
def test_rust_codec_stream_error_show_clickhouse_errors_modes(client_factory, call, consume_stream, mode):
    client = client_factory(native_codec="rust_strict", show_clickhouse_errors=mode)
    with pytest.raises(StreamFailureError) as excinfo:
        stream = call(
            client.query_rows_stream,
            "SELECT sleepEachRow(0.01), throwIf(number = 100) FROM numbers(200)",
            settings={"max_block_size": 1, "wait_end_of_query": 0},
        )
        consume_stream(stream)
    error_msg = str(excinfo.value)
    if mode is False:
        assert error_msg == "The ClickHouse server returned an error"
        return
    if isinstance(client, (TcpClient, TcpAsyncClient)):
        assert excinfo.value.name is None
        assert "Code: 395" in error_msg
    else:
        assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in error_msg
    if mode == "scrub":
        assert "version" not in error_msg.lower()
        assert client.uri not in error_msg


@pytest.mark.parametrize("codec", ["rust", "rust_strict"])
def test_rust_codec_sqlalchemy_dialect_metadata(test_config, codec):
    sqlalchemy = pytest.importorskip("sqlalchemy")
    from sqlalchemy import inspect, text

    table = f"rust_sqla_meta_{codec}"
    conn_str = (
        f"clickhousedb://{test_config.username}:{test_config.password}@{test_config.host}:{test_config.port}/{test_config.test_database}"
    )
    engine = sqlalchemy.create_engine(conn_str, connect_args={"native_codec": codec})
    try:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS {table}"))
            try:
                conn.execute(text(f"CREATE TABLE {table} (id UInt32, name String) ENGINE MergeTree ORDER BY id"))
                conn.execute(text(f"INSERT INTO {table} VALUES (13, 'user_1'), (79, 'user_2')"))
                inspector = inspect(conn)
                assert table in inspector.get_table_names()
                assert [column["name"] for column in inspector.get_columns(table)] == ["id", "name"]
                assert conn.execute(text(f"SELECT name FROM {table} ORDER BY id")).scalars().all() == ["user_1", "user_2"]
                # The private option key cannot be spoofed with a public boolean to bypass strict mode.
                stmt = text(f"SELECT name FROM {table}").execution_options(query_formats={"String": "bytes"}, ch_internal_query=True)
                if codec == "rust_strict":
                    with pytest.raises(sqlalchemy.exc.NotSupportedError, match="query_formats") as excinfo:
                        conn.execute(stmt)
                    assert isinstance(excinfo.value.orig, NotSupportedError)
                else:
                    assert conn.execute(stmt).scalars().first() == b"user_1"
            finally:
                conn.execute(text(f"DROP TABLE IF EXISTS {table}"))
    finally:
        engine.dispose()


@pytest.mark.parametrize("family", ["array", "dictionary"])
@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("block_size", [7, 79])
def test_rust_codec_buffer_container_time_results(
    client_factory, call, consume_stream, test_config, monkeypatch, family, extended, block_size
):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")
    python_client = client_factory(native_codec="python")
    if not python_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")
    rust_client = client_factory(native_codec="rust_strict")
    settings = {"enable_time_time64_type": 1, "max_block_size": block_size}
    if family == "array":
        expressions = ["arrayMap(x -> CAST(toInt32(x) - 13 AS Time), range(number % 4)) AS t"]
        expressions.extend(
            f"arrayMap(x -> CAST(toInt64(x) - 13 AS Time64({scale})), range(number % 4)) AS t{scale}" for scale in (0, 3, 6, 9)
        )
        expressions.append(
            "[CAST([], 'Array(Nullable(Time64(9)))'), "
            "arrayMap(x -> CAST(if(x % 2 = 0, NULL, toInt64(x) - 13) AS Nullable(Time64(9))), range(number % 4))] AS nested"
        )
    else:
        settings["allow_suspicious_low_cardinality_types"] = 1
        expressions = [
            "CAST(toInt32(number % 3) - 1 AS LowCardinality(Time)) AS t",
            "CAST(if(number % 3 = 0, NULL, toInt32(number % 5) - 2) AS LowCardinality(Nullable(Time))) AS nullable",
        ]
    projection = ", ".join(["toInt32(number) AS i", *expressions, "CAST('raw' AS FixedString(3)) AS s"])
    query = f"SELECT {projection} FROM numbers(79)"

    monkeypatch.setattr(rustnumpy.options, "arrow", None)
    rust_np = call(rust_client.query_np, query, settings=settings)
    python_np = call(python_client.query_np, query, settings=settings)
    assert rust_np.shape == python_np.shape == (79,)
    assert rust_np.dtype == python_np.dtype
    np.testing.assert_array_equal(rust_np, python_np)
    arrays = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), arrays.append)
    assert len(arrays) > 1 if block_size == 7 else len(arrays) == 1
    np.testing.assert_array_equal(np.concatenate(arrays), python_np)
    rust_df = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    python_df = call(python_client.query_df, query, settings=settings, use_extended_dtypes=extended)
    if family == "dictionary" and not extended and int(pd.__version__.split(".", 1)[0]) < 3:
        # Rust keeps timedelta64[s] here while the Python codec's object list infers ns on pandas < 3.
        python_df["nullable"] = python_df["nullable"].astype("timedelta64[s]")
    pd.testing.assert_frame_equal(rust_df, python_df)
    frames = []
    consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=extended), frames.append)
    assert len(frames) > 1 if block_size == 7 else len(frames) == 1
    pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), python_df)
    gc.collect()
    for output in [rust_np, *arrays]:
        assert output.flags.writeable
        output[0] = output[-1]
    for frame in [rust_df, *frames]:
        for index in range(len(frame.columns)):
            frame.iat[0, index] = frame.iat[-1, index]
    empty_query = f"SELECT {projection} FROM numbers(0)"
    np.testing.assert_array_equal(
        call(rust_client.query_np, empty_query, settings=settings), call(python_client.query_np, empty_query, settings=settings)
    )
    pd.testing.assert_frame_equal(
        call(rust_client.query_df, empty_query, settings=settings, use_extended_dtypes=extended),
        call(python_client.query_df, empty_query, settings=settings, use_extended_dtypes=extended),
    )


@pytest.mark.parametrize("block_size", [1, 79])
def test_rust_codec_numpy_without_arrow(client_factory, call, consume_stream, monkeypatch, block_size):
    np = pytest.importorskip("numpy")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = (
        "SELECT number AS n, toFloat32(number / 2) AS f, "
        "if(number % 3 = 0, unhex('ff'), toString(number)) AS s, "
        "tuple(toInt32(number), toString(number)) AS t FROM numbers(13)"
    )
    settings = {"max_block_size": block_size}
    monkeypatch.setattr(rustnumpy.options, "arrow", None)
    monkeypatch.setattr(rustnumpy.options, "pd", None)
    expected = call(python_client.query_np, query, settings=settings)
    result = call(rust_client.query_np, query, settings=settings)
    assert result.dtype == expected.dtype
    np.testing.assert_array_equal(result, expected)
    context_result = call(rust_client.query, query, use_numpy=True, settings=settings)
    np.testing.assert_array_equal(context_result.np_result, expected)
    chunks = []
    consume_stream(call(rust_client.query_np_stream, query, settings=settings), chunks.append)
    np.testing.assert_array_equal(np.concatenate(chunks), expected)
    assert len(chunks) > 1 if block_size == 1 else len(chunks) == 1


@pytest.mark.parametrize("storage", ["python", "pyarrow"])
@pytest.mark.parametrize("block_size", [1, 79])
def test_rust_codec_pandas_selected_string_storage(client_factory, call, consume_stream, monkeypatch, storage, block_size):
    pd = pytest.importorskip("pandas")
    if storage == "pyarrow":
        pytest.importorskip("pyarrow")
    else:
        monkeypatch.setattr(rustnumpy.options, "arrow", None)
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    query = (
        "SELECT number AS n, if(number % 3 = 0, unhex('ff'), if(number % 3 = 1, '', '\u00e9')) AS s, "
        "CAST(if(number % 3 = 0, NULL, toString(number)) AS Nullable(String)) AS nullable, "
        "[toInt32(number), toInt32(number) + 1] AS items FROM numbers(13)"
    )
    settings = {"max_block_size": block_size}
    with pd.option_context("mode.string_storage", storage):
        expected = call(python_client.query_df, query, settings=settings, use_extended_dtypes=True)
        result = call(rust_client.query_df, query, settings=settings, use_extended_dtypes=True)
        pd.testing.assert_frame_equal(result, expected)
        assert result["s"].dtype.storage == storage
        assert result["nullable"].dtype.storage == storage
        chunks = []
        consume_stream(call(rust_client.query_df_stream, query, settings=settings, use_extended_dtypes=True), chunks.append)
        pd.testing.assert_frame_equal(pd.concat(chunks, ignore_index=True), expected)
        assert len(chunks) > 1 if block_size == 1 else len(chunks) == 1
        empty = call(rust_client.query_df, query.replace("numbers(13)", "numbers(0)"), use_extended_dtypes=True)
        assert empty.empty


def test_rust_codec_ambient_timezone_parity(client_factory, call, consume_stream, monkeypatch):
    monkeypatch.setattr(tzutil, "local_tz", ZoneInfo("America/New_York"))
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")
    rust_client._apply_server_tz = False
    python_client._apply_server_tz = False

    base_expressions = [
        "toDateTime(ts) AS dt",
        "toDateTime64(ts, 3) AS dt64",
        "toDateTime(n) AS ndt",
        "toDateTime64(n, 9) AS ndt64",
        "[toDateTime(ts)] AS arr",
        "[toDateTime(n), CAST(NULL AS Nullable(DateTime))] AS narr",
        "tuple(toDateTime(ts), toDateTime(ts, 'UTC')) AS tup",
        "toDateTime(ts, 'Europe/Kaliningrad') AS zoned",
    ]
    source = "values('ts UInt32, n Nullable(UInt32)', (1705322096, 1705322096), (1720000079, NULL))"
    base_query = f"SELECT {', '.join(base_expressions)} FROM {source}"
    if python_client.min_version("24.8"):
        dynamic_expressions = [
            *base_expressions,
            "CAST(toDateTime(ts) AS Dynamic) AS dyn",
            "CAST(toDateTime(ts) AS Dynamic(max_types=0)) AS dyn_shared",
        ]
        query = f"SELECT {', '.join(dynamic_expressions)} FROM {source}"
    else:
        query = base_query

    rust_res = call(rust_client.query, query)
    python_res = call(python_client.query, query)
    assert repr(rust_res.result_rows) == repr(python_res.result_rows)
    assert repr([list(col) for col in rust_res.result_columns]) == repr([list(col) for col in python_res.result_columns])
    assert [t.name for t in rust_res.column_types] == [t.name for t in python_res.column_types]

    def row_blocks(client):
        blocks = []
        consume_stream(call(client.query_row_block_stream, query), lambda b: blocks.append(list(b)))
        return blocks

    assert repr(row_blocks(rust_client)) == repr(row_blocks(python_client))

    def col_blocks(client):
        blocks = []
        consume_stream(call(client.query_column_block_stream, query), lambda b: blocks.append([list(col) for col in b]))
        return blocks

    assert repr(col_blocks(rust_client)) == repr(col_blocks(python_client))

    def rows_stream(client):
        rows = []
        consume_stream(call(client.query_rows_stream, query), rows.append)
        return rows

    assert repr(rows_stream(rust_client)) == repr(rows_stream(python_client))

    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    with pytest.raises(NotSupportedError, match="ambient timezone"):
        call(rust_client.query_np, base_query)
    with pytest.raises(NotSupportedError, match="ambient timezone"):
        call(rust_client.query_df, query)

    fallback_client = client_factory(native_codec="rust")
    fallback_client._apply_server_tz = False
    nano_query = "SELECT [fromUnixTimestamp64Nano(toInt64(1705322096000000013))] AS arr, toDateTime(1705322096) AS dt"
    fallback_np = call(fallback_client.query_np, nano_query)
    python_np = call(python_client.query_np, nano_query)
    np.testing.assert_array_equal(fallback_np, python_np)
    assert isinstance(fallback_np[0][0][0], np.datetime64)

    for use_extended_dtypes in (False, True):
        fallback_df = call(fallback_client.query_df, nano_query, use_extended_dtypes=use_extended_dtypes)
        python_df = call(python_client.query_df, nano_query, use_extended_dtypes=use_extended_dtypes)
        pd.testing.assert_frame_equal(fallback_df, python_df)
        cell = fallback_df["arr"].iloc[0][0]
        assert isinstance(cell, pd.Timestamp)
        assert cell.nanosecond == 13
