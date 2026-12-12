from datetime import time, timedelta
from typing import Any

import numpy as np
import pandas as pd
import pytest

from clickhouse_connect.driver.exceptions import DataError, ProgrammingError
from tests.integration_tests.conftest import TestConfig


# Module-level cloud checks
@pytest.fixture(autouse=True, scope="module")
def module_setup_and_checks(test_config: TestConfig):
    """Check prerequisites for Time/Time64 type tests."""
    if test_config.cloud:
        pytest.skip("Time/Time64 types require settings change, but settings are locked in cloud")


class TimeTestData:
    """Centralized test data for time-related tests."""

    TIME_STRINGS = [
        "000:00:05",
        "-000:00:02",
        "001:02:03",
        "000:00:00",
    ]

    TIME_DELTAS = [
        timedelta(seconds=5),
        timedelta(seconds=-2),
        timedelta(hours=1, minutes=2, seconds=3),
        timedelta(seconds=0),
    ]

    TIME_INTS = [5, -2, 3723, 0]

    TIME64_US_STRINGS = [
        "001:02:03.123456",
        "-000:00:05.500000",
        "000:00:00.000001",
    ]

    TIME64_US_DELTAS = [
        timedelta(hours=1, minutes=2, seconds=3, microseconds=123456),
        timedelta(seconds=-5, microseconds=-500000),
        timedelta(microseconds=1),
    ]

    TIME64_US_TICKS = [3723123456, -5500000, 1]

    TIME64_NS_STRINGS = [
        "001:02:03.123456789",
        "-000:00:05.500000000",
        "000:00:00.000000001",
    ]

    TIME64_NS_DELTAS = [
        timedelta(hours=1, minutes=2, seconds=3, microseconds=123456),
        timedelta(seconds=-5, microseconds=-500000),
        timedelta(0),
    ]

    TIME64_NS_TICKS = [3723123456789, -5500000000, 1]


class ClockTimeData:
    """Test data for datetime.time objects."""

    TIME_OBJS = [
        time(0, 0, 5),
        time(1, 2, 3),
        time(23, 59, 59),
        time(0, 0, 0),
    ]

    TIME_DELTAS = [
        timedelta(seconds=5),
        timedelta(hours=1, minutes=2, seconds=3),
        timedelta(hours=23, minutes=59, seconds=59),
        timedelta(0),
    ]

    TIME64_US_OBJS = [
        time(1, 2, 3, 123456),
        time(0, 0, 0, 1),
        time(23, 59, 59, 999999),
    ]

    TIME64_NS_OBJS = [
        time(1, 2, 3, 123456),
        time(0, 0, 0),
        time(23, 59, 59, 123000),
    ]


TABLE_NAME = "temp_time_test"

STANDARD_TIME_TABLE_SCHEMA = [
    "id UInt32",
    "t Time",
    "t_nullable Nullable(Time)",
    "t64_us Time64(6)",
    "t64_us_nullable Nullable(Time64(6))",
    "t64_ns Time64(9)",
    "t64_ns_nullable Nullable(Time64(9))",
]


def create_test_row(row_id: int, time_val: Any) -> list[Any]:
    """Create a test row with the given ID and time value for all columns."""
    return [row_id, time_val, time_val, time_val, time_val, time_val, time_val]


def create_nullable_test_row(row_id: int, **column_values) -> list[Any]:
    """Create a test row with specific values for nullable columns."""
    return [
        row_id,
        column_values.get("t", "00:00:00"),
        column_values.get("t_nullable", None),
        column_values.get("t64_us", "00:00:00.000000"),
        column_values.get("t64_us_nullable", None),
        column_values.get("t64_ns", "00:00:00.000000000"),
        column_values.get("t64_ns_nullable", None),
    ]


def test_time_native_format(param_client, call, table_context):
    """Test Time round-trip with native timedelta format."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, td) for i, td in enumerate(TimeTestData.TIME_DELTAS)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        assert result_values == TimeTestData.TIME_DELTAS


def test_time_string_format(param_client, call, table_context):
    """Test Time round-trip with string format."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, s) for i, s in enumerate(TimeTestData.TIME_STRINGS)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id", query_formats={"Time": "string"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == TimeTestData.TIME_STRINGS


def test_time_int_format(param_client, call, table_context):
    """Test Time round-trip with integer format."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, val) for i, val in enumerate(TimeTestData.TIME_INTS)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id", query_formats={"Time": "int"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == TimeTestData.TIME_INTS


@pytest.mark.parametrize(
    "column,strings,deltas,ticks,type_name",
    [
        (
            "t64_us",
            TimeTestData.TIME64_US_STRINGS,
            TimeTestData.TIME64_US_DELTAS,
            TimeTestData.TIME64_US_TICKS,
            "Time64",
        ),
        (
            "t64_ns",
            TimeTestData.TIME64_NS_STRINGS,
            TimeTestData.TIME64_NS_DELTAS,
            TimeTestData.TIME64_NS_TICKS,
            "Time64",
        ),
    ],
)
def test_time64_all_formats(
    param_client,
    call,
    table_context,
    column: str,
    strings: list[str],
    deltas: list[timedelta],
    ticks: list[int],
    type_name: str,
):
    """Test Time64 round-trip with all supported formats."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = []
        for i, string_val in enumerate(strings):
            row = [i, timedelta(0), None, timedelta(0), None, timedelta(0), None]
            if column == "t64_us":
                row[3] = string_val
            elif column == "t64_ns":
                row[5] = string_val
            rows.append(row)

        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT {column} FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        assert result_values == deltas

        result = call(param_client.query, f"SELECT {column} FROM {TABLE_NAME} ORDER BY id", query_formats={type_name: "string"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == strings

        result = call(param_client.query, f"SELECT {column} FROM {TABLE_NAME} ORDER BY id", query_formats={type_name: "int"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == ticks


def test_nullable_time_columns(param_client, call, table_context):
    """Test that nullable columns handle None values correctly."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [
            create_nullable_test_row(
                0,
                t="01:00:00",
                t_nullable=None,
                t64_us="02:00:00.123000",
                t64_us_nullable=None,
                t64_ns="03:00:00.456000000",
                t64_ns_nullable=None,
            ),
            create_nullable_test_row(
                1,
                t="04:00:00",
                t_nullable="05:00:00",
                t64_us="06:00:00.789000",
                t64_us_nullable="06:00:00.789000",
                t64_ns="07:00:00.123000000",
                t64_ns_nullable="07:00:00.123000000",
            ),
        ]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t_nullable FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        expected = [None, timedelta(hours=5)]
        assert result_values == expected

        result = call(param_client.query, f"SELECT t64_us_nullable FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        expected = [None, timedelta(hours=6, microseconds=789000)]
        assert result_values == expected

        result = call(param_client.query, f"SELECT t64_ns_nullable FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        expected = [None, timedelta(hours=7, microseconds=123000)]
        assert result_values == expected


@pytest.mark.parametrize(
    "invalid_value,rust_match",
    [
        ("1000:00:00", "invalid Time literal"),
        (3600000, "outside logical range"),
    ],
)
def test_time_out_of_range_values(param_client, call, table_context, test_config: TestConfig, invalid_value: Any, rust_match: str):
    """Test that the client rejects out-of-range Time values."""
    expected, match = (DataError, rust_match) if test_config.native_codec != "python" else (ValueError, "out of range")
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(0, invalid_value)]
        with pytest.raises(expected, match=match):
            call(param_client.insert, TABLE_NAME, rows)


@pytest.mark.parametrize(
    "time_val,time64_val",
    [
        ("1:2:3:4", "1:2:3:4"),  # Too many colons
        ("10:70:00", "10:70:00"),  # Invalid minutes
        ("10:00:00.123.456", "10:00:00.123.456"),  # Invalid fractional format
    ],
)
def test_invalid_time_formats(param_client, call, table_context, test_config: TestConfig, time_val: str, time64_val: str):
    """Test that the client rejects invalid time formats."""
    expected = DataError if test_config.native_codec != "python" else ValueError
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_nullable_test_row(0, t=time_val, t64_us=time64_val, t64_ns=time64_val)]
        with pytest.raises(expected):
            call(param_client.insert, TABLE_NAME, rows)


def test_timedelta_input_conversion(param_client, call, table_context):
    """Test conversion of timedelta inputs to internal representation."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        test_deltas = TimeTestData.TIME_DELTAS[:3]
        rows = [create_test_row(i, td) for i, td in enumerate(test_deltas)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        assert result_values == test_deltas
        assert all(isinstance(td, timedelta) for td in result_values)


def test_integer_input_conversion(param_client, call, table_context):
    """Test conversion of integer inputs to internal representation."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        test_ints = TimeTestData.TIME_INTS
        rows = [create_test_row(i, val) for i, val in enumerate(test_ints)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        expected = TimeTestData.TIME_DELTAS
        assert result_values == expected


def test_time_roundtrip_time_format(param_client, call, table_context):
    """Ensure Time columns accept & return datetime.time when format='time'."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, t) for i, t in enumerate(ClockTimeData.TIME_OBJS)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id", query_formats={"Time": "time"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == ClockTimeData.TIME_OBJS


def test_time_default_read_from_time_objects(param_client, call, table_context):
    """Writing time objects + default read still yields timedelta."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, t) for i, t in enumerate(ClockTimeData.TIME_OBJS)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT t FROM {TABLE_NAME} ORDER BY id")
        result_values = [row[0] for row in result.result_rows]
        assert result_values == ClockTimeData.TIME_DELTAS


@pytest.mark.parametrize(
    "column,objects",
    [
        ("t64_us", ClockTimeData.TIME64_US_OBJS),
        ("t64_ns", ClockTimeData.TIME64_NS_OBJS),
    ],
)
def test_time64_time_format(param_client, call, table_context, column: str, objects: list[time]):
    """Validate Time64(6/9) ⇄ datetime.time conversions."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(i, t) for i, t in enumerate(objects)]
        call(param_client.insert, TABLE_NAME, rows)

        result = call(param_client.query, f"SELECT {column} FROM {TABLE_NAME} ORDER BY id", query_formats={"Time64": "time"})
        result_values = [row[0] for row in result.result_rows]
        assert result_values == objects


def test_time_parameter_binding(param_client, call, table_context):
    """Bind time and timedelta parameters through client-side and server-side binding."""
    schema = [
        "id UInt32",
        "t Time",
        "t64 Time64(6)",
        "t64_ns Time64(9)",
        "t_nullable Nullable(Time)",
        "t64_arr Array(Time64(6))",
    ]
    settings = {"enable_time_time64_type": 1}
    with table_context(TABLE_NAME, schema, settings=settings):
        insert = (
            f"INSERT INTO {TABLE_NAME} (id, t, t64, t64_ns, t_nullable, t64_arr) "
            "VALUES (%(id)s, %(t)s, %(t64)s, %(t64_ns)s, %(t_nullable)s, %(arr)s)"
        )
        call(
            param_client.command,
            insert,
            parameters={
                "id": 1,
                "t": time(1, 2, 3),
                "t64": time(1, 2, 3, 250306),
                "t64_ns": pd.Timedelta("13s 500ns"),
                "t_nullable": None,
                "arr": [timedelta(seconds=13, microseconds=79), timedelta(0)],
            },
            settings=settings,
        )
        call(
            param_client.command,
            insert,
            parameters={
                "id": 2,
                "t": timedelta(seconds=-2),
                "t64": timedelta(seconds=-5, microseconds=-500000),
                "t64_ns": timedelta(seconds=-2),
                "t_nullable": timedelta(hours=26, seconds=7),
                "arr": [],
            },
            settings=settings,
        )

        result = call(
            param_client.query,
            f"SELECT t, t64, t_nullable, t64_arr FROM {TABLE_NAME} ORDER BY id",
            settings=settings,
        )
        assert [tuple(row) for row in result.result_rows] == [
            (
                timedelta(hours=1, minutes=2, seconds=3),
                timedelta(hours=1, minutes=2, seconds=3, microseconds=250306),
                None,
                [timedelta(seconds=13, microseconds=79), timedelta(0)],
            ),
            (
                timedelta(seconds=-2),
                timedelta(seconds=-5, microseconds=-500000),
                timedelta(hours=26, seconds=7),
                [],
            ),
        ]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE t = {{t:Time}}",
            parameters={"t": time(1, 2, 3)},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [1]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE t64 = {{t64:Time64(6)}}",
            parameters={"t64": timedelta(seconds=-5, microseconds=-500000)},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [2]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE t64_arr = {{arr:Array(Time64(6))}}",
            parameters={"arr": [timedelta(seconds=13, microseconds=79), timedelta(0)]},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [1]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE t_nullable = {{tn:Nullable(Time)}}",
            parameters={"tn": timedelta(hours=26, seconds=7)},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [2]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE (toString(id), t) = {{tup:Tuple(String, Time)}}",
            parameters={"tup": ("1", time(1, 2, 3))},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [1]

        # Sub-microsecond nanoseconds survive the bind, checked as raw ticks.
        result = call(
            param_client.query,
            f"SELECT t64_ns FROM {TABLE_NAME} ORDER BY id",
            query_formats={"Time64": "int"},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [13_000_000_500, -2_000_000_000]

        result = call(
            param_client.query,
            f"SELECT id FROM {TABLE_NAME} WHERE t64_ns = {{tns:Time64(9)}}",
            parameters={"tns": pd.Timedelta("13s 500ns")},
            settings=settings,
        )
        assert [row[0] for row in result.result_rows] == [1]


def test_negative_value_cannot_be_coerced_to_time(param_client, call, table_context):
    """Database contains -2 s; asking for format='time' should fail."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(0, timedelta(seconds=-2))]
        call(param_client.insert, TABLE_NAME, rows)

        with pytest.raises(ValueError, match="outside valid range"):
            call(param_client.query, f"SELECT t FROM {TABLE_NAME}", query_formats={"Time": "time"})


def test_over_24h_value_cannot_be_coerced_to_time(param_client, call, table_context):
    """30 h is legal for ClickHouse but illegal for datetime.time."""
    with table_context(TABLE_NAME, STANDARD_TIME_TABLE_SCHEMA, settings={"enable_time_time64_type": 1}):
        rows = [create_test_row(0, "030:00:00")]
        call(param_client.insert, TABLE_NAME, rows)

        with pytest.raises(ValueError, match="outside valid range"):
            call(param_client.query, f"SELECT t FROM {TABLE_NAME}", query_formats={"Time": "time"})


EXTENDED_SCALE_TABLE = "temp_time64_extended_scale_test"


@pytest.mark.parametrize("scale", [0, 1, 2, 4, 5, 7, 8])
def test_time64_extended_scales(param_client, call, table_context, scale: int):
    """Round-trip the Time64 scales that have no NumPy time unit."""
    frac_us = 0 if scale == 0 else 100_000 if scale == 1 else 120_000
    pos_us = (3723 * 1_000_000) + frac_us
    neg_us = -(5 * 1_000_000 + frac_us)
    if scale >= 6:
        expected_ticks = [pos_us * 10 ** (scale - 6), neg_us * 10 ** (scale - 6)]
    else:
        divisor = 10 ** (6 - scale)
        expected_ticks = [pos_us // divisor, -(-neg_us // divisor)]
    expected_deltas = [timedelta(microseconds=pos_us), timedelta(microseconds=neg_us)]

    schema = ["id UInt32", f"t Time64({scale})", f"tn Nullable(Time64({scale}))"]
    with table_context(EXTENDED_SCALE_TABLE, schema, settings={"enable_time_time64_type": 1}):
        call(
            param_client.insert,
            EXTENDED_SCALE_TABLE,
            [[0, timedelta(microseconds=pos_us), None], [1, timedelta(microseconds=neg_us), timedelta(microseconds=pos_us)]],
        )
        call(
            param_client.insert,
            EXTENDED_SCALE_TABLE,
            [[2, np.timedelta64(pos_us, "us"), None], [3, np.timedelta64(neg_us, "us"), np.timedelta64(pos_us, "us")]],
        )

        result = call(param_client.query, f"SELECT t, tn FROM {EXTENDED_SCALE_TABLE} ORDER BY id")
        assert [row[0] for row in result.result_rows] == expected_deltas * 2
        assert [row[1] for row in result.result_rows] == [None, expected_deltas[0]] * 2

        result = call(param_client.query, f"SELECT t FROM {EXTENDED_SCALE_TABLE} ORDER BY id", query_formats={"Time64": "int"})
        assert [row[0] for row in result.result_rows] == expected_ticks * 2


def test_time64_extended_scale_insert_df(param_client, call, table_context):
    """DataFrame inserts work for Time64 scales without a NumPy time unit."""
    schema = ["id UInt32", "t Time64(2)", "tn Nullable(Time64(2))"]
    with table_context(EXTENDED_SCALE_TABLE, schema, settings={"enable_time_time64_type": 1}):
        df = pd.DataFrame(
            {
                "id": [1, 2],
                "t": pd.to_timedelta(["00:00:05.12", "-00:00:07.89"]),
                "tn": pd.to_timedelta([None, "00:00:01.5"]),
            }
        )
        call(param_client.insert_df, EXTENDED_SCALE_TABLE, df)

        result = call(param_client.query, f"SELECT t, tn FROM {EXTENDED_SCALE_TABLE} ORDER BY id")
        assert [row[0] for row in result.result_rows] == [
            timedelta(seconds=5, milliseconds=120),
            timedelta(seconds=-8, milliseconds=110),
        ]
        assert [row[1] for row in result.result_rows] == [None, timedelta(seconds=1, milliseconds=500)]


@pytest.mark.parametrize("values", [["00:00:05.12", None], [None, "00:00:05.12"], [None, None]])
def test_time64_nat_into_non_nullable_insert_df_rejected(param_client, call, table_context, test_config: TestConfig, values):
    """NaT aimed at a non-nullable Time64 column reports the NaT rather than emitting a short block."""
    table = "temp_time64_nat_non_nullable_test"
    if test_config.native_codec != "python":
        expected, match = DataError, r"is NaT but Time64\(3\) is not Nullable"
    else:
        expected, match = ValueError, "NaT out of range"
    with table_context(table, ["id UInt32", "t Time64(3)"], settings={"enable_time_time64_type": 1}):
        df = pd.DataFrame({"id": [1, 2], "t": pd.to_timedelta(values)})
        with pytest.raises(expected, match=match):
            call(param_client.insert_df, table, df)


def test_datetime64_unsupported_numpy_scale_insert_df_rejected(param_client, call, table_context):
    """The Time64 insert fallback must not bypass DateTime64 precision checks."""
    table = "temp_datetime64_unsupported_numpy_scale_test"
    with table_context(table, ["ts DateTime64(8, 'UTC')"]):
        df = pd.DataFrame({"ts": [pd.Timestamp("2026-08-21 12:34:56.123456789", tz="UTC")]})
        with pytest.raises(ProgrammingError, match=r"Cannot use DateTime64\(8, 'UTC'\) as a numpy or Pandas datatype"):
            call(param_client.insert_df, table, df)


@pytest.mark.parametrize(
    "read_format, t_lit, t_masked_lit, t_exp, t64_type, t64_lit, t64_exp",
    [
        ("int", "-000:00:13", "-000:00:13", -13, "Time64(2)", "-000:00:13.79", -1379),
        ("string", "-000:00:13", "-000:00:13", "-000:00:13", "Time64(2)", "-000:00:13.79", "-000:00:13.79"),
        ("time", "001:02:03", "-000:00:13", time(1, 2, 3), "Time64(6)", "001:02:03.123456", time(1, 2, 3, 123456)),
    ],
)
def test_time_numpy_and_pandas_formats(
    param_client, call, consume_stream, read_format, t_lit, t_masked_lit, t_exp, t64_type, t64_lit, t64_exp
):
    t_expr = f"CAST('{t_lit}' AS Time)"
    t64_expr = f"CAST('{t64_lit}' AS {t64_type})"
    query = (
        "SELECT tv, tn, [tv, tn] AS ta, tuple(tv, t64n) AS tt, [tuple(t64v, t64n)] AS tat "
        f"FROM (SELECT {t_expr} AS tv, "
        f"if(number = 0, NULL, if(number = 0, CAST('{t_masked_lit}' AS Time), {t_expr})) AS tn, "
        f"{t64_expr} AS t64v, "
        f"if(number = 0, CAST(NULL AS Nullable({t64_type})), {t64_expr}) AS t64n "
        "FROM numbers(2))"
    )
    settings = {"enable_time_time64_type": 1, "max_block_size": 1, "max_threads": 1}
    formats = {"Time*": read_format}

    np_res = call(param_client.query_np, query, query_formats=formats, settings=settings)
    assert np_res[:, 0].tolist() == [t_exp, t_exp]
    assert np_res[:, 1].tolist() == [None, t_exp]
    assert np_res[:, 2].tolist() == [[t_exp, None], [t_exp, t_exp]]
    assert np_res[:, 3].tolist() == [(t_exp, None), (t_exp, t64_exp)]
    assert np_res[:, 4].tolist() == [[(t64_exp, None)], [(t64_exp, t64_exp)]]

    df_res = call(param_client.query_df, query, query_formats=formats, settings=settings)
    assert df_res["tv"].tolist() == [t_exp, t_exp]
    assert df_res.iloc[0]["tn"] is pd.NA and df_res.iloc[1]["tn"] == t_exp
    assert df_res["ta"].tolist() == [[t_exp, pd.NA], [t_exp, t_exp]]
    assert df_res["tt"].tolist() == [(t_exp, pd.NA), (t_exp, t64_exp)]
    assert df_res["tat"].tolist() == [[(t64_exp, pd.NA)], [(t64_exp, t64_exp)]]

    df_blocks = []
    consume_stream(call(param_client.query_df_stream, query, query_formats=formats, settings=settings), df_blocks.append)
    assert len(df_blocks) > 1
    pd.testing.assert_frame_equal(pd.concat(df_blocks, ignore_index=True), df_res)
