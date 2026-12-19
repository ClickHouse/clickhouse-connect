import os
import random
from collections.abc import Callable
from datetime import date, datetime, time, timedelta
from io import StringIO
from uuid import UUID, uuid4

import pytest

from clickhouse_connect.driver import Client
from clickhouse_connect.driver.exceptions import DataError
from clickhouse_connect.driver.options import arrow, np, pd
from tests.helpers import random_query
from tests.integration_tests.conftest import TestConfig
from tests.integration_tests.datasets import null_ds, null_ds_columns, null_ds_types

pytestmark = pytest.mark.skipif(pd is None, reason="Pandas package not installed")


def _dtype_unit(dtype) -> str:
    """Extract the time unit string from a datetime64/timedelta64 dtype, e.g. 'datetime64[s]' -> 's'."""
    s = str(dtype)
    start = s.find("[")
    end = s.find("]")
    if start != -1 and end != -1:
        return s[start + 1 : end]
    return ""


def test_pandas_basic(param_client: Client, call, test_table_engine: str):
    df = call(param_client.query_df, "SELECT * FROM system.tables")
    source_df = df.copy()
    call(param_client.command, "DROP TABLE IF EXISTS test_system_insert_pd")
    call(param_client.command, f"CREATE TABLE test_system_insert_pd as system.tables Engine {test_table_engine} ORDER BY (database, name)")
    call(param_client.insert_df, "test_system_insert_pd", df)
    new_df = call(param_client.query_df, "SELECT * FROM test_system_insert_pd")
    call(param_client.command, "DROP TABLE IF EXISTS test_system_insert_pd")
    assert new_df.columns.all() == df.columns.all()
    assert df.equals(source_df)
    df = call(param_client.query_df, "SELECT * FROM system.tables WHERE engine = 'not_a_thing'")
    assert len(df) == 0
    assert isinstance(df, pd.DataFrame)


def test_pandas_nulls(param_client: Client, call, table_context: Callable):
    df = pd.DataFrame(null_ds, columns=["key", "num", "flt", "str", "dt", "d"])
    source_df = df.copy()
    insert_columns = ["key", "num", "flt", "str", "dt", "day_col"]
    with table_context("test_pandas_nulls_bad", ["key String", "num Int32", "flt Float32", "str String", "dt DateTime", "day_col Date"]):
        with pytest.raises(DataError):
            call(param_client.insert_df, "test_pandas_nulls_bad", df, column_names=insert_columns)

    with table_context(
        "test_pandas_nulls_good",
        [
            "key String",
            "num Nullable(Int32)",
            "flt Nullable(Float32)",
            "str Nullable(String)",
            "dt Nullable(DateTime('America/Denver'))",
            "day_col Nullable(Date)",
        ],
    ):
        call(param_client.insert_df, "test_pandas_nulls_good", df, column_names=insert_columns)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_nulls_good")
        assert result_df.iloc[0]["num"] == 1000
        assert pd.isna(result_df.iloc[2]["num"])
        assert result_df.iloc[1]["day_col"] == pd.Timestamp(year=1976, month=5, day=5)
        assert pd.isna(result_df.iloc[0]["day_col"])
        assert pd.isna(result_df.iloc[1]["dt"])
        assert pd.isna(result_df.iloc[2]["flt"])
        assert pd.isna(result_df.iloc[2]["num"])
        assert pd.isnull(result_df.iloc[3]["flt"])
        assert result_df["num"].dtype.name == "Int32"
        if param_client.protocol_version:
            assert isinstance(result_df["dt"].dtype, pd.core.dtypes.dtypes.DatetimeTZDtype)
        assert result_df.iloc[2]["str"] == "value3"
        assert df.equals(source_df)


def test_pandas_all_null_float(param_client: Client, call):
    df = call(param_client.query_df, "SELECT number, cast(NULL, 'Nullable(Float64)') as flt FROM numbers(500)")
    assert df["flt"].dtype.name == "float64"


@pytest.mark.parametrize("use_extended_dtypes", [False, True])
@pytest.mark.parametrize("use_none", [False, True])
def test_pandas_block_concat(param_client, call, use_extended_dtypes, use_none):
    query = """
        SELECT
            toUInt16(number + 13) AS uint_value,
            if(number % 2 = 0, NULL, toUInt64(number + 79)) AS nullable_uint,
            concat('user_', toString(number)) AS string_value,
            if(number % 2 = 0, NULL, concat('user_', toString(number))) AS nullable_string,
            toBool(number % 2) AS bool_value,
            if(number < 4, NULL, toBool(number % 2)) AS nullable_bool,
            toDateTime(1700000000 + number, 'Asia/Tokyo') AS datetime_value,
            if(number % 2 = 0, NULL, toDateTime64(1700000000 + number, 3)) AS nullable_datetime
        FROM numbers(16)
    """
    kwargs = {"use_extended_dtypes": use_extended_dtypes, "use_none": use_none}
    expected = call(param_client.query_df, query, settings={"max_block_size": 100, "max_threads": 1}, **kwargs)
    actual = call(param_client.query_df, query, settings={"max_block_size": 4, "max_threads": 1}, **kwargs)
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)


@pytest.mark.parametrize("dtype", ["float32", "float64", "Float32", "Float64", "Int64", "object"])
@pytest.mark.parametrize("nullable", [False, True])
def test_pandas_integer_missing_defaults(param_client, call, table_context, dtype, nullable):
    source = pd.DataFrame({"id": [0, 1, 2], "value": pd.Series([13.0, None, 79.0], dtype=dtype)})
    original = source.copy(deep=True)
    type_name = "Nullable(Int32)" if nullable else "Int32"
    with table_context("test_pandas_integer_missing_defaults", ["id UInt8", f"value {type_name}"]):
        call(param_client.insert_df, "test_pandas_integer_missing_defaults", source)
        rows = call(param_client.query, "SELECT value FROM test_pandas_integer_missing_defaults ORDER BY id").result_rows
        assert rows == [(13,), (None if nullable else 0,), (79,)]
    pd.testing.assert_frame_equal(source, original)


@pytest.mark.local_only
@pytest.mark.parametrize("inner_type,dtype", [("Int32", "Int32"), ("UInt64", "UInt64"), ("Float64", "float64"), ("Int32", "float64")])
def test_pandas_nullable_simple_aggregate(param_client, call, inner_type, dtype):
    table = f"test_pandas_nullable_simple_aggregate_{uuid4().hex}"
    source = pd.DataFrame({"id": [0, 1, 2], "value": pd.Series([13, None, 79], dtype=dtype)})
    call(
        param_client.command,
        f"CREATE TABLE {table} (id UInt8, value SimpleAggregateFunction(anyLast, Nullable({inner_type}))) ENGINE Memory",
    )
    try:
        call(param_client.insert_df, table, source)
        rows = call(param_client.query, f"SELECT value FROM {table} ORDER BY id").result_rows
        assert rows == [(13,), (None,), (79,)]
    finally:
        call(param_client.command, f"DROP TABLE {table}")


@pytest.mark.local_only
@pytest.mark.parametrize("representation", ["uuid", "str", "string"])
@pytest.mark.parametrize("missing_name", ["none", "nan", "pd.NA"])
@pytest.mark.parametrize("all_missing", [False, True])
def test_pandas_uuid_missing_defaults(param_client, call, table_context, test_config, representation, missing_name, all_missing):
    if test_config.native_codec != "python":
        pytest.skip("Non-nullable UUID missing defaults require the Python codec")
    uuid = UUID("1d439f79-c57d-5f23-52c6-ffccca93e1a9")
    value = uuid if representation == "uuid" else str(uuid)
    missing = {"none": None, "nan": float("nan"), "pd.NA": pd.NA}[missing_name]
    values = [missing] * 4 if all_missing else [missing, value, missing, value]
    series = pd.Series(values, dtype="string" if representation == "string" else object)
    source = pd.DataFrame({"id": [0, 1, 2, 3], "value": series, "nullable": series})
    original = source.copy(deep=True)
    with table_context("test_pandas_uuid_missing_defaults", ["id UInt8", "value UUID", "nullable Nullable(UUID)"]):
        call(param_client.insert_df, "test_pandas_uuid_missing_defaults", source)
        rows = call(param_client.query, "SELECT value, nullable FROM test_pandas_uuid_missing_defaults ORDER BY id").result_rows
        expected = [(UUID(int=0), None)] * 4 if all_missing else [(UUID(int=0), None), (uuid, uuid)] * 2
        assert rows == expected
    pd.testing.assert_frame_equal(source, original)


def test_pandas_csv(param_client: Client, call, table_context: Callable):
    csv = """
key,num,flt,str,dt,d
key1,555,25.44,string1,2022-11-22 15:00:44,2001-02-14
key2,6666,,string2,,
"""
    csv_file = StringIO(csv)
    df = pd.read_csv(csv_file, parse_dates=["dt", "d"])
    df = df[["num", "flt"]].astype("Float32")
    source_df = df.copy()
    with table_context("test_pandas_csv", null_ds_columns, null_ds_types):
        call(param_client.insert_df, "test_pandas_csv", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_csv")
        assert np.isclose(result_df.iloc[0]["flt"], 25.44)
        assert pd.isna(result_df.iloc[1]["flt"])
        result_df = call(param_client.query, "SELECT * FROM test_pandas_csv")
        assert pd.isna(result_df.result_set[1][2])
        assert df.equals(source_df)


def test_pandas_context_inserts(param_client: Client, call, table_context: Callable):
    with table_context("test_pandas_multiple", null_ds_columns, null_ds_types):
        df = pd.DataFrame(null_ds, columns=null_ds_columns)
        source_df = df.copy()
        insert_context = call(param_client.create_insert_context, "test_pandas_multiple", df.columns)
        insert_context.data = df
        call(param_client.data_insert, insert_context)
        assert call(param_client.command, "SELECT count() FROM test_pandas_multiple") == 4
        next_df = pd.DataFrame(
            [["key4", -415, None, "value4", datetime(2022, 7, 4, 15, 33, 4, 5233), date(1999, 12, 31)]], columns=null_ds_columns
        )
        call(param_client.insert_df, df=next_df, context=insert_context)
        assert call(param_client.command, "SELECT count() FROM test_pandas_multiple") == 5
        assert df.equals(source_df)


def test_pandas_low_card(param_client: Client, call, table_context: Callable):
    with table_context(
        "test_pandas_low_card",
        [
            "key String",
            "value LowCardinality(Nullable(String))",
            "date_value LowCardinality(Nullable(DateTime))",
            "int_value LowCardinality(Nullable(Int32))",
        ],
    ):
        df = pd.DataFrame(
            [
                ["key1", "test_string_0", datetime(2022, 10, 15, 4, 25), -372],
                ["key2", "test_string_1", datetime.now(), 4777288],
                ["key3", None, datetime.now(), 4777288],
                ["key4", "test_string", pd.NaT, -5837274],
                ["key5", pd.NA, pd.NA, None],
            ],
            columns=["key", "value", "date_value", "int_value"],
        )
        source_df = df.copy()
        call(param_client.insert_df, "test_pandas_low_card", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_low_card", use_none=True)
        assert result_df.iloc[0]["value"] == "test_string_0"
        assert result_df.iloc[1]["value"] == "test_string_1"
        assert result_df.iloc[0]["date_value"] == pd.Timestamp(2022, 10, 15, 4, 25)
        assert result_df.iloc[1]["int_value"] == 4777288
        assert pd.isna(result_df.iloc[3]["date_value"])
        assert pd.isna(result_df.iloc[2]["value"])
        assert pd.api.types.is_datetime64_any_dtype(result_df["date_value"].dtype)
        assert df.equals(source_df)


@pytest.mark.parametrize("row_count", [1, 13])
@pytest.mark.parametrize("expression", ["13", "number % 3", "number"])
def test_pandas_numeric_low_card(param_client: Client, call, consume_stream, row_count, expression):
    query = f"SELECT toLowCardinality(toInt32({expression})) AS v FROM numbers({row_count})"
    expected = [13 if expression == "13" else x % 3 if expression == "number % 3" else x for x in range(row_count)]
    settings = {"max_block_size": 4, "max_threads": 1}
    df = call(param_client.query_df, query, settings=settings)
    assert df["v"].tolist() == expected

    blocks = []
    consume_stream(call(param_client.query_df_stream, query, settings=settings), blocks.append)
    if row_count > 4:
        assert len(blocks) > 1
    assert pd.concat(blocks, ignore_index=True)["v"].tolist() == expected


@pytest.mark.parametrize(
    "type_name, base, null_rows",
    [
        ("Nullable(Int128)", -(2**53) - 13, {1}),
        ("Nullable(UInt128)", 2**53 + 1, {1, 12}),
        ("Nullable(Int256)", 2**62 + 79, {0, 1, 2, 3}),
        # No NULL values, but the first block fits int64 and the second only uint64
        ("Nullable(UInt128)", 2**63 - 5, set()),
        ("Nullable(UInt256)", 2**63 + 13, {5}),
        ("LowCardinality(Nullable(Int128))", 2**53 + 1, {1}),
    ],
)
@pytest.mark.parametrize("use_extended_dtypes", [True, False])
def test_pandas_nullable_bigint_precision(param_client: Client, call, consume_stream, type_name, base, null_rows, use_extended_dtypes):
    query = f"SELECT CAST(if(number IN {tuple(null_rows) or (99,)}, NULL, toString({base} + number)) AS {type_name}) AS v FROM numbers(13)"
    expected = [None if x in null_rows else base + x for x in range(13)]
    kwargs = {"settings": {"max_block_size": 4, "max_threads": 1}, "use_extended_dtypes": use_extended_dtypes}
    df = call(param_client.query_df, query, **kwargs)
    assert df["v"].dtype == object
    assert df["v"].tolist() == expected

    blocks = []
    consume_stream(call(param_client.query_df_stream, query, **kwargs), blocks.append)
    assert len(blocks) > 1
    assert all(block["v"].dtype == object for block in blocks)
    assert pd.concat(blocks, ignore_index=True)["v"].tolist() == expected


def test_pandas_large_types(param_client: Client, call, table_context: Callable):
    columns = ["key String", "value Int256", "u_value UInt256"]
    key2_value = 30000000000000000000000000000000000
    with table_context("test_pandas_big_int", columns):
        df = pd.DataFrame([["key1", 2000, 50], ["key2", key2_value, 70], ["key3", -2350, 70]], columns=["key", "value", "u_value"])
        source_df = df.copy()
        call(param_client.insert_df, "test_pandas_big_int", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_big_int")
        assert result_df.iloc[0]["value"] == 2000
        assert result_df.iloc[1]["value"] == key2_value
        assert df.equals(source_df)


def test_pandas_enums(param_client: Client, call, table_context: Callable):
    columns = [
        "key String",
        "value Enum8('Moscow' = 0, 'Rostov' = 1, 'Kiev' = 2)",
        "null_value Nullable(Enum8('red'=0,'blue'=5,'yellow'=10))",
    ]
    with table_context("test_pandas_enums", columns):
        df = pd.DataFrame([["key1", 1, 0], ["key2", 0, None]], columns=["key", "value", "null_value"])
        source_df = df.copy()
        call(param_client.insert_df, "test_pandas_enums", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_enums ORDER BY key")
        assert result_df.iloc[0]["value"] == "Rostov"
        assert result_df.iloc[1]["value"] == "Moscow"
        assert pd.isna(result_df.iloc[1]["null_value"])
        assert result_df.iloc[0]["null_value"] == "red"
        assert df.equals(source_df)
        df = pd.DataFrame([["key3", "Rostov", "blue"], ["key4", "Moscow", None]], columns=["key", "value", "null_value"])
        call(param_client.insert_df, "test_pandas_enums", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_enums ORDER BY key")
        assert result_df.iloc[2]["key"] == "key3"
        assert result_df.iloc[2]["value"] == "Rostov"
        assert result_df.iloc[3]["value"] == "Moscow"
        assert result_df.iloc[2]["null_value"] == "blue"
        assert pd.isna(result_df.iloc[3]["null_value"])


def test_pandas_datetime64(param_client: Client, call, table_context: Callable):
    nano_timestamp = pd.Timestamp(1992, 11, 6, 12, 50, 40, 7420, nanosecond=44)
    milli_timestamp = pd.Timestamp(2022, 5, 3, 10, 44, 10, 55000)
    chicago_timestamp = milli_timestamp.tz_localize("America/Chicago")
    with table_context(
        "test_pandas_dt64",
        [
            "key String",
            "nanos DateTime64(9)",
            "millis DateTime64(3)",
            "chicago DateTime64(3, 'America/Chicago')",
        ],
    ):
        now = datetime.now()
        df = pd.DataFrame(
            [["key1", now, now, now], ["key2", nano_timestamp, milli_timestamp, chicago_timestamp]],
            columns=["key", "nanos", "millis", "chicago"],
        )
        source_df = df.copy()
        call(param_client.insert_df, "test_pandas_dt64", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_dt64")
        assert result_df.iloc[0]["nanos"] == now
        assert result_df.iloc[1]["nanos"] == nano_timestamp
        assert result_df.iloc[1]["millis"] == milli_timestamp
        assert result_df.iloc[1]["chicago"] == chicago_timestamp
        assert isinstance(result_df["chicago"].dtype, pd.core.dtypes.dtypes.DatetimeTZDtype)
        test_dt = np.array(["2017-11-22 15:42:58.270000+00:00"][0])
        assert df.equals(source_df)
        df = pd.DataFrame([["key3", pd.to_datetime(test_dt)]], columns=["key", "nanos"])
        call(param_client.insert_df, "test_pandas_dt64", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_dt64 WHERE key = %s", parameters=("key3",))
        assert result_df.iloc[0]["nanos"].second == 58


def test_pandas_streams(param_client: Client, call, consume_stream):
    runs = os.environ.get("CLICKHOUSE_CONNECT_TEST_FUZZ", "250")
    for _ in range(int(runs) // 2):
        query_rows = random.randint(0, 5000) + 20000
        stream_count = 0
        row_count = 0
        query = random_query(query_rows, date32=False)
        stream = call(param_client.query_df_stream, query, settings={"max_block_size": 5000})

        def process(df):
            nonlocal stream_count, row_count
            stream_count += 1
            row_count += len(df)

        consume_stream(stream, process)
        assert row_count == query_rows
        assert stream_count > 2


def test_pandas_limit_zero(param_client: Client, call, consume_stream):
    query = "SELECT 1 AS column1, 'x' AS s LIMIT 0"
    assert call(param_client.query_df, query).empty

    blocks = []
    consume_stream(call(param_client.query_df_stream, query), blocks.append)
    assert blocks == []


def test_pandas_date(param_client: Client, call, table_context: Callable):
    with table_context("test_pandas_date", ["key UInt32", "dt Date", "null_dt Nullable(Date)"]):
        df = pd.DataFrame(
            [
                [1, pd.Timestamp(1992, 10, 15), pd.Timestamp(2023, 5, 4)],
                [2, pd.Timestamp(2088, 1, 31), pd.NaT],
                [3, pd.Timestamp(1971, 4, 15), pd.Timestamp(2101, 12, 31)],
            ],
            columns=["key", "dt", "null_dt"],
        )
        call(param_client.insert_df, "test_pandas_date", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_date")
        assert result_df.iloc[0]["dt"] == pd.Timestamp(1992, 10, 15)
        assert result_df.iloc[1]["dt"] == pd.Timestamp(2088, 1, 31)
        assert result_df.iloc[0]["null_dt"] == pd.Timestamp(2023, 5, 4)
        assert pd.isnull(result_df.iloc[1]["null_dt"])
        assert result_df.iloc[2]["null_dt"] == pd.Timestamp(2101, 12, 31)
        assert _dtype_unit(result_df["dt"].dtype) == "s"


def test_pandas_date32(param_client: Client, call, table_context: Callable):
    with table_context("test_pandas_date32", ["key UInt32", "dt Date32", "null_dt Nullable(Date32)"]):
        df = pd.DataFrame(
            [
                [1, pd.Timestamp(1992, 10, 15), pd.Timestamp(2023, 5, 4)],
                [2, pd.Timestamp(2088, 1, 31), pd.NaT],
                [3, pd.Timestamp(1968, 4, 15), pd.Timestamp(2101, 12, 31)],
            ],
            columns=["key", "dt", "null_dt"],
        )
        call(param_client.insert_df, "test_pandas_date32", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_date32")
        assert result_df.iloc[1]["dt"] == pd.Timestamp(2088, 1, 31)
        assert result_df.iloc[0]["dt"] == pd.Timestamp(1992, 10, 15)
        assert result_df.iloc[0]["null_dt"] == pd.Timestamp(2023, 5, 4)
        assert pd.isnull(result_df.iloc[1]["null_dt"])
        assert result_df.iloc[2]["null_dt"] == pd.Timestamp(2101, 12, 31)
        assert result_df.iloc[2]["dt"] == pd.Timestamp(1968, 4, 15)
        assert _dtype_unit(result_df["dt"].dtype) == "s"


@pytest.mark.parametrize("date_type, value", [("Date", "2023-05-04"), ("Date32", "1968-04-15")])
@pytest.mark.parametrize("nulls, row_count", [("mixed", 13), ("none", 13), ("all", 13), ("mixed", 0)])
def test_pandas_nullable_date_use_none_false(param_client: Client, call, consume_stream, date_type, value, nulls, row_count):
    null_condition = {"mixed": "number % 3 = 1", "none": "0", "all": "1"}[nulls]
    query = (
        "SELECT d, [d] AS a, tuple(d) AS t, [tuple(d)] AS at, map('day', d) AS m, toLowCardinality(d) AS lc "
        f"FROM (SELECT if({null_condition}, NULL, to{date_type}('{value}')) AS d FROM numbers({row_count}))"
    )
    settings = {"max_block_size": 4, "max_threads": 1}
    result_df = call(param_client.query_df, query, use_none=False, settings=settings)
    expected_df = call(param_client.query_df, query, use_none=True, settings=settings)
    assert len(result_df) == row_count
    if row_count:
        pd.testing.assert_frame_equal(result_df[["d", "lc"]], expected_df[["d", "lc"]])
        assert _dtype_unit(result_df["d"].dtype) == "s"
        assert _dtype_unit(result_df["lc"].dtype) == "s"
        for row in range(row_count):
            is_null = nulls == "all" or (nulls == "mixed" and row % 3 == 1)
            nested = result_df.iloc[row]
            if is_null:
                assert pd.isna(nested["d"])
            else:
                assert nested["d"] == pd.Timestamp(value)
            for scalar in (nested["a"][0], nested["t"][0], nested["at"][0][0], nested["m"]["day"]):
                assert scalar.dtype == np.dtype("datetime64[D]")
                if is_null:
                    assert np.isnat(scalar)
                else:
                    assert scalar.item() == date.fromisoformat(value)

    blocks = []
    consume_stream(call(param_client.query_df_stream, query, use_none=False, settings=settings), blocks.append)
    if row_count:
        assert len(blocks) > 1
        pd.testing.assert_frame_equal(pd.concat(blocks, ignore_index=True), result_df)
        if nulls != "all":
            for block in blocks:
                assert block.iloc[0]["a"][0].dtype == np.dtype("datetime64[D]")
    else:
        assert all(block.empty for block in blocks)


@pytest.mark.parametrize("read_format", ["native", "int"])
@pytest.mark.parametrize("extended", [False, True])
def test_pandas_nullable_date_formats(param_client: Client, call, read_format, extended):
    query = "SELECT arrayJoin([toDate('1970-01-14'), NULL]) AS d"
    result_df = call(
        param_client.query_df,
        query,
        use_none=False,
        use_extended_dtypes=extended,
        query_formats={"Date": read_format},
    )
    assert result_df.iloc[0]["d"] == (13 if read_format == "int" else pd.Timestamp("1970-01-14"))
    if extended:
        assert pd.isna(result_df.iloc[1]["d"])
    else:
        assert result_df.iloc[1]["d"] == (0 if read_format == "int" else pd.Timestamp("1970-01-01"))


def test_pandas_row_df(param_client: Client, call, table_context: Callable):
    with table_context("test_pandas_row_df", ["key UInt64", "dt DateTime64(6)", "fs FixedString(5)"]):
        df = pd.DataFrame(
            {"key": [1, 2], "dt": [pd.Timestamp(2023, 5, 4, 10, 20), pd.Timestamp(2023, 10, 15, 14, 50, 2, 4038)], "fs": ["seven", "bit"]}
        )
        df = df.iloc[1:]
        source_df = df.copy()
        call(param_client.insert_df, "test_pandas_row_df", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_row_df", column_formats={"fs": "string"})
        assert str(result_df.dtypes.iloc[2]) == "string"
        assert result_df.iloc[0]["key"] == 2
        assert result_df.iloc[0]["dt"] == pd.Timestamp(2023, 10, 15, 14, 50, 2, 4038)
        assert result_df.iloc[0]["fs"] == "bit"
        assert len(result_df) == 1
        assert source_df.equals(df)


def test_pandas_null_strings(param_client: Client, call, table_context: Callable):
    with table_context("test_pandas_null_strings", ["id String", "test_col LowCardinality(String)"]):
        row = {"id": "id", "test_col": None}
        df = pd.DataFrame([row])
        assert df["test_col"].isnull().values.all()
        with pytest.raises(DataError):
            call(param_client.insert_df, "test_pandas_null_strings", df)
        row2 = {"id": "id2", "test_col": "val"}
        df = pd.DataFrame([row, row2])
        with pytest.raises(DataError):
            call(param_client.insert_df, "test_pandas_null_strings", df)


def test_pandas_small_blocks(test_config: TestConfig, param_client: Client, call):
    if test_config.cloud:
        pytest.skip("Skipping performance test in ClickHouse Cloud")
    res = call(param_client.query_df, "SELECT number, randomString(512) FROM numbers(1000000)", settings={"max_block_size": 250})
    assert len(res) == 1000000


def test_pandas_string_to_df_insert(param_client: Client, call, table_context: Callable):
    with table_context(
        "test_pandas_string_to_df_insert",
        [
            "id UInt32",
            "timestamp Nullable(DateTime)",
            "json_data Nullable(JSON)",
        ],
    ):
        df = pd.DataFrame(
            [[1, "simple"], [2, "with spaces"], [3, "特殊字符"], [4, ""]],
            columns=["id", "s"],
        )

        json_data_dict = {"vm": "", "App Name": "MKT"}
        json_data_dict2 = {"Room": "Leo"}

        data = [
            {
                "id": 1,
                "timestamp": datetime(year=2025, month=7, day=5, hour=12),
                "json_data": json_data_dict,
            },
            {
                "id": 2,
                "timestamp": datetime(year=2025, month=7, day=6, hour=12),
                "json_data": json_data_dict2,
            },
            {
                "id": 3,
                "timestamp": datetime(year=2025, month=7, day=7, hour=12),
                "json_data": None,
            },
        ]

        df = pd.DataFrame(data)
        call(param_client.insert_df, "test_pandas_string_to_df_insert", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_pandas_string_to_df_insert ORDER BY id")

        assert result_df.iloc[0]["json_data"] == json_data_dict
        assert result_df.iloc[1]["json_data"] == json_data_dict2
        assert result_df.iloc[2]["json_data"] is None


def test_pandas_time(test_config: TestConfig, param_client: Client, call, table_context: Callable):
    """Round trip test for Time types"""
    if test_config.cloud:
        pytest.skip("Time types require settings change, but settings are locked in cloud, skipping tests.")

    table_name = "time_tests"

    with table_context(
        table_name,
        [
            "t Time",
            "nt Nullable(Time)",
        ],
        settings={"enable_time_time64_type": 1},
    ):
        test_data = {
            "t": [timedelta(seconds=1), timedelta(seconds=2)],
            "nt": ["00:01:00", None],
        }

        df = pd.DataFrame(test_data)
        call(param_client.insert, table_name, df)

        df_res = call(param_client.query_df, f"SELECT * FROM {table_name}")
        assert df_res["t"][0] == pd.Timedelta("0 days 00:00:01")
        assert df_res["t"][1] == pd.Timedelta("0 days 00:00:02")
        assert df_res["nt"][0] == pd.Timedelta("0 days 00:01:00")
        assert pd.isna(df_res["nt"][1])


def test_pandas_time64(test_config: TestConfig, param_client: Client, call, table_context: Callable):
    """Round trip test for Time64 types"""
    if test_config.cloud:
        pytest.skip("Time64 types require settings change, but settings are locked in cloud, skipping tests.")

    table_name = "time64_tests"

    with table_context(
        table_name,
        [
            "t64_3 Time64(3)",
            "nt64_3 Nullable(Time64(3))",
            "t64_6 Time64(6)",
            "nt64_6 Nullable(Time64(6))",
            "t64_9 Time64(9)",
            "nt64_9 Nullable(Time64(9))",
        ],
        settings={"enable_time_time64_type": 1},
    ):
        test_data = {
            "t64_3": [1, 2],
            "nt64_3": [time(second=45), None],
            "t64_6": ["00:00:10.5000000", "00:00:10"],
            "nt64_6": [60, None],
            "t64_9": ["00:00:01.1000000000", "00:10:00"],
            "nt64_9": [time(second=30, microsecond=500), None],
        }

        df = pd.DataFrame(test_data)
        call(param_client.insert, table_name, df)

        # Make sure the df insert worked correctly
        int_res = call(
            param_client.query,
            f"SELECT * FROM {table_name}",
            query_formats={"Time": "int", "Time64": "int"},
        )
        rows = int_res.result_rows
        assert rows[0] == (1, 45000, 10500000, 60, 1100000000, 30000500000)
        assert rows[1] == (2, None, 10000000, None, 600000000000, None)

        df_res = call(param_client.query_df, f"SELECT * FROM {table_name}")
        expected_row_0 = [
            pd.Timedelta(t)
            for t in [
                "0 days 00:00:00.001000",
                "0 days 00:00:45",
                "0 days 00:00:10.500000",
                "0 days 00:00:00.000060",
                "0 days 00:00:01.100000",
                "0 days 00:00:30.000500",
            ]
        ]

        assert expected_row_0 == df_res.iloc[0].tolist()

        expected_row_1 = [
            pd.Timedelta(t)
            for t in [
                "0 days 00:00:00.002000",
                "NaT",
                "0 days 00:00:10",
                "NaT",
                "0 days 00:10:00",
                "NaT",
            ]
        ]

        assert expected_row_1 == df_res.iloc[1].tolist()

        # Verify native resolution for each Time64 scale
        assert _dtype_unit(df_res["t64_3"].dtype) == "ms"
        assert _dtype_unit(df_res["t64_6"].dtype) == "us"
        assert _dtype_unit(df_res["t64_9"].dtype) == "ns"


def test_pandas_timedelta_into_time64_keeps_nanoseconds(test_config: TestConfig, param_client: Client, call, table_context: Callable):
    """pd.Timedelta values keep the digits up to the scale and are truncated toward zero, as toTime64 does."""
    if test_config.cloud:
        pytest.skip("Time64 types require settings change, but settings are locked in cloud, skipping tests.")
    if not param_client.min_version("25.6"):
        pytest.skip("Time64 requires ClickHouse 25.6+")

    settings = {"enable_time_time64_type": 1}
    ns = 3723 * 10**9 + 456_789_123  # 01:02:03.456789123
    table_name = "time64_pd_timedelta"
    with table_context(
        table_name,
        [
            "id UInt8",
            "v9 Time64(9)",
            "v7 Time64(7)",
            "v6 Time64(6)",
            "v0 Time64(0)",
            "a8 Array(Time64(8))",
            "t9 Tuple(Time64(9))",
            "m9 Map(String, Time64(9))",
        ],
        settings=settings,
    ):
        rows = [
            [
                13,
                pd.Timedelta(ns, unit="ns"),
                pd.Timedelta(ns, unit="ns"),
                pd.Timedelta(-ns, unit="ns"),
                pd.Timedelta(-999_999_999, unit="ns"),
                [pd.Timedelta(ns, unit="ns"), pd.Timedelta(-ns, unit="ns")],
                (pd.Timedelta(-ns, unit="ns"),),
                {"user_1": pd.Timedelta(ns, unit="ns")},
            ]
        ]
        call(param_client.insert, table_name, rows, column_names=["id", "v9", "v7", "v6", "v0", "a8", "t9", "m9"], settings=settings)
        # insert_df gives each value as a pd.Timedelta for Time64(7), which has no NumPy unit
        df = pd.DataFrame({"id": [79], "v7": pd.to_timedelta([ns], unit="ns"), "v6": pd.to_timedelta([-ns], unit="ns")})
        call(param_client.insert_df, table_name, df, settings=settings)

        result = call(
            param_client.query,
            f"SELECT id, toString(v9), toString(v7), toString(v6), toString(v0), arrayMap(x -> toString(x), a8), toString(t9.1), toString(m9['user_1']) FROM {table_name} ORDER BY id",
            settings=settings,
        ).result_rows
        server = call(
            param_client.query,
            "SELECT toString(toTime64('01:02:03.456789123', 9)), toString(toTime64('01:02:03.456789123', 7)), "
            "toString(toTime64('-01:02:03.456789123', 6)), toString(toTime64('-00:00:00.999999999', 0)), "
            "[toString(toTime64('01:02:03.456789123', 8)), toString(toTime64('-01:02:03.456789123', 8))], "
            "toString(toTime64('0', 9)), toString(toTime64('0', 0)), toString(toTime64('-01:02:03.456789123', 9))",
            settings=settings,
        ).first_row
        v9, v7, v6, v0, a8, zero9, zero0, neg9 = server
        assert result == [(13, v9, v7, v6, v0, a8, neg9, v9), (79, zero9, v7, v6, zero0, [], zero9, zero9)]


def test_pandas_date_resolution_roundtrip(param_client: Client, call, table_context: Callable):
    """Verify Date columns return datetime64[s] resolution after insert/query roundtrip."""
    with table_context("test_date_res_rt", ["key UInt8", "dt Date", "ndt Nullable(Date)"]):
        df = pd.DataFrame(
            [[1, pd.Timestamp(2024, 6, 15), pd.Timestamp(2024, 7, 20)], [2, pd.Timestamp(1985, 3, 10), pd.NaT]],
            columns=["key", "dt", "ndt"],
        )
        call(param_client.insert_df, "test_date_res_rt", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_date_res_rt")
        assert _dtype_unit(result_df["dt"].dtype) == "s"


def test_pandas_datetime_resolution_roundtrip(param_client: Client, call, table_context: Callable):
    """Verify DateTime columns return datetime64[s] resolution after insert/query roundtrip."""
    with table_context("test_datetime_res_rt", ["key UInt8", "dt DateTime", "ndt Nullable(DateTime)"]):
        df = pd.DataFrame(
            [[1, pd.Timestamp(2024, 6, 15, 10, 30), pd.Timestamp(2024, 7, 20, 14, 0)], [2, pd.Timestamp(1985, 3, 10, 8, 0), pd.NaT]],
            columns=["key", "dt", "ndt"],
        )
        call(param_client.insert_df, "test_datetime_res_rt", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_datetime_res_rt")
        assert _dtype_unit(result_df["dt"].dtype) == "s"


def test_pandas_datetime64_scale_resolution(param_client: Client, call, table_context: Callable):
    """Verify DateTime64 columns return their native scale resolution."""
    with table_context(
        "test_dt64_scale_res",
        [
            "key UInt8",
            "dt3 DateTime64(3)",
            "dt6 DateTime64(6)",
            "dt9 DateTime64(9)",
        ],
    ):
        now = pd.Timestamp.now()
        df = pd.DataFrame(
            [[1, now, now, now], [2, now, now, now]],
            columns=["key", "dt3", "dt6", "dt9"],
        )
        call(param_client.insert_df, "test_dt64_scale_res", df)
        result_df = call(param_client.query_df, "SELECT * FROM test_dt64_scale_res")
        assert _dtype_unit(result_df["dt3"].dtype) == "ms"
        assert _dtype_unit(result_df["dt6"].dtype) == "us"
        assert _dtype_unit(result_df["dt9"].dtype) == "ns"


@pytest.mark.http_only("Arrow queries and inserts are unavailable over TCP")
def test_pandas_query_df_arrow(param_client: Client, call, table_context: Callable):
    """Test Arrow dtype backend for query results."""
    if arrow is None:
        pytest.skip("PyArrow package not available")
    with table_context(
        "test_df_arrow_query",
        [
            "ui8 UInt8",
            "d Date",
            "nui8 Nullable(UInt8)",
            "f32 Float32",
            "s String",
        ],
    ):
        data = (
            [1, pd.Timestamp(2023, 5, 4), 10, 35.2, "str_1"],
            [2, pd.Timestamp(2023, 5, 5), None, 8.55, "str_2"],
            [3, pd.Timestamp(2023, 5, 6), 30, 3.14, "str_3"],
        )
        call(param_client.insert, "test_df_arrow_query", data)
        result_df = call(param_client.query_df_arrow, "SELECT * FROM test_df_arrow_query")
        for dt in list(result_df.dtypes):
            assert isinstance(dt, pd.ArrowDtype)


@pytest.mark.http_only("Arrow queries and inserts are unavailable over TCP")
def test_pandas_insert_df_arrow(param_client: Client, call, table_context: Callable):
    """Test Arrow dtype insert."""
    if arrow is None:
        pytest.skip("PyArrow package not available")
    with table_context(
        "test_df_arrow_insert",
        [
            "i64 Int64",
            "ni64 Nullable(Int64)",
            "str String",
        ],
    ):
        data = [[78, pd.NA, "a"], [51, 421, "b"]]
        df = pd.DataFrame(data, columns=["i64", "ni64", "str"])
        df = df.convert_dtypes(dtype_backend="pyarrow")
        call(param_client.insert_df_arrow, "test_df_arrow_insert", df)
        res = call(param_client.query, "SELECT * FROM test_df_arrow_insert ORDER BY i64")
        assert res.result_rows == [(51, 421, "b"), (78, None, "a")]


def test_pandas_time_resolution(test_config: TestConfig, param_client: Client, call, table_context: Callable):
    """Verify Time columns return timedelta64[s] resolution."""
    if test_config.cloud:
        pytest.skip("Time types require settings change, but settings are locked in cloud.")

    with table_context("test_time_res", ["t Time", "nt Nullable(Time)"], settings={"enable_time_time64_type": 1}):
        data = [
            [timedelta(seconds=10), timedelta(seconds=30)],
            [timedelta(seconds=20), None],
        ]
        call(param_client.insert, "test_time_res", data)
        df_res = call(param_client.query_df, "SELECT * FROM test_time_res")
        assert _dtype_unit(df_res["t"].dtype) == "s"


PD_TIMESTAMP_NS = "2024-01-02 03:04:05.123456789"


def test_pandas_timestamp_datetime64_bind_nanoseconds(param_client: Client, call):
    ts = pd.Timestamp(PD_TIMESTAMP_NS)
    result = call(param_client.query, "SELECT toString({d:DateTime64(9)})", parameters={"d": ts})
    assert result.result_rows[0][0] == PD_TIMESTAMP_NS


def test_pandas_timestamp_datetime64_insert_nanoseconds(param_client: Client, call, table_context: Callable):
    # The last two values round up to the next second in pandas.Timestamp.timestamp()
    values = [PD_TIMESTAMP_NS, "2024-01-02 03:04:05.999999999", "1960-01-02 03:04:05.999999999"]
    columns = ["key UInt8", "v DateTime64(9)", "v6 DateTime64(6)", "vn Nullable(DateTime64(9, 'UTC'))"]
    with table_context("test_pd_timestamp_ns", columns):
        data = [[key, pd.Timestamp(value), pd.Timestamp(value), pd.Timestamp(value, tz="UTC")] for key, value in enumerate(values)]
        call(param_client.insert, "test_pd_timestamp_ns", data)
        query = "SELECT toString(v), toString(v6), toString(vn) FROM test_pd_timestamp_ns ORDER BY key"
        result = call(param_client.query, query)
        assert result.result_rows == [(value, value[:-3], value) for value in values]


def test_pandas_map_values(param_client: Client, call):
    """Map columns in query_df match the decoded keys and values across blocks, including NULL values."""
    query = (
        "SELECT map('k', number, 'v', number * 13) AS m,"
        " CAST(if(number % 2 = 0, map(), map('n', if(number = 1, NULL, number))), 'Map(String, Nullable(Int32))') AS nm"
        " FROM numbers(5) ORDER BY number"
    )
    df = call(param_client.query_df, query, settings={"max_block_size": 2})
    assert df["m"].tolist() == [{"k": x, "v": x * 13} for x in range(5)]
    assert all(type(v) is np.uint64 for row in df["m"] for v in row.values())
    assert df["nm"].tolist()[0] == {}
    assert df["nm"][1]["n"] is pd.NA
    assert df["nm"].tolist()[2:] == [{}, {"n": 3}, {}]


@pytest.mark.parametrize(
    "type_name,dtype",
    [
        ("DateTime('Asia/Tokyo')", "datetime64[s, Asia/Tokyo]"),
        ("DateTime64(3, 'Asia/Tokyo')", "datetime64[ms, Asia/Tokyo]"),
        ("DateTime", "datetime64[s]"),
        ("DateTime64(6)", "datetime64[us]"),
        ("Date", "datetime64[s]"),
        ("Date32", "datetime64[s]"),
    ],
)
def test_pandas_nullable_temporal(param_client: Client, call, type_name: str, dtype: str):
    """Nullable temporal columns keep their dtype, values, and NULL positions across blocks."""
    escaped = type_name.replace("'", "\\'")
    query = f"SELECT if(number % 3 = 1, NULL, CAST(toDate('2024-03-10') + number, '{escaped}')) AS c FROM numbers(7) ORDER BY number"
    df = call(param_client.query_df, query, settings={"max_block_size": 2})
    assert str(df["c"].dtype) == dtype
    expected = pd.Series([pd.Timestamp("2024-03-10") + pd.Timedelta(days=x) for x in range(7)])
    if "Tokyo" in type_name:
        expected = expected.dt.tz_localize("Asia/Tokyo")
    assert df["c"].isna().tolist() == [x % 3 == 1 for x in range(7)]
    assert df["c"][~df["c"].isna()].tolist() == expected[[x % 3 != 1 for x in range(7)]].tolist()


@pytest.mark.parametrize(
    "type_name,dtype,query_formats",
    [
        ("Int8", "Int8", None),
        ("UInt8", "UInt8", None),
        ("Int16", "Int16", None),
        ("UInt16", "UInt16", None),
        ("Int32", "Int32", None),
        ("UInt32", "UInt32", None),
        ("Int64", "Int64", None),
        ("UInt64", "UInt64", None),
        ("UInt64", "Int64", {"UInt64": "signed"}),
    ],
)
def test_pandas_nullable_int(param_client: Client, call, type_name: str, dtype: str, query_formats):
    """Nullable integer columns keep their pandas dtype, values, and NULL positions across blocks."""
    query = f"SELECT if(number % 3 = 1, NULL, CAST(number * 13, '{type_name}')) AS c FROM numbers(7) ORDER BY number"
    df = call(param_client.query_df, query, settings={"max_block_size": 2}, query_formats=query_formats)
    assert str(df["c"].dtype) == dtype
    assert df["c"].tolist() == [pd.NA if x % 3 == 1 else x * 13 for x in range(7)]
    assert type(df["c"].array[0]) is getattr(np, dtype.lower())


@pytest.mark.parametrize("block_size", [1, 2, 7])
def test_pandas_nullable_uint64_precision(param_client: Client, call, block_size):
    query = (
        "SELECT x, [x] AS a, tuple(x) AS t, [tuple(x)] AS at, map('value', x) AS m FROM "
        "(SELECT CAST([9007199254740993, 9223372036854775808, NULL, 18446744073709551615], "
        "'Array(Nullable(UInt64))')[number + 1] AS x FROM numbers(4))"
    )
    df = call(param_client.query_df, query, settings={"max_block_size": block_size, "max_threads": 1})
    assert str(df["x"].dtype) == "UInt64"
    for row, expected in zip(df.itertuples(index=False), [9007199254740993, 2**63, None, 2**64 - 1]):
        for value in (row.x, row.a[0], row.t[0], row.at[0][0], row.m["value"]):
            if expected is None:
                assert pd.isna(value)
            else:
                assert int(value) == expected


@pytest.mark.parametrize("type_name,unit", [("DateTime", "s"), ("DateTime64(3)", "ms"), ("DateTime64(6)", "us")])
@pytest.mark.parametrize("all_null", [False, True])
def test_pandas_nullable_datetime_null_blocks(param_client: Client, call, consume_stream, test_config, type_name, unit, all_null):
    if test_config.native_codec != "python":
        pytest.skip("The Rust codec still loses timezone dtypes in all-NULL blocks")
    null_condition = "1" if all_null else "number != 1"
    query = f"SELECT if({null_condition}, NULL, CAST('2024-03-10 12:00:00', '{type_name}')) AS dt FROM numbers(3)"
    kwargs = {"query_tz": "Asia/Tokyo", "settings": {"max_block_size": 1, "max_threads": 1}}
    df = call(param_client.query_df, query, **kwargs)
    assert str(df["dt"].dtype) == f"datetime64[{unit}, Asia/Tokyo]"
    assert df["dt"].isna().tolist() == [True, all_null, True]
    blocks = []
    consume_stream(call(param_client.query_df_stream, query, **kwargs), blocks.append)
    assert len(blocks) == 3
    assert all(str(block["dt"].dtype) == str(df["dt"].dtype) for block in blocks)
    pd.testing.assert_frame_equal(pd.concat(blocks, ignore_index=True), df)


@pytest.mark.parametrize("scale,unit", [(3, "ms"), (6, "us")])
@pytest.mark.parametrize("timezone", ["Asia/Tokyo", "America/New_York"])
def test_pandas_nullable_datetime64_beyond_nanoseconds(param_client: Client, call, scale, unit, timezone):
    query = f"SELECT arrayJoin([toDateTime64('2299-01-01 12:34:56.123', {scale}, '{timezone}'), NULL]) AS dt"
    df = call(param_client.query_df, query)
    assert str(df["dt"].dtype) == f"datetime64[{unit}, {timezone}]"
    assert df["dt"].iloc[0] == pd.Timestamp("2299-01-01 12:34:56.123", tz=timezone)
    assert pd.isna(df["dt"].iloc[1])
