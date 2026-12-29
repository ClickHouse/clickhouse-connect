from datetime import date, datetime, timedelta, timezone

import pytest

from clickhouse_connect.driver.exceptions import DataError
from clickhouse_connect.driver.options import np

pytest.importorskip("_ch_core")

pytestmark = pytest.mark.local_only
NUMPY_SCALAR_DATE_SUB = np is not None and np.lib.NumpyVersion(np.__version__) >= "2.1.0"


@pytest.mark.parametrize("insert_method", ["insert", "insert_df"])
@pytest.mark.parametrize("value_type", ["datetime", "timestamp"])
@pytest.mark.parametrize("aware", [False, True], ids=["naive", "aware"])
def test_rust_datetime64_insert_precision(client_factory, call, client_mode, insert_method, value_type, aware):
    pd = pytest.importorskip("pandas")
    python_client = client_factory(native_codec="python")
    client = client_factory(native_codec="rust_strict")
    if value_type == "timestamp":
        values = [
            pd.Timestamp("1969-12-31 23:59:58"),
            pd.Timestamp("1969-12-31 23:59:58.123456789"),
            pd.Timestamp("1969-12-31 23:59:59.999999999"),
            pd.Timestamp("1970-01-01"),
            pd.Timestamp("1970-01-01 00:00:00.123456789"),
            pd.Timestamp("2024-01-02 03:04:05.999999999"),
            pd.Timestamp("2024-01-02 03:04:05.999999499"),
            pd.Timestamp("1960-01-02 03:04:05.999999999"),
            pd.Timestamp("2024-01-02 03:04:05.123456789"),
        ]
    else:
        values = [
            datetime(1969, 12, 31, 23, 59, 58),
            datetime(1969, 12, 31, 23, 59, 58, 123456),
            datetime(1969, 12, 31, 23, 59, 59, 999999),
            datetime(1970, 1, 1),
            datetime(1970, 1, 1, 0, 0, 0, 123456),
        ]
    if aware:
        target_tz = timezone(timedelta(hours=5, minutes=30))
        values = [value.replace(tzinfo=timezone.utc).astimezone(target_tz) for value in values]

    scales = [0, 3, 6, 9] if insert_method == "insert_df" else list(range(10))
    columns = ["id", *(f"v{scale}" for scale in scales)]
    schema = ["id UInt8", *(f"v{scale} DateTime64({scale}, 'UTC')" for scale in scales)]
    select = [f"reinterpretAsInt64(v{scale})" for scale in scales]
    if insert_method == "insert":
        columns.extend(["n", "a", "an", "t", "at", "m"])
        schema.extend(
            [
                "n Nullable(DateTime64(9, 'UTC'))",
                "a Array(DateTime64(9, 'UTC'))",
                "an Array(Nullable(DateTime64(9, 'UTC')))",
                "t Tuple(UInt8, DateTime64(9, 'UTC'))",
                "at Array(Tuple(UInt8, DateTime64(9, 'UTC')))",
                "m Map(String, DateTime64(9, 'UTC'))",
            ]
        )
        select.extend(
            [
                "reinterpretAsInt64(n)",
                "arrayMap(x -> reinterpretAsInt64(x), a)",
                "arrayMap(x -> reinterpretAsInt64(x), an)",
                "reinterpretAsInt64(t.2)",
                "arrayMap(x -> reinterpretAsInt64(x.2), at)",
                "arrayMap(x -> reinterpretAsInt64(x), mapValues(m))",
            ]
        )
    suffix = f"{client_mode}_{insert_method}_{value_type}_{int(aware)}"
    tables = [f"rc_dt64_reference_{suffix}", f"rc_dt64_actual_{suffix}"]
    results = []
    try:
        for writer, table in zip([python_client, client], tables):
            call(python_client.command, f"CREATE TABLE {table} ({', '.join(schema)}) ENGINE MergeTree ORDER BY id")
            if insert_method == "insert_df":
                frame = pd.DataFrame({"id": range(len(values)), **{column: pd.Series(values, dtype=object) for column in columns[1:]}})
                call(writer.insert_df, table, frame)
            else:
                rows = [
                    [
                        index,
                        *([value] * len(scales)),
                        value if index % 2 == 1 else None,
                        [value] if index else [],
                        [None, value],
                        (13, value),
                        [(79, value)] if index else [],
                        {"key_1": value} if index else {},
                    ]
                    for index, value in enumerate(values)
                ]
                call(writer.insert, table, rows, column_names=columns)
            results.append(call(python_client.query, f"SELECT {', '.join(select)} FROM {table} ORDER BY id").result_rows)
        if value_type == "timestamp":
            assert results[0][2][: len(scales)] == (-1,) * len(scales)
        assert results[1] == results[0]
    finally:
        for table in tables:
            call(python_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "type_name,period,unit,first,accepted",
    [
        (type_name, period, unit, first, accepted)
        for type_name, period in [("Date", "nonnegative"), ("Date32", "range")]
        for unit, first, accepted in [
            ("D", "numpy", True),
            ("s", "numpy", False),
            ("ms", "numpy", False),
            ("us", "numpy", False),
            ("ns", "numpy", False),
            ("D", "date", True),
            ("D", "datetime", False),
            ("s", "datetime", True),
            ("ms", "datetime", True),
            ("us", "datetime", True),
            ("ns", "datetime", False),
        ]
    ]
    + [("Date", "negative", "D", "numpy", False)],
)
def test_rust_numpy_datetime64_date_insert(client_factory, call, client_mode, unit, type_name, period, first, accepted):
    pytest.importorskip("numpy")
    if not NUMPY_SCALAR_DATE_SUB:
        if (type_name, period, unit, first) != ("Date", "nonnegative", "D", "numpy"):
            pytest.skip("NumPy 2.1 or later is required for date subtraction")
        accepted = False
    python_client = client_factory(native_codec="python")
    client = client_factory(native_codec="rust_strict")
    if period == "nonnegative":
        dates = ["1970-01-01", "2024-01-02", "2149-06-06"]
    elif period == "negative":
        dates = ["1969-12-31", "1900-01-01"]
    else:
        dates = ["1900-01-01", "1969-12-31", "1970-01-01", "2024-01-02", "2262-04-11"]
        if unit != "ns":
            dates.append("2299-12-31")
    values = [np.datetime64(value, unit) for value in dates]
    if first != "numpy":
        leading = datetime(2024, 1, 2) if first == "datetime" else date(2024, 1, 2)
        values = [leading, leading, *values]
        dates = ["2024-01-02", "2024-01-02", *dates]
    columns = ["id", "v", "a", "t", "at", "n"]
    schema = (
        f"id UInt8, v {type_name}, a Array({type_name}), t Tuple(UInt8, {type_name}), "
        f"at Array(Tuple(UInt8, {type_name})), n Nullable({type_name})"
    )
    rows = [[index, value, [value], (13, value), [(79, value)], value if index % 2 == 1 else None] for index, value in enumerate(values)]
    suffix = f"{client_mode}_{type_name}_{period}_{unit}_{first}"
    tables = [f"rc_np_date_reference_{suffix}", f"rc_np_date_actual_{suffix}"]
    results = []
    try:
        for writer, table in zip([python_client, client], tables):
            call(python_client.command, f"CREATE TABLE {table} ({schema}) ENGINE MergeTree ORDER BY id")
            if accepted:
                call(writer.insert, table, rows, column_names=columns)
                results.append(call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows)
                assert call(python_client.query, f"SELECT toString(v) FROM {table} ORDER BY id").result_rows == [(day,) for day in dates]
            else:
                if period == "negative":
                    error, match = (DataError, "value out of range") if writer is python_client else (DataError, "outside UInt16 range")
                elif writer is python_client:
                    error, match = TypeError, "unsupported operand type|ufunc 'subtract'"
                else:
                    error, match = DataError, "cannot be converted to Date"
                with pytest.raises(error, match=match):
                    call(writer.insert, table, rows, column_names=columns)
                assert call(python_client.command, f"SELECT count() FROM {table}") == 0
        if accepted:
            assert results[1] == results[0]
    finally:
        for table in tables:
            call(python_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("unit,aware,accepted", [("D", False, False), ("s", False, True), ("D", True, True), ("s", True, False)])
def test_rust_low_cardinality_numpy_date_after_datetime(client_factory, call, client_mode, unit, aware, accepted):
    pytest.importorskip("numpy")
    if not NUMPY_SCALAR_DATE_SUB:
        if (unit, aware) != ("D", True):
            pytest.skip("NumPy 2.1 or later is required for date subtraction")
        accepted = False
    python_client = client_factory(native_codec="python", settings={"allow_suspicious_low_cardinality_types": 1})
    client = client_factory(native_codec="rust_strict")
    leading = datetime(2024, 1, 2, tzinfo=timezone(timedelta(hours=5, minutes=30)) if aware else None)
    rows = [[0, leading], [1, np.datetime64("2024-01-04", unit)]]
    suffix = f"{client_mode}_{unit}_{int(aware)}"
    tables = [f"rc_lc_date_reference_{suffix}", f"rc_lc_date_actual_{suffix}"]
    results = []
    try:
        for writer, table in zip([python_client, client], tables):
            call(python_client.command, f"CREATE TABLE {table} (id UInt8, v LowCardinality(Date)) ENGINE MergeTree ORDER BY id")
            if accepted:
                call(writer.insert, table, rows, column_names=["id", "v"])
                results.append(call(python_client.query, f"SELECT toString(v) FROM {table} ORDER BY id").result_rows)
            else:
                error, match = (
                    (TypeError, "unsupported operand type|ufunc 'subtract'")
                    if writer is python_client
                    else (DataError, "cannot be converted to Date")
                )
                with pytest.raises(error, match=match):
                    call(writer.insert, table, rows, column_names=["id", "v"])
                assert call(python_client.command, f"SELECT count() FROM {table}") == 0
        if accepted:
            assert results[1] == results[0] == [("2024-01-02",), ("2024-01-04",)]
    finally:
        for table in tables:
            call(python_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "type_name,container,read_method,insert_method",
    [
        (type_name, container, "query_np", "insert")
        for type_name in ["Date", "Date32"]
        for container in [
            "Nullable({})",
            "Array({})",
            "Array(Nullable({}))",
            "Tuple({}, Int8)",
            "Array(Tuple({}, Int8))",
            "Map(String, {})",
            "LowCardinality({})",
            "LowCardinality(Nullable({}))",
        ]
    ]
    + [("DateTime64(9)", "Array(Nullable({}))", "query_df", method) for method in ["insert", "insert_df"]],
)
def test_rust_temporal_numpy_output_insert(client_factory, call, client_mode, type_name, container, read_method, insert_method):
    pytest.importorskip("numpy")
    if read_method == "query_df":
        pytest.importorskip("pandas")
    elif not NUMPY_SCALAR_DATE_SUB and (type_name, container) != ("Date", "Nullable({})"):
        pytest.skip("NumPy 2.1 or later is required for date subtraction")
    python_client = client_factory(native_codec="python", settings={"allow_suspicious_low_cardinality_types": 1})
    client = client_factory(native_codec="rust_strict")
    ch_type = container.format(type_name)
    expression = "toDate('2024-01-02')" if read_method == "query_np" else "toDateTime64('2024-01-02 03:04:05.123456789', 9)"
    if "Tuple" in container:
        expression = f"({expression}, toInt8(13))"
    if "Array" in container:
        expression = f"[{expression}]"
    if "Map" in container:
        expression = f"map('key_1', {expression})"
    query = f"SELECT CAST({expression}, '{ch_type}') AS v"
    data = call(getattr(python_client, read_method), query)
    suffix = "".join(character if character.isalnum() else "_" for character in f"{client_mode}_{read_method}_{insert_method}_{ch_type}")
    table = f"rc_numpy_output_{suffix}"
    query_formats = {"Date": "int", "Date32": "int", "DateTime64": "int"}
    expected = call(python_client.query, query, query_formats=query_formats).result_rows
    try:
        call(python_client.command, f"CREATE TABLE {table} (v {ch_type}) ENGINE Memory")
        method = getattr(client, insert_method)
        if read_method == "query_df" or NUMPY_SCALAR_DATE_SUB:
            call(method, table, data)
            assert call(python_client.query, f"SELECT * FROM {table}", query_formats=query_formats).result_rows == expected
        else:
            with pytest.raises(DataError, match="cannot be converted to Date"):
                call(method, table, data)
            assert call(python_client.command, f"SELECT count() FROM {table}") == 0
    finally:
        call(python_client.command, f"DROP TABLE IF EXISTS {table}")
