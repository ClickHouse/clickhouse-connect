import datetime
from decimal import Decimal
from uuid import UUID

import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver.exceptions import DataError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.tools.datagen import fixed_len_ascii_str


def test_block_size():
    data = [(1, (datetime.date(2020, 5, 2), datetime.datetime(2020, 5, 2, 10, 5, 2)))]
    ctx = InsertContext(
        "fake_table",
        ["key", "date_tuple"],
        [
            get_from_name("UInt64"),
            get_from_name("Tuple(Date, DateTime)"),
        ],
        data,
    )
    assert ctx.block_row_count == 262144

    data = [(x, fixed_len_ascii_str(400)) for x in range(5000)]
    ctx = InsertContext(
        "fake_table",
        ["key", "big_str"],
        [
            get_from_name("Int32"),
            get_from_name("String"),
        ],
        data,
    )
    assert ctx.block_row_count == 8192


def test_block_size_empty_array_sample():
    # An empty Array(Dynamic) row in the sample must not divide by zero.
    ctx = InsertContext(
        "fake_table",
        ["key", "dyn_array"],
        [
            get_from_name("UInt8"),
            get_from_name("Array(Dynamic)"),
        ],
        [(0, []), (1, [13, "user_1"])],
    )
    assert ctx.block_row_count > 0


def test_convert_pandas_enum_column_paths():
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    enum_type = get_from_name("Enum8('missing' = 0, 'one' = 1, 'two' = 2)")

    # NA-free int dtypes keep the vectorized object-array conversion.
    ctx = InsertContext("fake_table", ["e"], [enum_type], pd.DataFrame({"e": pd.Series([1, 2, 1], dtype="int64")}))
    column = ctx._block_columns[0]
    assert isinstance(column, np.ndarray)
    assert list(column) == [1, 2, 1]

    # Float dtypes take the per-row path that maps NaN to the zero code.
    ctx = InsertContext("fake_table", ["e"], [enum_type], pd.DataFrame({"e": [1.0, float("nan"), 2.0]}))
    column = ctx._block_columns[0]
    assert isinstance(column, list)
    assert column == [1, 0, 2]


@pytest.mark.parametrize("dtype", ["float32", "float64", "Float32", "Float64", "Int64"])
@pytest.mark.parametrize("type_name", ["Int32", "UInt64", "Nullable(Int32)", "Nullable(UInt64)"])
def test_convert_pandas_integer_missing_values(dtype, type_name):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([13, None, 79], dtype=dtype)})
    original = source.copy(deep=True)
    ctx = InsertContext("fake_table", ["value"], [get_from_name(type_name)], source)

    expected = [13, None, 79] if type_name.startswith("Nullable(") else [13, 0, 79]
    assert list(ctx._block_columns[0]) == expected
    pd.testing.assert_frame_equal(source, original)


@pytest.mark.parametrize("type_name", ["Int128", "UInt128", "Int256", "UInt256"])
def test_convert_pandas_wide_integer_keeps_missing(type_name):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([13, None, 79], dtype="Int64")})
    ch_type = get_from_name(type_name)
    ctx = InsertContext("fake_table", ["value"], [ch_type], source)

    assert list(ctx._block_columns[0]) == [13, None, 79]


@pytest.mark.parametrize("type_name", ["UUID", "LowCardinality(UUID)", "Nullable(UUID)", "LowCardinality(Nullable(UUID))"])
@pytest.mark.parametrize("representation", ["uuid", "str", "string"])
@pytest.mark.parametrize("position", [0, 1, 2, None], ids=["first", "middle", "last", "all_missing"])
@pytest.mark.parametrize("missing_name", ["none", "nan", "pd.NA"])
def test_convert_pandas_uuid_missing_values(type_name, representation, position, missing_name):
    pd = pytest.importorskip("pandas")
    missing = {"none": None, "nan": float("nan"), "pd.NA": pd.NA}[missing_name]
    uuid = UUID("1d439f79-c57d-5f23-52c6-ffccca93e1a9")
    value = uuid if representation == "uuid" else str(uuid)
    values = [value] * 3
    expected = [value] * 3
    if position is None:
        values = [missing] * 3
        expected = [None] * 3
    else:
        values[position] = missing
        expected[position] = None
    source = pd.DataFrame({"value": pd.Series(values, dtype="string" if representation == "string" else object)})
    original = source.copy(deep=True)
    ch_type = get_from_name(type_name)
    ctx = InsertContext("fake_table", ["value"], [ch_type], source)

    assert list(ctx._block_columns[0]) == expected
    dest = bytearray()
    ch_type.write_column(ctx._block_columns[0], dest, ctx)
    expected_dest = bytearray()
    ch_type.write_column(expected, expected_dest, ctx)
    assert dest == expected_dest
    pd.testing.assert_frame_equal(source, original)


@pytest.mark.parametrize("type_name", ["UUID", "LowCardinality(UUID)", "Nullable(UUID)", "LowCardinality(Nullable(UUID))"])
def test_convert_pandas_uuid_float64_missing_values(type_name):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([float("nan")] * 3, dtype="float64")})
    original = source.copy(deep=True)
    ch_type = get_from_name(type_name)
    ctx = InsertContext("fake_table", ["value"], [ch_type], source)
    assert list(ctx._block_columns[0]) == [None] * 3
    dest = bytearray()
    ch_type.write_column(ctx._block_columns[0], dest, ctx)
    expected = bytearray()
    ch_type.write_column([None] * 3, expected, ctx)
    assert dest == expected
    pd.testing.assert_frame_equal(source, original)


@pytest.mark.parametrize("missing", [None, float("nan"), Decimal("NaN")])
def test_convert_pandas_float_first_object_integer_missing(missing):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([13.0, missing, 79.0], dtype=object)})
    original = source.copy(deep=True)
    ctx = InsertContext("fake_table", ["value"], [get_from_name("Int32")], source)

    assert list(ctx._block_columns[0]) == [13.0, 0, 79.0]
    pd.testing.assert_frame_equal(source, original)


def test_convert_pandas_nan_first_object_integer_missing():
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([float("nan"), None, 79.25], dtype=object)})
    ch_type = get_from_name("Int32")
    ctx = InsertContext("fake_table", ["value"], [ch_type], source)
    dest = bytearray()
    ch_type.write_column(ctx._block_columns[0], dest, ctx)

    assert dest == bytes.fromhex("00000000 00000000 4f000000")


@pytest.mark.parametrize("values", [[13, None, 79], [None, 13.0, 79.0], [13.0, "pd.NA", 79.0]])
def test_convert_pandas_object_integer_keeps_rejected_missing(values):
    pd = pytest.importorskip("pandas")
    values = [pd.NA if value == "pd.NA" else value for value in values]
    source = pd.DataFrame({"value": pd.Series(values, dtype=object)})
    ch_type = get_from_name("Int32")
    with pytest.raises((DataError, TypeError)):
        ctx = InsertContext("fake_table", ["value"], [ch_type], source)
        ch_type.write_column(ctx._block_columns[0], bytearray(), ctx)


@pytest.mark.parametrize(
    "type_name, dtype, values, expected",
    [
        ("SimpleAggregateFunction(anyLast, Nullable(Int64))", "Int64", [13, None, 79], [13, None, 79]),
        ("SimpleAggregateFunction(anyLast, Nullable(Int32))", "Int64", [13, None, 79], [13, None, 79]),
        ("SimpleAggregateFunction(anyLast, Nullable(UInt8))", "Int64", [13, None, 79], [13, None, 79]),
        ("SimpleAggregateFunction(max, Nullable(Float64))", "float64", [1.5, None, 2.5], [1.5, None, 2.5]),
        ("SimpleAggregateFunction(max, Nullable(Float64))", "Float64", [13, None, 79], [13, None, 79]),
        (
            "SimpleAggregateFunction(anyLast, Nullable(FixedString(3)))",
            object,
            ["abc", None, "def"],
            ["abc", None, "def"],
        ),
        ("Nullable(SimpleAggregateFunction(anyLast, Int64))", "Int64", [13, None, 79], [13, None, 79]),
    ],
)
def test_convert_pandas_simple_aggregate_function_missing_values(type_name, dtype, values, expected):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series(values, dtype=dtype)})
    original = source.copy(deep=True)
    ch_type = get_from_name(type_name)
    ctx = InsertContext("fake_table", ["value"], [ch_type], source)

    assert list(ctx._block_columns[0]) == expected
    dest = bytearray()
    ch_type.write_column(ctx._block_columns[0], dest, ctx)
    expected_dest = bytearray()
    ch_type.write_column(expected, expected_dest, ctx)
    assert dest == expected_dest
    pd.testing.assert_frame_equal(source, original)


@pytest.mark.parametrize("type_name", ["SimpleAggregateFunction(sum, Int64)", "SimpleAggregateFunction(sum, UInt64)"])
def test_convert_pandas_simple_aggregate_function_non_nullable_fills_zero(type_name):
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([13.0, float("nan"), 79.0], dtype="float64")})
    original = source.copy(deep=True)
    ctx = InsertContext("fake_table", ["value"], [get_from_name(type_name)], source)

    assert list(ctx._block_columns[0]) == [13, 0, 79]
    pd.testing.assert_frame_equal(source, original)


def test_convert_pandas_simple_aggregate_function_float_to_int():
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.Series([13.0, 79.0], dtype="float64")})
    original = source.copy(deep=True)
    ctx = InsertContext(
        "fake_table",
        ["value"],
        [get_from_name("SimpleAggregateFunction(anyLast, Nullable(Int64))")],
        source,
    )

    assert list(ctx._block_columns[0]) == [13, 79]
    pd.testing.assert_frame_equal(source, original)


def test_convert_pandas_simple_aggregate_function_datetime_matches_nullable():
    pd = pytest.importorskip("pandas")
    source = pd.DataFrame({"value": pd.to_datetime(["2026-01-01", None])})
    saf_ctx = InsertContext(
        "fake_table",
        ["value"],
        [get_from_name("SimpleAggregateFunction(anyLast, Nullable(DateTime))")],
        source,
    )
    plain_ctx = InsertContext("fake_table", ["value"], [get_from_name("Nullable(DateTime)")], source)

    assert list(saf_ctx._block_columns[0]) == list(plain_ctx._block_columns[0])


@pytest.mark.parametrize("column_oriented", [False, True])
def test_convert_numpy_datetime64_2d_keeps_orientation(column_oriented):
    np = pytest.importorskip("numpy")
    types = [get_from_name("Date"), get_from_name("DateTime64(3)")]
    values = np.array(["2024-05-06T07:08:09.123456789", "1969-12-31T23:59:59.999999"], dtype="datetime64[ns]")
    ctx = InsertContext("fake_table", ["d", "dt64"], types, column_oriented=column_oriented)
    ctx.data = np.stack([values, values]) if column_oriented else np.stack([values, values], axis=1)
    expected_columns = [[19849, -1], [1714979289123, -1]]
    if column_oriented:
        assert ctx._block_columns == expected_columns
    else:
        assert ctx._block_rows == [list(row) for row in zip(*expected_columns)]
    assert ctx.column_oriented is column_oriented

    with pytest.raises(ProgrammingError, match="column count"):
        ctx.data = np.stack([values] * 3) if column_oriented else np.stack([values] * 3, axis=1)


def test_convert_numpy_datetime64_3d_array_column():
    np = pytest.importorskip("numpy")
    values = np.array([[[0, 1, 2]], [[3, 4, 5]]], dtype="datetime64[s]")
    ctx = InsertContext("fake_table", ["a"], [get_from_name("Array(DateTime)")], values)
    assert ctx._block_rows == [[[0, 1, 2]], [[3, 4, 5]]]
