import sys
import warnings
from array import array
from types import SimpleNamespace

import pytest

from clickhouse_connect.datatypes.dynamic import typed_variant
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.datatypes.temporal import Time64
from clickhouse_connect.driver import rustnumpy
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.query import QueryContext

_COMPOUND_JSON_CELL = b"\x1e\x01\x03\x01\x02\x03"
_JSON_VALUE = {"shared": _COMPOUND_JSON_CELL, "typed_raw": b"\x01\x0d", "plain": "user_1"}
_DECODED_JSON_VALUE = {"shared": [1, 2, 3], "typed_raw": b"\x01\x0d", "plain": "user_1"}


@pytest.mark.parametrize(
    ("type_name", "column", "expected"),
    [
        ("JSON", [_JSON_VALUE], [_DECODED_JSON_VALUE]),
        ("Nullable(JSON)", [None, _JSON_VALUE], [None, _DECODED_JSON_VALUE]),
        ("Array(JSON)", [[_JSON_VALUE]], [[_DECODED_JSON_VALUE]]),
        (
            "Tuple(JSON, FixedString(3))",
            [(_JSON_VALUE, b"raw")],
            [(_DECODED_JSON_VALUE, b"raw")],
        ),
        (
            "Tuple(payload JSON, raw FixedString(3))",
            [{"payload": _JSON_VALUE, "raw": b"raw"}],
            [{"payload": _DECODED_JSON_VALUE, "raw": b"raw"}],
        ),
        ("Map(String, JSON)", [{"value": _JSON_VALUE}], [{"value": _DECODED_JSON_VALUE}]),
        (
            "Nested(payload JSON, raw FixedString(3))",
            [[{"payload": _JSON_VALUE, "raw": b"raw"}]],
            [[{"payload": _DECODED_JSON_VALUE, "raw": b"raw"}]],
        ),
        ("Variant(JSON, String)", [_JSON_VALUE, "plain"], [_DECODED_JSON_VALUE, "plain"]),
        ("Variant(Array(JSON), String)", [[_JSON_VALUE], "plain"], [[_DECODED_JSON_VALUE], "plain"]),
        (
            "Variant(JSON, Map(String, FixedString(3)))",
            [typed_variant(_JSON_VALUE, "JSON"), typed_variant({"raw": b"raw"}, "Map(String, FixedString(3))")],
            [typed_variant(_DECODED_JSON_VALUE, "JSON"), typed_variant({"raw": b"raw"}, "Map(String, FixedString(3))")],
        ),
    ],
)
def test_normalize_json_shared_column_compound_matrix(type_name, column, expected):
    result = rustnumpy._normalize_json_shared_column(get_from_name(type_name), column, QueryContext())

    assert result == expected


def test_normalize_json_shared_column_preserves_non_json_container():
    column = array("Q", [13, 79])

    result = rustnumpy._normalize_json_shared_column(get_from_name("UInt64"), column, QueryContext())

    assert result is column


def _scalar_buffer_batch(kind, data, length, validity=None, null_count=0, byteorder="little"):
    column = SimpleNamespace(kind=kind, values=data, length=length, byteorder=byteorder, validity=validity, null_count=null_count)
    return SimpleNamespace(column_buffers=lambda _index: [column])


def test_bfloat16_converter_widens_fixed_binary_words():
    np = pytest.importorskip("numpy")
    batch = _scalar_buffer_batch("bfloat16", b"\x8c\x3f\x8c\xbf\x50\x41", 3)
    converter = rustnumpy._build_converter(get_from_name("BFloat16"), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)

    assert converter.needs_arrow is False
    assert result.dtype == np.dtype("float32")
    np.testing.assert_array_equal(result, np.array([1.09375, -1.09375, 13.0], dtype="float32"))


def test_bfloat16_converter_honors_buffer_view_and_nulls():
    np = pytest.importorskip("numpy")
    source = b"\x00\x00\x8c\x3f\x00\x00\x8c\xbf"
    batch = _scalar_buffer_batch("bfloat16", memoryview(source)[2:], 3, b"\x05", 1)
    converter = rustnumpy._build_converter(get_from_name("Nullable(BFloat16)"), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)

    assert result.dtype == np.dtype("float32")
    assert result[0] == np.float32(1.09375)
    assert np.isnan(result[1])
    assert result[2] == np.float32(-1.09375)


def test_simple_agg_bfloat16_routes_to_fast_converter():
    np = pytest.importorskip("numpy")
    batch = _scalar_buffer_batch("bfloat16", b"\x8c\x3f\x50\x41", 2)
    converter = rustnumpy._build_converter(get_from_name("SimpleAggregateFunction(anyLast, BFloat16)"), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)

    assert converter.needs_arrow is False
    assert result.dtype == np.dtype("float32")
    np.testing.assert_array_equal(result, np.array([1.09375, 13.0], dtype="float32"))


def test_bfloat16_converter_empty_and_all_null():
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    batch = _scalar_buffer_batch("bfloat16", b"", 0)
    converter = rustnumpy._build_converter(get_from_name("Nullable(BFloat16)"), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)
    assert result.dtype == np.dtype("float32")
    assert len(result) == 0

    batch = _scalar_buffer_batch("bfloat16", b"\x00" * 4, 2, b"\x00", 2)
    result = converter(None, batch, 0)
    assert result.dtype == np.dtype("float32")
    assert np.isnan(result).all()

    extended_context = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)
    converter = rustnumpy._build_converter(get_from_name("Nullable(BFloat16)"), extended_context)
    result = converter(None, batch, 0)
    assert str(result.dtype) == "Float32"
    assert list(result) == [pd.NA, pd.NA]


def test_nullable_bfloat16_extended_converter_returns_pandas_float32():
    pd = pytest.importorskip("pandas")
    batch = _scalar_buffer_batch("bfloat16", b"\x8c\x3f\x00\x00\x8c\xbf", 3, b"\x05", 1)
    context = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)
    converter = rustnumpy._build_converter(get_from_name("Nullable(BFloat16)"), context)
    result = converter(None, batch, 0)

    assert str(result.dtype) == "Float32"
    assert list(result) == [pd.Float32Dtype().type(1.09375), pd.NA, pd.Float32Dtype().type(-1.09375)]


@pytest.mark.parametrize(
    "type_name", ["IntervalYear", "IntervalSecond", "IntervalMillisecond", "IntervalMicrosecond", "IntervalNanosecond"]
)
def test_interval_converter_returns_raw_int64_counts(type_name):
    np = pytest.importorskip("numpy")
    values = np.array([-13, 0, 79], dtype="int64")
    batch = _scalar_buffer_batch("int64", values.tobytes(), 3, byteorder=sys.byteorder)
    converter = rustnumpy._build_converter(get_from_name(type_name), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)

    assert converter.needs_arrow is False
    assert result.dtype == np.dtype("int64")
    np.testing.assert_array_equal(result, values)


@pytest.mark.parametrize("type_name", ["IntervalYear", "IntervalDay", "IntervalSecond", "IntervalNanosecond"])
def test_nullable_interval_extended_dtype_returns_pandas_int64(type_name):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    batch = _scalar_buffer_batch("int64", np.array([-13, 0, 79], dtype="int64").tobytes(), 3, b"\x05", 1, byteorder=sys.byteorder)
    context = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)
    converter = rustnumpy._build_converter(get_from_name(f"Nullable({type_name})"), context)
    result = converter(None, batch, 0)

    assert converter.needs_arrow is False
    assert str(result.dtype) == "Int64"
    assert list(result) == [-13, pd.NA, 79]


_NATIVE_TIME_CASES = [
    ("Time", "timedelta64[s]", [-5, 0, 90_000]),
    ("Time64(0)", "timedelta64[s]", [-5, 0, 3_723]),
    ("Time64(3)", "timedelta64[ms]", [-5_500, 0, 3_723_123]),
    ("Time64(6)", "timedelta64[us]", [-5_500_000, 1, 3_723_123_456]),
    ("Time64(9)", "timedelta64[ns]", [-5_500_000_000, 1, 3_723_123_456_789]),
]


def _native_time_batch(np, type_name, ticks):
    wire_dtype = "int32" if type_name == "Time" else "int64"
    wire_values = np.array(ticks, dtype=wire_dtype)
    return wire_values, _scalar_buffer_batch(wire_dtype, memoryview(wire_values), len(ticks), byteorder=sys.byteorder)


@pytest.mark.parametrize(("type_name", "dtype", "ticks"), _NATIVE_TIME_CASES)
def test_time_converter_uses_native_timedelta_dtype(type_name, dtype, ticks):
    np = pytest.importorskip("numpy")
    wire_values, batch = _native_time_batch(np, type_name, ticks)

    result = rustnumpy._make_time_convert(get_from_name(type_name))(None, batch, 0)

    assert result.dtype == np.dtype(dtype)
    np.testing.assert_array_equal(result, np.array(ticks, dtype=dtype))
    assert np.shares_memory(result, wire_values) is (type_name != "Time")


@pytest.mark.parametrize(("type_name", "dtype", "ticks"), _NATIVE_TIME_CASES)
def test_time_converter_pandas_exit_keeps_native_timedelta_dtype(type_name, dtype, ticks):
    np = pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    _, batch = _native_time_batch(np, type_name, ticks)

    pandas_result = rustnumpy._make_time_convert(get_from_name(type_name), as_pandas=True)(None, batch, 0)

    # The Python codec keeps the wire unit for non-nullable Time columns in every pandas
    # version, so the pandas exit must not coerce.
    assert pandas_result.dtype == np.dtype(dtype)
    np.testing.assert_array_equal(pandas_result, np.array(ticks, dtype=dtype))


@pytest.mark.parametrize(
    ("type_name", "dtype"),
    [
        ("Nullable(Time)", "timedelta64[s]"),
        ("Nullable(Time64(0))", "timedelta64[s]"),
        ("Nullable(Time64(3))", "timedelta64[ms]"),
        ("Nullable(Time64(6))", "timedelta64[us]"),
        ("Nullable(Time64(9))", "timedelta64[ns]"),
    ],
)
def test_nullable_time_converter_uses_nat(type_name, dtype):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    ch_type = get_from_name(type_name)
    wire_dtype = "int32" if type_name == "Nullable(Time)" else "int64"
    wire_values = np.array([-5, 0, 79], dtype=wire_dtype)
    batch = _scalar_buffer_batch(wire_dtype, memoryview(wire_values), 3, b"\x05", 1, byteorder=sys.byteorder)

    result = rustnumpy._make_time_convert(ch_type, as_pandas=True, use_extended_dtypes=True)(None, batch, 0)
    default_result = rustnumpy._make_time_convert(ch_type, as_pandas=True)(None, batch, 0)

    assert result.dtype == np.dtype(dtype)
    np.testing.assert_array_equal(result, np.array([-5, "NaT", 79], dtype=dtype))
    # The Python codec's nullable path hands the DataFrame constructor an object array, which
    # pandas < 3 infers as timedelta64[ns] and pandas >= 3 keeps at the scalar unit.
    default_dtype = "timedelta64[ns]" if int(pd.__version__.split(".", 1)[0]) < 3 else dtype
    assert default_result.dtype == np.dtype(default_dtype)
    np.testing.assert_array_equal(default_result, np.array([-5, "NaT", 79], dtype=dtype).astype(default_dtype))


def test_nullable_time64_query_np_preserves_nanosecond_scalars():
    np = pytest.importorskip("numpy")
    ch_type = get_from_name("Nullable(Time64(9))")
    wire_values = np.array([-1, 0, 1], dtype="int64")
    batch = _scalar_buffer_batch("int64", memoryview(wire_values), 3, b"\x05", 1, byteorder=sys.byteorder)

    result = rustnumpy._make_time_convert(ch_type)(None, batch, 0)

    assert isinstance(result, list)
    assert isinstance(result[0], np.timedelta64)
    assert result == [np.timedelta64(-1, "ns"), None, np.timedelta64(1, "ns")]


@pytest.mark.parametrize(
    ("type_name", "rows", "unit"),
    [
        ("Array(Time)", [[], [-5], [13, 79]], "s"),
        ("Array(Time64(0))", [[], [-5], [13, 79]], "s"),
        ("Array(Time64(3))", [[], [-5], [13, 79]], "ms"),
        ("Array(Time64(6))", [[], [-5], [13, 79]], "us"),
        ("Array(Time64(9))", [[], [-5], [13, 79]], "ns"),
        ("Array(Array(Time))", [[[13], []], [[-5, 79]]], "s"),
    ],
)
def test_array_time_converter_slices_flat_values(type_name, rows, unit):
    np = pytest.importorskip("numpy")
    ch_type = get_from_name(type_name)
    depth, leaf = rustnumpy._array_time_leaf(ch_type)
    batch = _array_buffer_batch(rows, depth, "int64" if isinstance(leaf, Time64) else "int32")
    context = QueryContext(use_numpy=True)

    result = rustnumpy._make_array_time_convert(leaf, depth, context)(None, batch, 0)

    def expect(node):
        if isinstance(node, int):
            return np.timedelta64(node, unit)
        return [expect(value) for value in node]

    assert result == expect(rows)
    assert all(isinstance(row, list) for row in result)


def _array_buffer_batch(rows, depth, kind):
    np = pytest.importorskip("numpy")

    def descriptor(values, level):
        if level:
            offsets = np.array([0, *np.cumsum([len(row) for row in values])], dtype="int64")
            return SimpleNamespace(offsets=memoryview(offsets), child=descriptor([value for row in values for value in row], level - 1))
        data = np.array([0 if value is None else value for value in values], dtype=kind)
        valid = np.array([value is not None for value in values], dtype="uint8")
        return _scalar_buffer_batch(
            kind, memoryview(data), len(values), np.packbits(valid, bitorder="little"), len(values) - int(valid.sum()), sys.byteorder
        ).column_buffers(0)[0]

    column = descriptor(rows, depth)
    return SimpleNamespace(column_buffers=lambda _index: [column])


def test_array_nullable_time_converter_null_policy():
    np = pytest.importorskip("numpy")
    ch_type = get_from_name("Array(Nullable(Time64(9)))")
    depth, leaf = rustnumpy._array_time_leaf(ch_type)
    batch = _array_buffer_batch([[None, 1], [-1]], depth, "int64")

    np_context = QueryContext(use_numpy=True)
    result = rustnumpy._make_array_time_convert(leaf, depth, np_context)(None, batch, 0)
    assert result == [[None, np.timedelta64(1, "ns")], [np.timedelta64(-1, "ns")]]

    ext_context = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)
    result = rustnumpy._make_array_time_convert(leaf, depth, ext_context)(None, batch, 0)
    assert np.isnat(result[0][0])
    assert result[0][0].dtype == np.dtype("timedelta64[ns]")
    assert result[0][1] == np.timedelta64(1, "ns")


@pytest.mark.parametrize(
    "type_name",
    [
        "Time64(2)",
        "Nullable(Time64(2))",
        "Array(Time64(2))",
        "Tuple(Time64(2), Nullable(Time64(2)))",
        "Map(String, Time64(2))",
        "Nested(v Time64(2))",
        "Variant(String, Time64(2))",
        "JSON(`v` Time64(2))",
    ],
)
@pytest.mark.parametrize("as_pandas", [False, True])
def test_time64_unsupported_numpy_scale_raises_programming_error(type_name, as_pandas):
    context = QueryContext(use_numpy=True, as_pandas=as_pandas)

    with pytest.raises(ProgrammingError, match=r"Cannot use .*Time64\(2\).* as a numpy or Pandas datatype"):
        rustnumpy._build_converter(get_from_name(type_name), context)


@pytest.mark.parametrize("byteorder,prefix", [("little", "<"), ("big", ">")])
def test_low_card_time_converter_decodes_dictionary(byteorder, prefix):
    np = pytest.importorskip("numpy")
    ch_type = get_from_name("LowCardinality(Nullable(Time))")
    indices = np.array([2, 0, 1], dtype=f"{prefix}i4")
    dictionary = np.array([0, 13, -5], dtype=f"{prefix}i4")
    child = _scalar_buffer_batch("int32", memoryview(dictionary), 3, byteorder=byteorder).column_buffers(0)[0]
    column = SimpleNamespace(values=memoryview(indices), byteorder=byteorder, length=3, child=child, validity=b"\x05", null_count=1)
    batch = SimpleNamespace(column_buffers=lambda _index: [column])

    result = rustnumpy._make_low_card_time_convert(ch_type, as_pandas=False)(None, batch, 0)
    assert result == [np.timedelta64(-5, "s"), None, np.timedelta64(13, "s")]

    values = rustnumpy._make_low_card_time_convert(ch_type, as_pandas=True)(None, batch, 0)
    assert values.dtype == np.dtype("timedelta64[s]")
    np.testing.assert_array_equal(values, np.array([-5, "NaT", 13], dtype="timedelta64[s]"))


@pytest.mark.parametrize("type_name,expected_type", [("Int8", "int8"), ("UInt64", "uint64"), ("Float32", "float32"), ("Bool", "bool")])
def test_leaf_materializer_preserves_numpy_scalar_width(type_name, expected_type):
    np = pytest.importorskip("numpy")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True))
    result = materialize(type_name, [False, True] if type_name == "Bool" else [13, 79], "native")
    assert all(type(value) is np.dtype(expected_type).type for value in result)


@pytest.mark.parametrize(
    "type_name,kind,values",
    [
        ("Int8", "int8", [-13, 79]),
        ("UInt64", "uint64", [13, 2**64 - 1]),
        ("Float32", "float32", [1.5, -2.25]),
        ("Float64", "float64", [1.5, -2.25]),
        ("Date", "uint16", [0, 13]),
        ("Date32", "int32", [-13, 79]),
        ("DateTime", "uint32", [13, 79]),
        ("DateTime64(9)", "int64", [-1, 1700000000123456789]),
        ("Time", "int32", [-13, 79]),
        ("Time64(9)", "int64", [-1, 13]),
        ("SimpleAggregateFunction(anyLast, Int64)", "int64", [-13, 79]),
    ],
)
@pytest.mark.parametrize("as_pandas", [False, True])
def test_leaf_materializer_buffer_matches_object_values(type_name, kind, values, as_pandas):
    np = pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, as_pandas=as_pandas, use_extended_dtypes=as_pandas))
    payload = np.array(values, dtype=kind).tobytes()
    actual = materialize(type_name, (kind, payload, len(values)), "native_buffer")
    expected = materialize(type_name, values, "native")
    np.testing.assert_array_equal(actual, expected)
    assert [type(value) for value in actual] == [type(value) for value in expected]


@pytest.mark.parametrize("storage", ["python", "pyarrow"])
@pytest.mark.parametrize("use_none", [False, True])
def test_leaf_materializer_string_extended_matches_scalar_values(storage, use_none):
    pd = pytest.importorskip("pandas")
    if storage == "pyarrow":
        pytest.importorskip("pyarrow")
    context = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True, use_none=use_none, max_str_len=3)
    materialize = rustnumpy._make_leaf_materializer(context)
    with pd.option_context("mode.string_storage", storage):
        result = materialize("Nullable(String)", ["user_1", None, "ff"], "native")
        assert result[0] == "user_1"
        assert type(result[0]) is str
        assert result[1] is pd.NA if use_none else result[1] == ""
        assert result[2] == "ff"


@pytest.mark.parametrize("type_name", ["Nullable(Float32)", "Nullable(Float64)"])
def test_leaf_materializer_nullable_float_uses_python_scalars(type_name):
    pd = pytest.importorskip("pandas")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True))
    result = materialize(type_name, [1.5, None], "native")
    assert type(result[0]) is float
    assert type(result[1]) is float
    assert pd.isna(result[1])


def test_leaf_materializer_unwraps_simple_aggregate_function():
    pd = pytest.importorskip("pandas")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True))
    result = materialize("SimpleAggregateFunction(max, Nullable(String))", ["user_1", None], "native")
    assert result[0] == "user_1"
    assert result[1] is pd.NA


@pytest.mark.parametrize("storage", ["dynamic_shared", "json_shared"])
def test_leaf_materializer_shared_values_use_binary_decoder(storage):
    np = pytest.importorskip("numpy")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, max_str_len=3))
    result = materialize("Dynamic", [b"\x1e\x01\x02\x0d\x4f"], storage)
    assert result == [[13, 79]]
    assert all(type(value) is np.uint8 for value in result[0])


def test_leaf_materializer_keeps_shared_origin_fallbacks():
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True))
    assert materialize("Dynamic", [b"plain"], "dynamic_shared") == ["plain"]
    assert materialize("JSON", [b"plain"], "json_shared") == [b"plain"]


@pytest.mark.parametrize("as_pandas", [False, True])
def test_leaf_materializer_datetime64_keeps_raw_nanoseconds(as_pandas):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, as_pandas=as_pandas, use_extended_dtypes=as_pandas))
    result = materialize("Nullable(DateTime64(9, 'America/Denver'))", [-1, 1700000000123456789, None], "native")
    if as_pandas:
        assert result[0].value == -1
        assert result[1].value == 1700000000123456789
        assert str(result[1].tz) == "America/Denver"
        assert result[2] is pd.NaT
    else:
        assert result[:2] == [np.datetime64(-1, "ns"), np.datetime64(1700000000123456789, "ns")]
        assert result[2] is None


class _ColBatch:
    """Mock ColBatch exposing the python-object exit."""

    def __init__(self, columns):
        self._columns = columns

    def column_data(self, index, *, leaf_materializer=None):
        if leaf_materializer is None:
            return list(self._columns[index])
        return list(
            leaf_materializer("Nullable(String)" if None in self._columns[index] else "String", list(self._columns[index]), "native")
        )


def _extended_pandas_context():
    return QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)


@pytest.mark.parametrize("storage", ["python", "pyarrow"])
def test_string_converter_extended_pandas_uses_selected_storage(storage):
    pa = pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    values = ["a", "", "\u00e9", "b" * 40]
    with pd.option_context("mode.string_storage", storage):
        converter = rustnumpy._build_converter(get_from_name("String"), _extended_pandas_context())
        assert converter.needs_arrow is True
        result = converter(pa.table({"c": pa.array(values)}), _ColBatch([values]), 0)
        pd.testing.assert_extension_array_equal(result, pd.array(values, dtype=pd.StringDtype()))


@pytest.mark.parametrize("storage", ["python", "pyarrow"])
@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("invalid_utf8", [False, True])
def test_string_converter_storage_option_changes(storage, nullable, invalid_utf8):
    pa = pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    values = ["ff" if invalid_utf8 else "user_1", "", None if nullable else "user_2"]
    if invalid_utf8:
        binary = pa.array([b"\xff", b"", None if nullable else b"user_2"], type=pa.binary())
        column = pa.Array.from_buffers(pa.string(), len(binary), binary.buffers(), null_count=binary.null_count)
    else:
        column = pa.array(values, type=pa.string())
    with pd.option_context("mode.string_storage", storage):
        converter = rustnumpy._build_converter(get_from_name("Nullable(String)" if nullable else "String"), _extended_pandas_context())
    later_storage = "pyarrow" if storage == "python" else "python"
    with pd.option_context("mode.string_storage", later_storage):
        result = converter(pa.table({"c": column}), _ColBatch([values]), 0)
        # The existing invalid-UTF8 fallback finalizes objects with the current option.
        expected_storage = later_storage if invalid_utf8 else storage
        pd.testing.assert_extension_array_equal(result, pd.array(values, dtype=pd.StringDtype(storage=expected_storage)))


def test_nullable_string_converter_extended_pandas_uses_na():
    pa = pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    values = ["a", None, "", "b"]
    with pd.option_context("mode.string_storage", "pyarrow"):
        converter = rustnumpy._build_converter(get_from_name("Nullable(String)"), _extended_pandas_context())
        assert converter.needs_arrow is True
        result = converter(pa.table({"c": pa.array(values)}), _ColBatch([values]), 0)
        pd.testing.assert_extension_array_equal(result, pd.array(values, dtype=pd.StringDtype()))


def test_string_converter_invalid_utf8_falls_back_to_object_exit():
    pa = pytest.importorskip("pyarrow")
    pd = pytest.importorskip("pandas")
    binary = pa.array([b"\xff", b"ok"], type=pa.binary())
    forged = pa.Array.from_buffers(pa.string(), len(binary), binary.buffers(), null_count=0)
    # The binding renders invalid UTF-8 as hex, so the object exit sees these values.
    with pd.option_context("mode.string_storage", "pyarrow"):
        converter = rustnumpy._build_converter(get_from_name("String"), _extended_pandas_context())
        result = converter(pa.table({"c": forged}), _ColBatch([["ff", "ok"]]), 0)
        pd.testing.assert_extension_array_equal(result, pd.array(["ff", "ok"], dtype=pd.StringDtype()))


@pytest.mark.parametrize(
    ("type_name", "context"),
    [
        ("String", QueryContext(use_numpy=True)),
        ("String", QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=False)),
        ("LowCardinality(String)", QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)),
        ("FixedString(3)", QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)),
    ],
    ids=["numpy", "pandas_plain", "low_card", "fixed_string"],
)
def test_string_converter_other_outputs_keep_object_exit(type_name, context):
    assert rustnumpy._build_converter(get_from_name(type_name), context).needs_arrow is False


@pytest.mark.parametrize("type_name", ["DateTime64", "Time64"])
@pytest.mark.parametrize("scale", [1, 2, 4, 5, 7, 8])
@pytest.mark.parametrize("wrapper", ["{}", "SimpleAggregateFunction(anyLast, {})", "Nullable(SimpleAggregateFunction(anyLast, {}))"])
def test_scalar_temporal_buffers_reject_unsupported_precision(type_name, scale, wrapper):
    declared = wrapper.format(f"{type_name}({scale})")
    with pytest.raises(ProgrammingError, match="Cannot use .* as a numpy or Pandas datatype"):
        rustnumpy._build_converter(get_from_name(declared), QueryContext(use_numpy=True))


@pytest.mark.parametrize("scale", [1, 2, 4, 5, 7, 8])
@pytest.mark.parametrize(
    "wrapper",
    [
        "Nullable({})",
        "SimpleAggregateFunction(anyLast, Nullable({}))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, Nullable({})))",
        "SimpleAggregateFunction(anyLast, Nullable(SimpleAggregateFunction(anyLast, {})))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, {}))",
    ],
)
@pytest.mark.parametrize("as_pandas,extended", [(False, False), (True, False), (True, True)])
def test_nullable_and_alias_datetime64_reject_unsupported_precision(scale, wrapper, as_pandas, extended):
    ch_type = get_from_name(wrapper.format(f"DateTime64({scale})"))
    context = QueryContext(use_numpy=True, as_pandas=as_pandas, use_extended_dtypes=extended)
    with pytest.raises(ProgrammingError, match="Cannot use .* as a numpy or Pandas datatype"):
        rustnumpy._build_converter(ch_type, context)


@pytest.mark.parametrize(
    "type_name,needs_arrow",
    [
        ("Date", False),
        ("DateTime64(9)", False),
        ("Time64(9)", False),
        ("Array(Time64(9))", False),
        ("LowCardinality(Time)", False),
        ("LowCardinality(DateTime)", False),
        ("Tuple(DateTime64(9))", False),
        ("Array(Tuple(Time64(9)))", False),
    ],
)
def test_scalar_temporal_dispatch_boundaries(type_name, needs_arrow):
    converter = rustnumpy._build_converter(get_from_name(type_name), QueryContext(use_numpy=True))
    assert converter.needs_arrow is needs_arrow


@pytest.mark.parametrize("type_name", ["Date", "Date32", "DateTime", "DateTime64(0)", "DateTime64(3)", "DateTime64(6)"])
@pytest.mark.parametrize("wrapper", ["LowCardinality(Nullable({}))", "Array(Nullable({}))", "Tuple(Nullable({}))"])
@pytest.mark.parametrize("as_pandas,extended", [(False, False), (True, False), (True, True)])
def test_nested_and_low_card_nullable_temporals_keep_object_exit(monkeypatch, type_name, wrapper, as_pandas, extended):
    ch_type = get_from_name(wrapper.format(type_name))
    marker = object()
    monkeypatch.setattr(rustnumpy, "_make_object_convert", lambda _type, _context: lambda *_args: marker)
    context = QueryContext(use_numpy=True, as_pandas=as_pandas, use_extended_dtypes=extended)
    converter = rustnumpy._build_converter(ch_type, context)
    assert not converter.needs_arrow
    assert converter(None, None, 0) is marker


@pytest.mark.parametrize("byteorder,prefix", [("little", "<"), ("big", ">")])
@pytest.mark.parametrize(
    "type_name,kind,ticks",
    [
        ("Date", "uint16", [0, 13, 2**16 - 1]),
        ("Date32", "int32", [-(2**31), 13, 2**31 - 1]),
        ("DateTime", "uint32", [0, 13, 2**32 - 1]),
        ("DateTime64(9)", "int64", [-(2**63), -1, 2**63 - 1]),
        ("Time", "int32", [-(2**31), 13, 2**31 - 1]),
        ("Time64(9)", "int64", [-(2**63), -1, 2**63 - 1]),
        ("Nullable(Time64(9))", "int64", [-(2**63), -1, 2**63 - 1]),
    ],
)
def test_scalar_temporal_buffers_byteorder(type_name, kind, ticks, byteorder, prefix):
    np = pytest.importorskip("numpy")
    ch_type = get_from_name(type_name)
    values = np.array(ticks, dtype=np.dtype(kind).newbyteorder(prefix))
    batch = _scalar_buffer_batch(kind, values.tobytes(), len(ticks), byteorder=byteorder)
    converter = rustnumpy._build_converter(ch_type, QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True))
    result = converter(None, batch, 0)
    expected = np.array(ticks, dtype=ch_type.np_type)
    if type_name in ("Date", "Date32"):
        expected = expected.astype("datetime64[s]")
    np.testing.assert_array_equal(result, expected)
    assert result.dtype.byteorder == "="


@pytest.mark.filterwarnings("error::DeprecationWarning")
@pytest.mark.parametrize(
    "declared,kind",
    [(f"Nullable({name})", "int32" if name == "Time" else "int64") for name in ["Time", "Time64(0)", "Time64(3)", "Time64(6)", "Time64(9)"]]
    + [
        (f"Nullable(SimpleAggregateFunction(anyLast, {name}))", kind)
        for name, kind in [("Date", "uint16"), ("Date32", "int32"), ("DateTime", "uint32"), ("Time", "int32")]
        + [(f"DateTime64({scale})", "int64") for scale in (0, 3, 6, 9)]
        + [(f"Time64({scale})", "int64") for scale in (0, 3, 6, 9)]
    ],
)
def test_nullable_temporal_nat_keeps_declared_unit(declared, kind):
    np = pytest.importorskip("numpy")
    values = np.array([13, 0, 79], dtype=kind)
    batch = _scalar_buffer_batch(kind, memoryview(values), 3, b"\x05", 1, byteorder=sys.byteorder)
    ch_type = get_from_name(declared)
    converter = rustnumpy._build_converter(ch_type, QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True))
    result = converter(None, batch, 0)
    expected = np.array([13, "NaT", 79], dtype=ch_type.np_type)
    if expected.dtype == np.dtype("datetime64[D]"):
        expected = expected.astype("datetime64[s]")
    assert result.dtype == expected.dtype
    np.testing.assert_array_equal(result, expected)


@pytest.mark.parametrize("byteorder,prefix", [("little", "<"), ("big", ">")])
def test_nullable_datetime64_numpy_buffer_byteorder(monkeypatch, byteorder, prefix):
    np = pytest.importorskip("numpy")
    values = np.array([-123456789, 0, 1714979289123456789], dtype=f"{prefix}i8")
    batch = _scalar_buffer_batch("int64", values.tobytes(), 3, b"\x05", 1, byteorder=byteorder)
    monkeypatch.setattr(rustnumpy.options, "pd", None)
    monkeypatch.setattr(rustnumpy.options, "arrow", None)
    converter = rustnumpy._build_converter(get_from_name("Nullable(DateTime64(9))"), QueryContext(use_numpy=True))
    result = converter(None, batch, 0)
    assert result == [np.datetime64(-123456789, "ns"), None, np.datetime64(1714979289123456789, "ns")]
    assert result[0].dtype.byteorder == "="


@pytest.mark.parametrize("scale", [1, 2, 4, 5, 7, 8])
@pytest.mark.parametrize("wrapper", ["Array({})", "Array(Array(Nullable({})))", "SimpleAggregateFunction(anyLast, Array({}))"])
def test_array_time_buffers_reject_unsupported_precision(scale, wrapper):
    declared = wrapper.format(f"Time64({scale})")
    with pytest.raises(ProgrammingError, match="Cannot use .* as a numpy or Pandas datatype"):
        rustnumpy._build_converter(get_from_name(declared), QueryContext(use_numpy=True))


@pytest.mark.parametrize(
    "declared",
    [
        "Array(SimpleAggregateFunction(anyLast, Time64(9)))",
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, Array(Time)))",
        "Array(LowCardinality(Time))",
        "Tuple(Time64(9))",
        "Map(String, Time)",
        "Nested(v Time64(9))",
        "LowCardinality(Time64(9))",
        "LowCardinality(DateTime)",
    ],
)
def test_container_time_buffer_scope_keeps_object_routes(monkeypatch, declared):
    marker = object()
    monkeypatch.setattr(rustnumpy, "_make_object_convert", lambda *_args: lambda *_args: marker)
    converter = rustnumpy._build_converter(get_from_name(declared), QueryContext(use_numpy=True))
    assert not converter.needs_arrow
    assert converter(None, None, 0) is marker


def test_nullable_noop_policy_retains_input_list():
    values = [13, None, 79]
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True))
    assert materialize("Nullable(Int64)", values, "native") is values
    with pytest.raises(ValueError, match="Unknown leaf storage"):
        materialize("Int64", values, "unknown")


def test_nullable_date_nat_has_a_unit():
    pytest.importorskip("pandas")
    materialize = rustnumpy._make_leaf_materializer(QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True))
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        result = materialize("Nullable(Date)", [13, None], "native")
    assert str(result[1]) == "NaT"
