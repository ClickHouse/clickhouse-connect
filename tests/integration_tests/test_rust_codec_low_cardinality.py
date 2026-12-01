import pytest

from clickhouse_connect.driver.options import np, pd

pytestmark = pytest.mark.skipif(np is None or pd is None, reason="NumPy and pandas packages are required")

NUMERIC_TYPES = ["Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float32", "Float64", "Bool"]


@pytest.fixture(params=["python", "rust", "rust_strict"])
def low_card_client(request, client_factory):
    if request.param != "python":
        pytest.importorskip("_ch_core")
    return client_factory(native_codec=request.param, settings={"allow_suspicious_low_cardinality_types": 1})


@pytest.mark.parametrize(
    "type_name,nulls,simple_aggregate",
    [(type_name, nulls, False) for type_name in NUMERIC_TYPES for nulls in ("nonnullable", "none", "some", "all")]
    + [
        pytest.param("UInt64", "nonnullable", True, id="simple_aggregate_uint64"),
        pytest.param("UInt64", "some", True, id="simple_aggregate_nullable_uint64"),
    ],
)
def test_low_cardinality_numeric_numpy_pandas(low_card_client, call, consume_stream, type_name, nulls, simple_aggregate):
    nullable = nulls != "nonnullable"
    is_bool = type_name == "Bool"
    dtype = np.dtype("bool" if is_bool else type_name.lower())
    expression = "number % 2" if is_bool else "number + 13"
    raw_values = [row % 2 if is_bool else row + 13 for row in range(13)]
    if dtype.kind == "i":
        expression = "toInt64(number) - 3"
        raw_values = [row - 3 for row in range(13)]
    elif dtype.kind == "f":
        expression = "number / 4 - 1.25"
        raw_values = [row / 4 - 1.25 for row in range(13)]
    if type_name == "UInt64":
        expression = "if(number < 4, number + 13, toUInt64('18446744073709551615') - number)"
        raw_values = [row + 13 if row < 4 else 18446744073709551615 - row for row in range(13)]
    if nullable:
        condition = "1" if nulls == "all" else "number % 3 = 1" if nulls == "some" else "0"
        expression = f"if({condition}, NULL, CAST({expression} AS {type_name}))"
    column_type = f"LowCardinality({'Nullable(' + type_name + ')' if nullable else type_name})"
    if simple_aggregate:
        column_type = f"SimpleAggregateFunction(anyLast, {column_type})"
    query = f"SELECT CAST({expression} AS {column_type}) AS v FROM numbers(13)"
    settings = {"max_block_size": 4, "max_threads": 1}
    values = [None if nulls == "all" or nulls == "some" and row % 3 == 1 else dtype.type(value) for row, value in enumerate(raw_values)]
    if is_bool:
        values = [None if value is None else bool(value) for value in values]
    expected_dtype = np.dtype("O") if nullable and not is_bool else np.array(values).dtype

    result = call(low_card_client.query_np, query, settings=settings)
    blocks = []
    consume_stream(call(low_card_client.query_np_stream, query, settings=settings), blocks.append)
    assert len(blocks) > 1
    for actual in [result, np.concatenate(blocks)]:
        if is_bool and nullable and nulls in ("some", "all"):
            assert actual.dtype == np.dtype([("v", "O")])
            column = actual["v"]
        else:
            assert actual.dtype == expected_dtype
            assert actual.shape == (13, 1)
            column = actual[:, 0]
        assert column.tolist() == values
        if nullable and column.dtype == np.dtype("O"):
            for actual_value, expected_value in zip(column, values):
                assert type(actual_value) is type(expected_value)

    for extended in (False, True):
        pandas_values = [np.nan if extended and dtype.kind == "f" and value is None else value for value in values]
        pandas_dtype = type_name if nullable and extended and dtype.kind in ("i", "u") else None
        expected = pd.DataFrame({"v": pd.Series(pandas_values, dtype=pandas_dtype)})
        actual = call(low_card_client.query_df, query, settings=settings, use_extended_dtypes=extended)
        pd.testing.assert_frame_equal(actual, expected)
        assert [type(value) for value in actual.v] == [type(value) for value in expected.v]
        if type_name == "UInt64" and not nullable:
            assert [int(value) for value in actual.v] == raw_values
        frames = []
        consume_stream(
            call(low_card_client.query_df_stream, query, settings=settings, use_extended_dtypes=extended),
            frames.append,
        )
        pd.testing.assert_frame_equal(pd.concat(frames, ignore_index=True), expected)
