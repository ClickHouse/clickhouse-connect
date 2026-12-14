from collections.abc import Callable
from decimal import Decimal

import pytest


@pytest.mark.parametrize(
    "type_name",
    [
        pytest.param("Int128", marks=pytest.mark.local_only),
        pytest.param("UInt128", marks=pytest.mark.local_only),
        pytest.param("Int256", marks=pytest.mark.local_only),
        "UInt256",
    ],
)
@pytest.mark.parametrize(
    "representation",
    [
        pytest.param("int64", marks=pytest.mark.local_only),
        pytest.param("uint64", marks=pytest.mark.local_only),
        pytest.param("numpy-first", marks=pytest.mark.local_only),
        "int-first",
    ],
)
def test_bigint_numpy_scalars(param_client, call, table_context, type_name, representation):
    np = pytest.importorskip("numpy")
    values = {
        "int64": [np.int64(13), np.int64(79)],
        "uint64": [np.uint64(13), np.uint64(2**64 - 1)],
        "numpy-first": [np.int64(13), 79],
        "int-first": [13, np.uint64(79)],
    }[representation]
    with table_context("bigint_numpy", [f"value {type_name}"]):
        call(param_client.insert, "bigint_numpy", [[value] for value in values])
        result = call(param_client.query, "SELECT value FROM bigint_numpy ORDER BY value")
        assert result.result_rows == [(int(value),) for value in values]


@pytest.mark.local_only
@pytest.mark.parametrize("dtype", ["float32", "float64"])
def test_bfloat16_numpy_dataframe(param_client, call, table_context, dtype):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    with table_context("bf16_float32", ["value BFloat16"]):
        call(param_client.insert_df, "bf16_float32", pd.DataFrame({"value": np.array([1.5, 2.0], dtype=dtype)}))
        assert call(param_client.query, "SELECT value FROM bf16_float32 ORDER BY value").result_rows == [(1.5,), (2.0,)]


def test_bfloat16_round_trip(param_client, call, table_context: Callable):
    """Test BFloat16 data type with precision loss on round trip."""
    with table_context("bf16_test", ["id UInt32", "bfloat16 BFloat16", "bfloat16_nullable Nullable(BFloat16)"], order_by="id"):
        input_data = [[0, 3.141592, -2.71828], [1, 3.141592, -2.71828]]
        expected = [[0, 3.140625, -2.703125], [1, 3.140625, -2.703125]]
        call(param_client.insert, "bf16_test", input_data)

        result = call(param_client.query, "SELECT * FROM bf16_test ORDER BY id")

        assert result.row_count == len(input_data)
        for result_row, expected_row in zip(result.result_rows, expected):
            assert list(result_row) == expected_row
            assert isinstance(result_row[1], float)


def test_bfloat16_nullable_round_trip(param_client, call, table_context: Callable):
    """Test BFloat16 nullable column with precision loss."""
    with table_context("bf16_nullable_test", ["id UInt32", "bfloat16 BFloat16", "bfloat16_nullable Nullable(BFloat16)"], order_by="id"):
        input_data = [[0, 3.141592, None], [1, 3.141592, -2.71828]]
        expected = [[0, 3.140625, None], [1, 3.140625, -2.703125]]
        call(param_client.insert, "bf16_nullable_test", input_data)

        result = call(param_client.query, "SELECT * FROM bf16_nullable_test ORDER BY id")

        assert result.row_count == len(input_data)
        for result_row, expected_row in zip(result.result_rows, expected):
            assert list(result_row) == expected_row
            assert isinstance(result_row[1], float)


def test_bfloat16_empty_and_all_null_inserts(param_client, call, table_context: Callable):
    """Test BFloat16 with empty inserts and all-null columns."""
    with table_context("bf16_empty_test", ["id UInt32", "bfloat16 BFloat16", "bfloat16_nullable Nullable(BFloat16)"], order_by="id"):
        # Test empty insert
        call(param_client.insert, "bf16_empty_test", [])
        result = call(param_client.query, "SELECT count() FROM bf16_empty_test")
        assert result.result_rows[0][0] == 0

        input_data = [[0, 3.141592, None], [1, -2.71828, None]]
        expected = [[0, 3.140625, None], [1, -2.703125, None]]
        call(param_client.insert, "bf16_empty_test", input_data)

        result = call(param_client.query, "SELECT * FROM bf16_empty_test ORDER BY id")

        assert result.row_count == len(input_data)
        for result_row, expected_row in zip(result.result_rows, expected):
            assert list(result_row) == expected_row


def test_interval_selects(param_client, call):
    """Interval columns use signed Int64 bodies without corrupting following columns."""
    result = call(
        param_client.query,
        "SELECT toIntervalYear(-13), toIntervalQuarter(79), toIntervalMonth(-13), "
        "toIntervalWeek(79), toIntervalDay(-13), toIntervalHour(79), "
        "toIntervalMinute(-13), toIntervalSecond(79), toIntervalMillisecond(-13), "
        "toIntervalMicrosecond(79), toIntervalNanosecond(-13), 'sentinel'",
    )
    assert result.result_rows == [(-13, 79, -13, 79, -13, 79, -13, 79, -13, 79, -13, "sentinel")]


def test_interval_dataframe(param_client, call):
    """Nullable interval columns finalize to pandas Int64 instead of raising on the type name."""
    pd = pytest.importorskip("pandas")
    df = call(
        param_client.query_df,
        "SELECT toIntervalDay(v) AS c FROM values('v Nullable(Int64)', (-13), (NULL), (79))",
    )
    assert str(df["c"].dtype) == "Int64"
    assert list(df["c"]) == [-13, pd.NA, 79]

    nested = call(
        param_client.query_df,
        "SELECT [CAST(NULL AS Nullable(IntervalHour)), toIntervalHour(79)] AS c",
    )
    assert list(nested["c"][0]) == [pd.NA, 79]


@pytest.mark.parametrize(
    "type_name, value, expected",
    [
        ("Decimal(9, 2)", Decimal("9999999.999"), Decimal("9999999.99")),
        ("Decimal32(2)", "1234567.899", Decimal("1234567.89")),
        ("Decimal64(2)", "1234567890123456.899", Decimal("1234567890123456.89")),
        ("Decimal128(2)", "1" * 36 + ".899", Decimal("1" * 36 + ".89")),
        ("Decimal256(2)", "-" + "1" * 74 + ".899", Decimal("-" + "1" * 74 + ".89")),
        ("Nullable(Decimal(9, 2))", None, None),
        ("Nullable(Decimal128(2))", "1" * 36 + ".899", Decimal("1" * 36 + ".89")),
        ("Nullable(Decimal256(2))", "1" * 74 + ".899", Decimal("1" * 74 + ".89")),
        ("Array(Decimal(9, 2))", [9999999.999, -1234567.899], [Decimal("9999999.99"), Decimal("-1234567.89")]),
        ("Tuple(Decimal(9, 2))", (Decimal("1234567.899"),), (Decimal("1234567.89"),)),
        ("Array(Tuple(Decimal(9, 2)))", [("1234567.899",)], [(Decimal("1234567.89"),)]),
    ],
)
def test_decimal_truncates_extra_digits(param_client, call, table_context: Callable, type_name, value, expected):
    with table_context("decimal_truncation", [f"value {type_name}"], order_by="tuple()"):
        call(param_client.insert, "decimal_truncation", [[value]])
        assert call(param_client.query, "SELECT value FROM decimal_truncation").result_rows == [(expected,)]


def test_decimal_read_beyond_declared_precision(param_client, call):
    # Multiplication by an integer keeps the Decimal type even when the product has more digits.
    result = call(
        param_client.query,
        "WITH materialize(CAST('99999999999999999999.99' AS Decimal(22, 2))) * 1001 AS v SELECT v, toNullable(v), [v], tuple(v), [tuple(v)]",
    )
    expected = Decimal("100099999999999999999989.99")
    assert result.result_rows == [(expected, expected, [expected], (expected,), [(expected,)])]
