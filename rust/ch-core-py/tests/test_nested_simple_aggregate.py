from helpers import _ch_core, pytest


@pytest.mark.parametrize(
    "type_name,values",
    [
        pytest.param(
            "Map(UInt64, SimpleAggregateFunction(max, Nullable(String)))",
            [{13: "user_1", 79: None}, {}],
            id="map_value",
        ),
        pytest.param(
            "Map(SimpleAggregateFunction(max, UInt64), SimpleAggregateFunction(max, Nullable(String)))",
            [{13: "user_1", 79: None}, {}],
            id="map_key_value",
        ),
        pytest.param(
            "Tuple(SimpleAggregateFunction(max, Nullable(String)))",
            [("user_1",), (None,)],
            id="tuple",
        ),
        pytest.param(
            "Tuple(label SimpleAggregateFunction(max, Nullable(String)))",
            [{"label": "user_1"}, {"label": None}],
            id="named_tuple",
        ),
        pytest.param(
            "Array(SimpleAggregateFunction(max, Nullable(String)))",
            [["user_1", None], []],
            id="array",
        ),
        pytest.param(
            "Array(SimpleAggregateFunction(max, Nullable(SimpleAggregateFunction(max, SimpleAggregateFunction(max, UInt64)))))",
            [[13, None, 79], []],
            id="nullable_alias_chain",
        ),
        pytest.param(
            "Array(Tuple(SimpleAggregateFunction(max, Nullable(String))))",
            [[("user_1",), (None,)], []],
            id="array_tuple",
        ),
        pytest.param(
            "Nested(label SimpleAggregateFunction(max, Nullable(String)))",
            [[{"label": "user_1"}, {"label": None}], []],
            id="nested",
        ),
        pytest.param(
            "Map(UInt64, SimpleAggregateFunction(anyLast, LowCardinality(Nullable(String))))",
            [{13: "user_1", 79: None}, {}],
            id="nullable_low_cardinality",
        ),
    ],
)
@pytest.mark.parametrize("num_rows", [0, 2])
def test_nested_simple_aggregate_round_trip(type_name, values, num_rows):
    values = values[:num_rows]
    wire = _ch_core.encode_native_block(["v"], [type_name], [values], num_rows)
    batch = _ch_core.ColBatch.decode_native(wire)
    assert batch.num_rows == num_rows
    assert batch.column_type_names == [type_name]
    assert list(batch.column_data(0)) == values
