from uuid import uuid4

import pytest

from clickhouse_connect.driver.exceptions import NotSupportedError

pytestmark = pytest.mark.local_only


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("use_none", [False, True])
@pytest.mark.parametrize("values", ["[NULL, NULL]", "CAST([], 'Array(Nullable(Int32))')"])
def test_nullable_alias_all_null_dataframe_parity(client_factory, call, consume_stream, extended, use_none, values):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("_ch_core")
    query = f"SELECT CAST(x, 'Nullable(SimpleAggregateFunction(anyLast, Int32))') AS v FROM (SELECT arrayJoin({values}) AS x)"
    rust = client_factory(native_codec="rust")
    python = client_factory(native_codec="python")
    if not use_none:
        strict = client_factory(native_codec="rust_strict")
        with pytest.raises(NotSupportedError, match="use_none=False"):
            call(strict.query_df, query, use_extended_dtypes=extended, use_none=use_none)
    pd.testing.assert_frame_equal(
        call(rust.query_df, query, use_extended_dtypes=extended, use_none=use_none),
        call(python.query_df, query, use_extended_dtypes=extended, use_none=use_none),
        check_exact=True,
    )
    actual, expected = [], []
    consume_stream(call(rust.query_df_stream, query, use_extended_dtypes=extended, use_none=use_none), actual.append)
    consume_stream(call(python.query_df_stream, query, use_extended_dtypes=extended, use_none=use_none), expected.append)
    assert bool(actual) == bool(expected)
    if expected:
        pd.testing.assert_frame_equal(pd.concat(actual, ignore_index=True), pd.concat(expected, ignore_index=True), check_exact=True)


@pytest.mark.parametrize("extended", [False, True])
@pytest.mark.parametrize("values", ["[NULL, NULL]", "[13, NULL]", "[13, 79]"])
@pytest.mark.parametrize(
    "declared",
    [
        "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, LowCardinality(Nullable(Int32))))",
        "LowCardinality(Nullable(SimpleAggregateFunction(anyLast, Int32)))",
    ],
)
def test_nullable_dictionary_dataframe(client_factory, call, extended, values, declared):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("_ch_core")
    query = f"SELECT CAST(x, '{declared}') AS v FROM (SELECT arrayJoin({values}) AS x)"
    kwargs = {"use_extended_dtypes": extended, "settings": {"allow_suspicious_low_cardinality_types": 1}}
    rust = client_factory(native_codec="rust_strict")
    if declared.startswith("LowCardinality("):
        expected = {"[NULL, NULL]": [None, None], "[13, NULL]": [13, None], "[13, 79]": [13, 79]}[values]
        frame = call(rust.query_df, query, **kwargs)
        assert [None if pd.isna(value) else value for value in frame["v"]] == expected
        return
    python = client_factory(native_codec="python")
    pd.testing.assert_frame_equal(call(rust.query_df, query, **kwargs), call(python.query_df, query, **kwargs), check_exact=True)


@pytest.mark.parametrize("extended", [False, True])
def test_nested_nullable_dictionary_stream_parity(client_factory, call, consume_stream, extended):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("_ch_core")
    declared = "SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, LowCardinality(Nullable(Int32))))"
    query = f"SELECT CAST(if(number = 0, 13, NULL), '{declared}') AS v FROM numbers(2) SETTINGS max_block_size = 1"
    kwargs = {"use_extended_dtypes": extended, "settings": {"allow_suspicious_low_cardinality_types": 1}}
    rust = client_factory(native_codec="rust")
    python = client_factory(native_codec="python")
    actual, expected = [], []
    consume_stream(call(rust.query_df_stream, query, **kwargs), actual.append)
    consume_stream(call(python.query_df_stream, query, **kwargs), expected.append)
    assert actual and expected
    pd.testing.assert_frame_equal(pd.concat(actual, ignore_index=True), pd.concat(expected, ignore_index=True), check_exact=True)


CASES = [
    pytest.param("SimpleAggregateFunction(max, Nullable(String))", ["user_1", None], id="scalar"),
    pytest.param(
        "Array(SimpleAggregateFunction(max, Nullable(SimpleAggregateFunction(max, SimpleAggregateFunction(max, UInt64)))))",
        [[13, None, 79], []],
        id="nullable_alias_chain",
    ),
    pytest.param(
        "Array(SimpleAggregateFunction(max, Nullable(String)))",
        [["user_1", None], []],
        id="array",
    ),
    pytest.param(
        "Tuple(SimpleAggregateFunction(max, Nullable(String)), UInt64)",
        [("user_1", 13), (None, 79)],
        id="tuple",
    ),
    pytest.param(
        "Tuple(label SimpleAggregateFunction(max, Nullable(String)), amount UInt64)",
        [{"label": "user_1", "amount": 13}, {"label": None, "amount": 79}],
        id="named_tuple",
    ),
    pytest.param(
        "Array(Tuple(SimpleAggregateFunction(max, Nullable(String)), UInt64))",
        [[("user_1", 13), (None, 79)], []],
        id="array_tuple",
    ),
    pytest.param(
        "Map(UInt64, SimpleAggregateFunction(max, Nullable(String)))",
        [{13: "user_1", 79: None}, {}],
        id="map_value",
    ),
    pytest.param(
        "Map(SimpleAggregateFunction(max, UInt64), String)",
        [{13: "user_1", 79: "user_2"}, {}],
        id="map_key",
    ),
    pytest.param(
        "Map(SimpleAggregateFunction(max, UInt64), SimpleAggregateFunction(max, Nullable(String)))",
        [{13: "user_1", 79: None}, {}],
        id="map_key_value",
    ),
    pytest.param(
        "Nested(label SimpleAggregateFunction(max, Nullable(String)), amount UInt64)",
        [[{"label": "user_1", "amount": 13}, {"label": None, "amount": 79}], []],
        id="nested",
    ),
    pytest.param(
        "Tuple(Map(String, Array(SimpleAggregateFunction(max, Nullable(String)))))",
        [({"user_1": ["user_2", None]},), ({},)],
        id="tuple_map_array",
    ),
    pytest.param(
        "Tuple(SimpleAggregateFunction(anyLast, LowCardinality(String)))",
        [("user_1",), ("user_2",)],
        id="low_cardinality",
    ),
    pytest.param(
        "Map(UInt64, SimpleAggregateFunction(anyLast, LowCardinality(Nullable(String))))",
        [{13: "user_1", 79: None}, {}],
        id="nullable_low_cardinality",
    ),
    pytest.param(
        "Tuple(SimpleAggregateFunction(groupArrayArray, Array(UInt64)))",
        [([13, 79],), ([],)],
        id="array_argument",
    ),
    pytest.param(
        "Tuple(SimpleAggregateFunction(max, UInt64))",
        [(13,), (79,)],
        id="nonnullable",
    ),
    pytest.param(
        "Tuple(Nullable(SimpleAggregateFunction(max, String)))",
        [("user_1",), (None,)],
        id="outer_nullable_tuple",
    ),
    pytest.param(
        "Map(UInt64, Nullable(SimpleAggregateFunction(max, String)))",
        [{13: "user_1", 79: None}, {}],
        id="outer_nullable_map",
    ),
    pytest.param(
        "Tuple(SimpleAggregateFunction(anyLast, Nullable(SimpleAggregateFunction(max, String))))",
        [("user_1",), (None,)],
        id="repeated_wrapper",
    ),
    pytest.param(
        "Tuple(Nullable(SimpleAggregateFunction(max, SimpleAggregateFunction(max, String))))",
        [("user_1",), (None,)],
        id="nullable_double_alias",
    ),
    pytest.param(
        "Map(UInt64, SimpleAggregateFunction(max, Nullable(SimpleAggregateFunction(max, SimpleAggregateFunction(max, UInt64)))))",
        [{13: 79, 79: None}, {}],
        id="map_nullable_alias_chain",
    ),
    pytest.param(
        "Tuple(Nullable(SimpleAggregateFunction(anyLast, Point)))",
        [((13.0, 79.0),), (None,)],
        id="nullable_point_tuple",
    ),
    pytest.param(
        "Map(UInt64, Nullable(SimpleAggregateFunction(anyLast, Point)))",
        [{13: (13.0, 79.0), 79: None}, {}],
        id="nullable_point_map",
    ),
    pytest.param(
        "Nested(location Nullable(SimpleAggregateFunction(anyLast, Point)))",
        [[{"location": (13.0, 79.0)}, {"location": None}], []],
        id="nullable_point_nested",
    ),
]


@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
@pytest.mark.parametrize("insert_method", ["insert", "insert_df"])
@pytest.mark.parametrize("type_name,values", CASES)
def test_nested_simple_aggregate_insert(client_factory, call, client_mode, native_codec, insert_method, type_name, values):
    pytest.importorskip("_ch_core")
    pd = pytest.importorskip("pandas") if insert_method == "insert_df" else None
    reader = client_factory(native_codec="python")
    settings = {"flatten_nested": 0}
    if "Point" in type_name:
        if "enable_nullable_tuple_type" not in reader.server_settings:
            pytest.skip("Server does not support Nullable(Point)")
        settings["enable_nullable_tuple_type"] = 1
    client = client_factory(native_codec=native_codec, settings=settings)
    table = f"nested_saf_{native_codec}_{insert_method}_{client_mode}_{uuid4().hex}"
    rows = [[index, value] for index, value in enumerate(values)]
    try:
        call(reader.command, f"DROP TABLE IF EXISTS {table}")
        call(
            reader.command,
            f"CREATE TABLE {table} (id UInt8, v {type_name}) ENGINE Memory",
            settings=settings,
        )
        if pd is None:
            call(client.insert, table, rows, column_names=["id", "v"])
        else:
            frame = pd.DataFrame(rows, columns=["id", "v"])
            call(client.insert_df, table, frame)
        query = f"SELECT * FROM {table} ORDER BY id"
        expected = [tuple(row) for row in rows]
        assert call(reader.query, query).result_rows == expected
        assert call(client.query, query).result_rows == expected
    finally:
        call(reader.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
@pytest.mark.parametrize("alias_depth", [1, 2])
@pytest.mark.parametrize("use_extended_dtypes", [None, False], ids=["default", "plain"])
@pytest.mark.parametrize(
    "leaf,values",
    [
        pytest.param("UInt64", [13, None, 79], id="mixed"),
        pytest.param("UInt64", [13, 2**63 + 79], id="all_valid"),
        pytest.param("UInt64", [None, None], id="all_null"),
        pytest.param("UInt64", [2**63 + 13, None, 79], id="large_mixed"),
        pytest.param("Int32", [13, -79], id="int32_all_valid"),
    ],
)
def test_nested_simple_aggregate_dataframe(
    client_factory, call, consume_stream, client_mode, native_codec, alias_depth, use_extended_dtypes, leaf, values
):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("_ch_core")
    value_type = leaf
    for _ in range(alias_depth):
        value_type = f"SimpleAggregateFunction(anyLast, {value_type})"
    type_name = f"SimpleAggregateFunction(anyLast, Nullable({value_type}))"
    client = client_factory(native_codec=native_codec)
    reader = client_factory(native_codec="python")
    table = f"nested_saf_dataframe_{native_codec}_{client_mode}_{alias_depth}_{use_extended_dtypes}_{leaf}_{values[0]}_{len(values)}"
    kwargs = {} if use_extended_dtypes is None else {"use_extended_dtypes": use_extended_dtypes}
    try:
        call(reader.command, f"DROP TABLE IF EXISTS {table}")
        call(reader.command, f"CREATE TABLE {table} (id UInt8, v {type_name}) ENGINE Memory")
        call(reader.insert, table, list(enumerate(values)), column_names=["id", "v"])
        query = f"SELECT v FROM {table} ORDER BY id"
        pd.testing.assert_frame_equal(call(client.query_df, query, **kwargs), call(reader.query_df, query, **kwargs), check_exact=True)
        frames = []
        expected_frames = []
        consume_stream(call(client.query_df_stream, query, settings={"max_block_size": 1}, **kwargs), frames.append)
        consume_stream(call(reader.query_df_stream, query, settings={"max_block_size": 1}, **kwargs), expected_frames.append)
        assert len(frames) == len(expected_frames)
        for frame, expected_frame in zip(frames, expected_frames):
            pd.testing.assert_frame_equal(frame, expected_frame, check_exact=True)
    finally:
        call(reader.command, f"DROP TABLE IF EXISTS {table}")
