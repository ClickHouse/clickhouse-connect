import decimal
import uuid
from collections.abc import Callable
from datetime import date, datetime
from ipaddress import IPv4Address, IPv6Address

import pytest

from clickhouse_connect.datatypes.format import clear_default_format, set_default_formats, set_read_format
from clickhouse_connect.driver import Client
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.exceptions import DatabaseError, DataError, NotSupportedError
from tests.integration_tests.conftest import nullable_tuple_settings

_BARE_TUPLE_FIELD_XFAIL = pytest.mark.xfail(
    strict=True,
    raises=NotSupportedError,
    reason="The 26.3 server sends bare Tuple field names rejected by ch-core-rs is_bare_identifier, fixed in ch-core-rs v0.3.2",
)


def test_tuple_keyword_field(param_client: Client, call, request):
    if isinstance(param_client, (TcpClient, TcpAsyncClient)) and param_client.server_version.startswith("26.3."):
        request.node.add_marker(_BARE_TUPLE_FIELD_XFAIL)
    result = call(param_client.query, "SELECT CAST(tuple(13), 'Tuple(values UInt8)')")
    assert result.result_rows == [({"values": 13},)]


def test_low_card(param_client: Client, call, table_context: Callable):
    with table_context("native_test", ["key LowCardinality(Int32)", "value_1 LowCardinality(String)"]):
        call(param_client.insert, "native_test", [[55, "TV1"], [-578328, "TV38882"], [57372, "Kabc/defXX"]])
        result = call(param_client.query, "SELECT * FROM native_test WHERE value_1 LIKE '%abc/def%'")
        assert len(result.result_set) == 1


def test_low_card_uuid(param_client: Client, call, table_context: Callable):
    with table_context("low_card_uuid", ["dt Date", "low_card_uuid LowCardinality(UUID)"]):
        data = ([date(2023, 1, 1), "80397B00E0B248AFAF34AE11A5546A3B"], [date(2024, 1, 1), "70397B00-E0B2-48AF-AF34-AE11A5546A3B"])
        call(param_client.insert, "low_card_uuid", data)
        result = call(param_client.query, "SELECT * FROM low_card_uuid order by dt").result_set
        assert len(result) == 2
        assert str(result[0][1]) == "80397b00-e0b2-48af-af34-ae11a5546a3b"
        assert str(result[1][1]) == "70397b00-e0b2-48af-af34-ae11a5546a3b"


def test_bare_datetime64(param_client: Client, call, table_context: Callable):
    with table_context("bare_datetime64_test", ["key UInt32", "dt64 DateTime64"]):
        call(
            param_client.insert,
            "bare_datetime64_test",
            [[1, datetime(2023, 3, 25, 10, 5, 44, 772402)], [2, datetime.now()], [3, datetime(1965, 10, 15, 12, 0, 0)]],
        )
        result = call(param_client.query, "SELECT * FROM bare_datetime64_test ORDER BY key").result_rows
        assert result[0][0] == 1
        assert result[0][1] == datetime(2023, 3, 25, 10, 5, 44, 772000)
        assert result[2][1] == datetime(1965, 10, 15, 12, 0, 0)


def test_nulls(param_client: Client, call, table_context: Callable):
    with table_context("nullable_test", ["key UInt32", "null_str Nullable(String)", "null_int Nullable(Int64)"]):
        call(
            param_client.insert,
            "nullable_test",
            [[1, None, None], [2, "nonnull", -57382882345666], [3, None, 5882374747732834], [4, "nonnull2", None]],
        )
        result = call(param_client.query, "SELECT * FROM nullable_test ORDER BY key", use_none=False).result_rows
        assert result[2] == (3, "", 5882374747732834)
        assert result[3] == (4, "nonnull2", 0)
        result = call(param_client.query, "SELECT * FROM nullable_test ORDER BY key").result_rows
        assert result[1] == (2, "nonnull", -57382882345666)
        assert result[2] == (3, None, 5882374747732834)
        assert result[3] == (4, "nonnull2", None)


def test_read_formats(param_client: Client, call, test_table_engine: str):
    call(param_client.command, "DROP TABLE IF EXISTS read_format_test")
    call(
        param_client.command,
        "CREATE TABLE read_format_test (key Int32, uuid UUID, fs FixedString(10), ipv4 IPv4,"
        + "ip_array Array(IPv6), tup Tuple(u1 UInt64, ip2 IPv4))"
        + f"Engine {test_table_engine} ORDER BY key",
    )
    uuid1 = uuid.UUID("23E45688e89B-12D3-3273-426614174000")
    uuid2 = uuid.UUID("77AA3278-3728-12d3-5372-000377723832")
    row1 = (1, uuid1, "530055777k", "10.251.30.50", ["2600::", "2001:4860:4860::8844"], (7372, "10.20.30.203"))
    row2 = (2, uuid2, "short str", "10.44.75.20", ["74:382::3332", "8700:5200::5782:3992"], (7320, "252.18.4.50"))
    call(param_client.insert, "read_format_test", [row1, row2])

    result = call(param_client.query, "SELECT * FROM read_format_test;;;").result_set
    assert result[0][1] == uuid1
    assert result[1][3] == IPv4Address("10.44.75.20")
    assert result[0][2] == b"\x35\x33\x30\x30\x35\x35\x37\x37\x37\x6b"
    assert result[0][5]["u1"] == 7372
    assert result[0][5]["ip2"] == IPv4Address("10.20.30.203")

    set_default_formats("uuid", "string", "ip*", "string", "FixedString", "string")
    result = call(param_client.query, "SELECT * FROM read_format_test").result_set
    assert result[0][1] == "23e45688-e89b-12d3-3273-426614174000"
    assert result[1][3] == "10.44.75.20"
    assert result[0][2] == "530055777k"
    assert result[0][4][1] == "2001:4860:4860::8844"

    clear_default_format("ip*")
    result = call(param_client.query, "SELECT * FROM read_format_test").result_set
    assert result[0][1] == "23e45688-e89b-12d3-3273-426614174000"
    assert result[1][3] == IPv4Address("10.44.75.20")
    assert result[0][4][1] == IPv6Address("2001:4860:4860::8844")
    assert result[0][2] == "530055777k"

    # Test query formats
    result = call(param_client.query, "SELECT * FROM read_format_test", query_formats={"IP*": "string", "tup": "json"}).result_set
    assert result[1][3] == "10.44.75.20"
    assert result[0][5] == b'{"u1":7372,"ip2":"10.20.30.203"}'

    # Ensure that the query format clears
    result = call(param_client.query, "SELECT * FROM read_format_test").result_set
    assert result[1][3] == IPv4Address("10.44.75.20")
    assert result[0][5]["ip2"] == IPv4Address("10.20.30.203")

    # Test column formats
    result = call(param_client.query, "SELECT * FROM read_format_test", column_formats={"ipv4": "string", "tup": "tuple"}).result_set
    assert result[1][3] == "10.44.75.20"
    assert result[0][5][1] == IPv4Address("10.20.30.203")

    # Ensure that the column format clears
    result = call(param_client.query, "SELECT * FROM read_format_test").result_set
    assert result[1][3] == IPv4Address("10.44.75.20")
    assert result[0][5]["ip2"] == IPv4Address("10.20.30.203")

    # Test sub column formats
    set_read_format("tuple", "tuple")
    result = call(param_client.query, "SELECT * FROM read_format_test", column_formats={"tup": {"ip*": "string"}}).result_set
    assert result[0][5][1] == "10.20.30.203"

    set_read_format("tuple", "native")
    result = call(param_client.query, "SELECT * FROM read_format_test", column_formats={"tup": {"ip*": "string"}}).result_set
    assert result[0][5]["ip2"] == "10.20.30.203"


def test_tuple_inserts(param_client: Client, call, table_context: Callable):
    with table_context(
        "insert_tuple_test",
        ["key Int32", "named Tuple(fl Float64, `ns space` Nullable(String))", "unnamed Tuple(Float64, Nullable(String))"],
    ):
        data = [[1, (3.55, "str1"), (555, None)], [2, (-43.2, None), (0, "str2")]]
        call(param_client.insert, "insert_tuple_test", data, settings={"insert_deduplication_token": 5772})

        data = [[1, {"fl": 3.55, "ns space": "str1"}, (555, None)], [2, {"fl": -43.2}, (0, "str2")]]
        call(param_client.insert, "insert_tuple_test", data, settings={"insert_deduplication_token": 5773})
        query_result = call(param_client.query, "SELECT * FROM insert_tuple_test ORDER BY key").result_rows
        assert len(query_result) == 4
        assert query_result[0] == query_result[1]
        assert query_result[2] == query_result[3]


@pytest.mark.parametrize(
    "tuple_type, values_sql, expected_values",
    [
        (
            "Tuple(name Nullable(String))",
            "NULL, tuple('S'), tuple(NULL), tuple('')",
            [None, {"name": "S"}, {"name": None}, {"name": ""}],
        ),
        (
            "Tuple(Nullable(String))",
            "NULL, tuple('S'), tuple(NULL), tuple('')",
            [None, ("S",), (None,), ("",)],
        ),
        (
            "Tuple(name LowCardinality(String), value UInt8)",
            "NULL, tuple('S', 13), tuple('', 79), NULL",
            [None, {"name": "S", "value": 13}, {"name": "", "value": 79}, None],
        ),
        (
            "Tuple(value Nullable(Tuple(name Nullable(String))))",
            "NULL, tuple(NULL), tuple(tuple('S')), tuple(tuple(NULL))",
            [None, {"value": None}, {"value": {"name": "S"}}, {"value": {"name": None}}],
        ),
        (
            "Tuple(values Array(String), empty_value Tuple())",
            "NULL, tuple(['S', ''], tuple()), tuple([], tuple()), NULL",
            [None, {"values": ["S", ""], "empty_value": ()}, {"values": [], "empty_value": ()}, None],
        ),
    ],
)
def test_nullable_tuple_queries(param_client: Client, call, test_config, request, tuple_type, values_sql, expected_values):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    if (
        isinstance(param_client, (TcpClient, TcpAsyncClient))
        and param_client.server_version.startswith("26.3.")
        and tuple_type.startswith("Tuple(values ")
    ):
        request.node.add_marker(_BARE_TUPLE_FIELD_XFAIL)
    rows = call(
        param_client.query,
        "SELECT value, [value], tuple(value), [tuple(value)], toUInt8(79) AS sentinel "
        f"FROM values('value Nullable({tuple_type})', {values_sql})",
        settings=nullable_tuple_settings(param_client),
    ).result_rows

    assert rows == [(value, [value], (value,), [(value,)], 79) for value in expected_values]


@pytest.mark.parametrize(
    "read_format, expected_values",
    [
        ("native", [None, {"name": "S"}, {"name": None}, {"name": ""}]),
        ("tuple", [None, ("S",), (None,), ("",)]),
        ("json", [None, b'{"name":"S"}', b'{"name":null}', b'{"name":""}']),
    ],
)
def test_nullable_tuple_read_formats(param_client: Client, call, test_config, read_format, expected_values):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    rows = call(
        param_client.query,
        "SELECT value FROM values('value Nullable(Tuple(name Nullable(String)))', NULL, tuple('S'), tuple(NULL), tuple(''))",
        settings=nullable_tuple_settings(param_client),
        column_formats={"value": read_format},
    ).result_rows

    assert rows == [(value,) for value in expected_values]


@pytest.mark.parametrize(
    "expression, expected_values",
    [
        ("tuple()", [(), (), ()]),
        ("(tuple(), toUInt8(number + 13))", [((), 13), ((), 14), ((), 15)]),
        (
            "CAST((tuple(), toUInt8(number + 13)), 'Tuple(empty_value Tuple(), number UInt8)')",
            [
                {"empty_value": (), "number": 13},
                {"empty_value": (), "number": 14},
                {"empty_value": (), "number": 15},
            ],
        ),
        ("[tuple(), tuple()]", [[(), ()], [(), ()], [(), ()]]),
    ],
)
def test_empty_tuple_queries(param_client: Client, call, expression, expected_values):
    rows = call(
        param_client.query,
        f"SELECT {expression} AS value, toUInt8(number + 79) AS sentinel FROM numbers(3)",
    ).result_rows

    assert rows == list(zip(expected_values, (79, 80, 81)))


def test_empty_tuple_inserts(param_client: Client, call, table_context: Callable):
    with table_context("empty_tuple_root", ["value Tuple()"], order_by="tuple()"):
        call(param_client.insert, "empty_tuple_root", [[()], [()], [()]])
        assert call(param_client.query, "SELECT value FROM empty_tuple_root").result_rows == [((),), ((),), ((),)]
        with pytest.raises(DataError, match=r"Tuple\(\) values must be empty tuples"):
            call(param_client.insert, "empty_tuple_root", [[(13,)]])

    columns = [
        "key UInt8",
        "empty_value Tuple()",
        "outer_value Tuple(Tuple(), UInt8)",
        "named_value Tuple(empty_value Tuple(), number UInt8)",
        "array_value Array(Tuple())",
    ]
    data = [
        [13, (), ((), 80), ((), 81), [(), ()]],
        [79, (), ((), 82), ((), 83), []],
    ]
    with table_context("empty_tuple_composed", columns):
        call(param_client.insert, "empty_tuple_composed", data)
        rows = call(param_client.query, "SELECT * FROM empty_tuple_composed ORDER BY key").result_rows

    assert rows == [
        (13, (), ((), 80), {"empty_value": (), "number": 81}, [(), ()]),
        (79, (), ((), 82), {"empty_value": (), "number": 83}, []),
    ]


def test_nullable_empty_tuple(param_client: Client, call, test_config):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    settings = nullable_tuple_settings(param_client)

    table = "nullable_empty_tuple"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            param_client.command,
            f"CREATE TABLE {table} (value Nullable(Tuple()), sentinel UInt8) ENGINE MergeTree ORDER BY sentinel",
            settings=settings,
        )
        call(param_client.insert, table, [[None, 13], [(), 79], [None, 80]])
        rows = call(param_client.query, f"SELECT value, sentinel FROM {table} ORDER BY sentinel").result_rows
        assert rows == [(None, 13), ((), 79), (None, 80)]
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "column_type, values",
    [
        ("Nullable(Tuple(UInt64, String))", [None, (13, "user_1"), None]),
        ("Nullable(Tuple(UInt64, String))", [None, None]),
        ("Nullable(Tuple(id UInt64, name LowCardinality(String)))", [None, {"id": 13, "name": "user_1"}]),
        (
            "Nullable(Tuple(ip IPv4, values Array(Nullable(String)), inner Tuple(String, Map(String, UInt8))))",
            [{"ip": IPv4Address("10.0.0.1"), "values": ["user_1", None], "inner": ("user_2", {"k": 79})}, None],
        ),
        ("Nullable(Tuple(value Nullable(Tuple(String))))", [None, {"value": None}, {"value": ("user_1",)}]),
        ("Nullable(Point)", [None, (3.55, -4.5), None]),
        ("Array(Nullable(Tuple(UInt64)))", [[None, (13,)], [], [None]]),
        ("Tuple(Nullable(Tuple(UInt64)), UInt8)", [(None, 79), ((13,), 80)]),
    ],
)
def test_nullable_tuple_inserts(param_client: Client, call, test_config, request, column_type, values):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    if (
        isinstance(param_client, (TcpClient, TcpAsyncClient))
        and param_client.server_version.startswith("26.3.")
        and ", values " in column_type
    ):
        request.node.add_marker(_BARE_TUPLE_FIELD_XFAIL)
    settings = nullable_tuple_settings(param_client)
    top_level_null = column_type.startswith("Nullable")

    table = "nullable_tuple_inserts"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            param_client.command,
            f"CREATE TABLE {table} (key UInt8, value {column_type}) ENGINE MergeTree ORDER BY key",
            settings=settings,
        )
        call(param_client.insert, table, [[key, value] for key, value in enumerate(values)])
        rows = call(param_client.query, f"SELECT value FROM {table} ORDER BY key").result_rows
        hidden = []
        if top_level_null:
            # The server keeps the values under a NULL row, so they must match what the server writes for NULL
            hidden = call(
                param_client.query,
                f"SELECT DISTINCT toString(assumeNotNull(value)) = toString(assumeNotNull(CAST(NULL, '{column_type}'))) "
                f"FROM {table} WHERE isNull(value)",
                settings=settings,
            ).result_rows
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")

    assert rows == [(value,) for value in values]
    assert hidden == ([(True,)] if top_level_null else [])


@pytest.mark.parametrize(
    "element_type, value",
    [
        ("UInt64", None),
        ("UInt64", ""),
        ("UInt64", []),
        ("Int128", None),
        ("Int128", ""),
        ("Int128", []),
        ("Decimal(9, 2)", None),
        ("Decimal(9, 2)", ""),
        ("Decimal(38, 2)", []),
        ("String", None),
        ("Array(UInt8)", None),
        ("Tuple(UInt8)", None),
        ("Tuple(UInt8)", ()),
        ("LowCardinality(String)", None),
        ("LowCardinality(UInt64)", ""),
    ],
)
def test_nullable_tuple_visible_invalid_values(param_client: Client, call, test_config, element_type, value):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    settings = nullable_tuple_settings(param_client)
    table = "nullable_tuple_invalid"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            param_client.command,
            f"CREATE TABLE {table} (value Nullable(Tuple(element {element_type}))) ENGINE Memory",
            settings=settings,
        )
        invalid = {"element": value}
        with pytest.raises((TypeError, ValueError, AttributeError, DataError, decimal.InvalidOperation)) as original:
            call(param_client.insert, table, [[invalid]])
        with pytest.raises(type(original.value)):
            call(param_client.insert, table, [[None], [invalid]])
        assert call(param_client.command, f"SELECT count() FROM {table}") == 0
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "column_type, values",
    [
        ("Nullable(Tuple(element UInt64))", [None, {}]),
        ("Array(Nullable(Tuple(element UInt64)))", [[None, {}]]),
        ("Tuple(Nullable(Tuple(element UInt64)))", [(None,), ({},)]),
        ("Array(Tuple(Nullable(Tuple(element UInt64))))", [[(None,), ({},)]]),
    ],
)
def test_nullable_tuple_missing_nonnullable_element(param_client: Client, call, test_config, column_type, values):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    settings = nullable_tuple_settings(param_client)
    table = "nullable_tuple_missing"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(param_client.command, f"CREATE TABLE {table} (value {column_type}) ENGINE Memory", settings=settings)
        with pytest.raises((TypeError, DataError)):
            call(param_client.insert, table, [[value] for value in values])
        assert call(param_client.command, f"SELECT count() FROM {table}") == 0
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize(
    "element_type, values",
    [
        ("Decimal32(2)", [None, (decimal.Decimal("13.79"),), None]),
        ("Decimal64(2)", [None, (decimal.Decimal("13.79"),), None]),
        ("Decimal128(2)", [None, (decimal.Decimal("13.79"),), None]),
        ("Decimal256(2)", [None, (decimal.Decimal("13.79"),), None]),
        ("Decimal32(2)", [None, None]),
        ("Decimal64(2)", [None, None]),
        ("Decimal128(2)", [None, None]),
        ("Decimal256(2)", [None, None]),
        ("Nullable(SimpleAggregateFunction(anyLast, UInt64))", [None, (13,), (None,)]),
        ("SimpleAggregateFunction(anyLast, Nullable(UInt64))", [None, (13,), (None,)]),
        ("SimpleAggregateFunction(anyLast, UInt64)", [None, (13,), None]),
    ],
)
def test_nullable_tuple_alias_payloads(param_client: Client, call, test_config, element_type, values):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    settings = nullable_tuple_settings(param_client)
    table = "nullable_tuple_aliases"
    column_type = f"Nullable(Tuple({element_type}))"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            param_client.command,
            f"CREATE TABLE {table} (key UInt8, value {column_type}) ENGINE MergeTree ORDER BY key",
            settings=settings,
        )
        call(
            param_client.insert,
            table,
            list(enumerate(values)),
            column_names=["key", "value"],
            column_type_names=["UInt8", column_type],
        )
        rows = call(param_client.query, f"SELECT value FROM {table} ORDER BY key").result_rows
        assert rows == [(value,) for value in values]
        assert (
            call(
                param_client.command,
                f"SELECT count() FROM {table} WHERE isNull(value) AND assumeNotNull(value) != assumeNotNull(CAST(NULL, '{column_type}'))",
                settings=settings,
            )
            == 0
        )
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")


def test_nullable_tuple_json_visible_inference(param_client: Client, call, test_config):
    if test_config.cloud:
        pytest.skip("Cloud does not allow the experimental Nullable(Tuple(...)) setting")
    settings = nullable_tuple_settings(param_client)
    table = "nullable_tuple_json_inference"
    call(param_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(
            param_client.command,
            f"CREATE TABLE {table} (key UInt8, value Nullable(Tuple(JSON))) ENGINE MergeTree ORDER BY key",
            settings=settings,
        )
        visible = [(None,), ('{"k":13}',)]
        with pytest.raises(DatabaseError, match="Cannot insert data into JSON column"):
            call(param_client.insert, table, list(enumerate(visible)))
        with pytest.raises(DatabaseError, match="Cannot insert data into JSON column"):
            call(param_client.insert, table, list(enumerate([None, *visible], start=2)))
        assert call(param_client.command, f"SELECT count() FROM {table}") == 0
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("values", [[None, 13, None], [None, None]])
def test_nullable_simple_aggregate_function(param_client: Client, call, table_context: Callable, values):
    with table_context(
        "nullable_simple_aggregate_function",
        ["key UInt8", "value Nullable(SimpleAggregateFunction(anyLast, UInt64))"],
    ):
        call(param_client.insert, "nullable_simple_aggregate_function", list(enumerate(values)))
        rows = call(param_client.query, "SELECT value FROM nullable_simple_aggregate_function ORDER BY key").result_rows
        assert rows == [(value,) for value in values]


def test_agg_function(param_client: Client, call, table_context: Callable):
    with table_context(
        "agg_func_test",
        ["key Int32", "str SimpleAggregateFunction(any, String)", "lc_str SimpleAggregateFunction(any, LowCardinality(String))"],
        engine="AggregatingMergeTree",
    ):
        call(param_client.insert, "agg_func_test", [(1, "str", "lc_str")])
        row = call(param_client.query, "SELECT str, lc_str FROM agg_func_test").first_row
        assert row[0] == "str"
        assert row[1] == "lc_str"


def test_decimal_rounding(param_client: Client, call, table_context: Callable):
    test_vals = [732.4, 75.57, 75.49, 40.16]
    with table_context("test_decimal", ["key Int32, value Decimal(10, 2)"]):
        call(param_client.insert, "test_decimal", [[ix, x] for ix, x in enumerate(test_vals)])
        values = call(param_client.query, "SELECT value FROM test_decimal").result_columns[0]
    with decimal.localcontext() as dec_ctx:
        dec_ctx.prec = 10
        assert [decimal.Decimal(str(x)) for x in test_vals] == values


def test_empty_maps(param_client: Client, call):
    result = call(param_client.query, "select Cast(([],[]), 'Map(String, Map(String, String))')")
    assert result.first_row[0] == {}


def test_fixed_str_padding(param_client: Client, call, table_context: Callable):
    table = "test_fixed_str_padding"
    with table_context(table, "key Int32, value FixedString(3)"):
        call(param_client.insert, table, [[1, "abc"]])
        call(param_client.insert, table, [[2, "a"]])
        call(param_client.insert, table, [[3, ""]])
        result = call(param_client.query, f"select * from {table} ORDER BY key")
        assert result.result_columns[1] == [b"abc", b"a\x00\x00", b"\x00\x00\x00"]


def test_nonstandard_column_names(param_client: Client, call, table_context: Callable):
    table = "пример_кириллица"
    with table_context(table, "колонка String") as t:
        call(param_client.insert, t.table, (("привет",),))
        result = call(param_client.query, f"SELECT * FROM {t.table}").result_set
        assert result[0][0] == "привет"
