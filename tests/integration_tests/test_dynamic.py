import datetime
import json
from collections.abc import Callable
from decimal import Decimal
from ipaddress import IPv4Address
from uuid import UUID

import pytest

from clickhouse_connect.datatypes.dynamic import TypedVariant, typed_variant
from clickhouse_connect.datatypes.format import set_write_format
from clickhouse_connect.datatypes.registry import _get_from_server_name, get_from_name
from clickhouse_connect.driver import Client
from clickhouse_connect.driver.exceptions import DataError, NotSupportedError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.transform import NativeTransform
from tests.integration_tests.conftest import TestConfig, nullable_tuple_settings, type_available


@pytest.mark.parametrize(
    "type_name, value, expression, expected_value, expected",
    [
        (
            "Map(String, Nested(f1 Dynamic(max_types=1)))",
            {"k": [{"f1": 13}, {"f1": "x"}]},
            "arrayMap(x -> tupleElement(x, 1), value['k'])",
            {"k": [{"f1": "13"}, {"f1": "x"}]},
            ["13", "x"],
        ),
        pytest.param(
            "Nested(f1 Dynamic, f2 UInt8)",
            [{"f1": 13, "f2": 79}],
            "value.f1",
            [{"f1": "13", "f2": 79}],
            ["13"],
            marks=pytest.mark.local_only,
        ),
        pytest.param(
            "Tuple(a Nested(f1 Dynamic))", {"a": [{"f1": 13}]}, "value.a.f1", {"a": [{"f1": "13"}]}, ["13"], marks=pytest.mark.local_only
        ),
        ("SimpleAggregateFunction(anyLast, Dynamic)", 13, "[value]", "13", ["13"]),
        pytest.param(
            "SimpleAggregateFunction(anyLast, Array(Dynamic))", [13, "x"], "value", ["13", "x"], ["13", "x"], marks=pytest.mark.local_only
        ),
    ],
)
def test_nested_dynamic_insert(param_client, call, table_context, type_name, value, expression, expected_value, expected):
    type_available(param_client, "dynamic")
    with table_context("nested_dynamic_insert", [f"value {type_name}"], order_by="tuple()", settings={"flatten_nested": 0}):
        call(param_client.insert, "nested_dynamic_insert", [[value]])
        result = call(
            param_client.query,
            f"SELECT value, {expression}, arrayMap(x -> dynamicType(x), {expression}) FROM nested_dynamic_insert",
        )
        assert result.result_rows == [(expected_value, expected, ["String"] * len(expected))]


def test_nullable_simple_aggregate_dynamic_insert(param_client, call, table_context, test_config):
    if test_config.cloud:
        pytest.skip("Nullable tuple settings are locked in ClickHouse Cloud")
    type_available(param_client, "dynamic")
    settings = nullable_tuple_settings(param_client)
    with table_context(
        "nullable_saf_dynamic",
        ["id UInt8", "value Nullable(SimpleAggregateFunction(anyLast, Tuple(Dynamic)))"],
        settings=settings,
    ):
        context = InsertContext(
            "nullable_saf_dynamic",
            ["id", "value"],
            [get_from_name("UInt8"), get_from_name("Nullable(SimpleAggregateFunction(anyLast, Tuple(Dynamic)))")],
            [[13, None], [79, (13,)]],
            block_size=2,
        )
        call(param_client.insert, context=context)
        result = call(param_client.query, "SELECT value FROM nullable_saf_dynamic ORDER BY id")
        assert result.result_rows == [(None,), (("13",),)]


def test_variant(param_client: Client, call, table_context: Callable):
    with table_context(
        "basic_variants", ["key Int32", "v1 Variant(UInt64, String, Array(UInt64), UUID)", "v2 Variant(IPv4, Decimal(10, 2))"]
    ):
        data = [
            [1, 58322, None],
            [2, "a string", Decimal("55.20")],
            [3, UUID("bef56f14-0870-4f82-a35e-9a47eff45a5b"), Decimal("777.25")],
            [4, [120, 250], IPv4Address("243.12.55.44")],
        ]
        call(param_client.insert, "basic_variants", data)
        result = call(param_client.query, "SELECT * FROM basic_variants ORDER BY key").result_set
        assert result[0][1] == 58322
        assert result[1][1] == "a string"
        assert result[2][1] == UUID("bef56f14-0870-4f82-a35e-9a47eff45a5b")
        assert result[2][2] == Decimal("777.25")
        assert result[3][1] == [120, 250]
        assert result[3][2] == IPv4Address("243.12.55.44")


def test_nested_variant(param_client: Client, call, table_context: Callable):
    with table_context(
        "nested_variants",
        [
            "key Int32",
            "m1 Map(String, Variant(String, UInt128, Bool))",
            "t1 Tuple(Int64, Variant(Bool, String, Int32))",
            "a1 Array(Array(Variant(String, DateTime, Float64)))",
        ],
    ):
        data = [
            [
                1,
                {"k1": "string1", "k2": 34782477743, "k3": True},
                (-40, True),
                (("str3", 53.732),),
            ],
            [
                2,
                {"k1": False, "k2": "s3872", "k3": 100},
                (340283, "str"),
                (),
            ],
        ]
        call(param_client.insert, "nested_variants", data)
        result = call(param_client.query, "SELECT * FROM nested_variants ORDER BY key").result_set
        assert result[0][1]["k1"] == "string1"
        assert result[0][1]["k2"] == 34782477743
        assert result[0][2] == (-40, True)
        assert result[0][3][0][1] == 53.732
        assert result[1][1]["k3"] == 100


def test_variant_bool_int_ordering(param_client: Client, call, table_context: Callable):
    with table_context("variant_bool_int", ["key Int32", "v1 Variant(Bool, Int32)"]):
        data = [[1, True], [2, 57], [3, False], [4, -7]]
        call(param_client.insert, "variant_bool_int", data)
        result = call(param_client.query, "SELECT * FROM variant_bool_int ORDER BY key").result_set
        assert result[0][1] is True
        assert result[1][1] == 57
        assert result[2][1] is False
        assert result[3][1] == -7


def test_variant_no_string_error(param_client: Client, call, table_context: Callable):
    with table_context("variant_no_string", ["key Int32", "v1 Variant(Int64, Float64)"]):
        with pytest.raises(DataError):
            call(param_client.insert, "variant_no_string", [[1, "hello"]])


def test_variant_ambiguous_arrays(param_client: Client, call, table_context: Callable):
    with table_context("variant_arrays", ["key Int32", "v1 Variant(Array(UInt32), Array(String))"]):
        data = [[1, typed_variant([1, 2, 3], "Array(UInt32)")], [2, typed_variant(["a", "b"], "Array(String)")]]
        call(param_client.insert, "variant_arrays", data)
        result = call(param_client.query, "SELECT * FROM variant_arrays ORDER BY key").result_set
        assert result[0][1] == [1, 2, 3]
        assert result[1][1] == ["a", "b"]


def test_variant_empty_array_fallback(param_client: Client, call, table_context: Callable):
    with table_context("variant_empty_array", ["key Int32", "v1 Variant(Array(UInt32), Array(String))"]):
        data = [[1, typed_variant([], "Array(UInt32)")]]
        call(param_client.insert, "variant_empty_array", data)
        result = call(param_client.query, "SELECT * FROM variant_empty_array ORDER BY key").result_set
        assert result[0][1] == []


def test_variant_uuid_dispatch(param_client: Client, call, table_context: Callable):
    with table_context("variant_uuid", ["key Int32", "v1 Variant(UUID, String)"]):
        test_uuid = UUID("bef56f14-0870-4f82-a35e-9a47eff45a5b")
        data = [[1, test_uuid], [2, "just a string"]]
        call(param_client.insert, "variant_uuid", data)
        result = call(param_client.query, "SELECT * FROM variant_uuid ORDER BY key").result_set
        assert result[0][1] == test_uuid
        assert result[1][1] == "just a string"


def test_variant_no_implicit_coercion(param_client: Client, call, table_context: Callable):
    with table_context("variant_no_coerce", ["key Int32", "v1 Variant(Int32, String)"]):
        test_uuid = UUID("bef56f14-0870-4f82-a35e-9a47eff45a5b")
        with pytest.raises(DataError):
            call(param_client.insert, "variant_no_coerce", [[1, test_uuid]])


def test_variant_all_null(param_client: Client, call, table_context: Callable):
    with table_context("variant_all_null", ["key Int32", "v1 Variant(Int32, String)"]):
        data = [[1, None], [2, None], [3, None]]
        call(param_client.insert, "variant_all_null", data)
        result = call(param_client.query, "SELECT * FROM variant_all_null ORDER BY key").result_set
        assert result[0][1] is None
        assert result[1][1] is None
        assert result[2][1] is None


def test_variant_leading_nulls(param_client: Client, call, table_context: Callable):
    with table_context("variant_leading_nulls", ["key Int32", "v1 Variant(Int32, String)"]):
        data = [[1, None], [2, None], [3, 57], [4, "hello"], [5, None]]
        call(param_client.insert, "variant_leading_nulls", data)
        result = call(param_client.query, "SELECT * FROM variant_leading_nulls ORDER BY key").result_set
        assert result[0][1] is None
        assert result[1][1] is None
        assert result[2][1] == 57
        assert result[3][1] == "hello"
        assert result[4][1] is None


def test_variant_non_canonical_type_names(param_client: Client, call, table_context: Callable):
    # Client-declared member order must not drive insert discriminators. The server
    # sorts Variant members byte-wise by type name, so this spelling canonicalizes
    # to Variant(Array(UInt32), String, UInt64).
    with table_context("variant_non_canonical", ["key Int32", "v1 Variant(UInt64, String, Array(UInt32))"]):
        data = [[1, 13], [2, "user_1"], [3, [79, 113]], [4, None]]
        call(
            param_client.insert,
            "variant_non_canonical",
            data,
            column_names=["key", "v1"],
            column_type_names=["Int32", "Variant(UInt64, String, Array(UInt32))"],
        )
        result = call(param_client.query, "SELECT key, v1, variantType(v1) FROM variant_non_canonical ORDER BY key").result_set
        assert result[0][1] == 13
        assert result[0][2] == "UInt64"
        assert result[1][1] == "user_1"
        assert result[1][2] == "String"
        assert result[2][1] == [79, 113]
        assert result[2][2] == "Array(UInt32)"
        assert result[3][1] is None
        assert result[3][2] == "None"


@pytest.mark.local_only
@pytest.mark.parametrize("native_codec", ["python", "rust_strict"])
@pytest.mark.parametrize("explicit_types", [False, True], ids=["inferred", "explicit"])
@pytest.mark.parametrize(
    "member_types, legacy_member_types, insert_method, first_value, expected_rows",
    [
        pytest.param(("Tuple(A UInt8)", "Tuple(UInt8)"), None, "insert", 13, [({"A": 13},), ((79,),)], id="named-unnamed"),
        pytest.param(
            ("Tuple(`values` String)", "Tuple(a UInt8)"),
            ("Tuple(values String)", "Tuple(a UInt8)"),
            "insert_df",
            "user_1",
            [({"values": "user_1"},), ({"a": 79},)],
            id="values",
        ),
        pytest.param(
            ("Tuple(`from` UInt8)", "Tuple(b UInt8)"),
            ("Tuple(from UInt8)", "Tuple(b UInt8)"),
            "insert",
            13,
            [({"from": 13},), ({"b": 79},)],
            id="from",
        ),
    ],
)
def test_variant_tuple_insert_order(
    client_factory,
    call,
    table_context,
    native_codec,
    explicit_types,
    member_types,
    legacy_member_types,
    insert_method,
    first_value,
    expected_rows,
):
    if native_codec == "rust_strict":
        core = pytest.importorskip("_ch_core")
        if getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0) < 1:
            pytest.skip("Requires Rust Variant wire order support")
    client = client_factory(native_codec=native_codec)
    legacy_order = legacy_member_types is not None and not client.min_version("26.5")
    table = "variant_tuple_insert_order"
    first, second = member_types
    declaration = f"Variant({second}, {first})"
    with table_context(table, ["id UInt8", f"v {declaration}"], settings={"allow_suspicious_variant_types": 1}):
        rows = [[1, typed_variant((first_value,), first)], [2, typed_variant((79,), second)]]
        options = {"column_names": ["id", "v"], "column_type_names": ["UInt8", declaration]} if explicit_types else {}
        observer = client_factory(interface="http", native_codec="python")
        if insert_method == "insert_df":
            pd = pytest.importorskip("pandas")
            write = client.insert_df
            data = pd.DataFrame(rows, columns=["id", "v"])
        else:
            write = client.insert
            data = rows
        if legacy_order and explicit_types:
            with pytest.raises(NotSupportedError, match="Variant member order differs"):
                call(write, table, data, **options)
            assert call(observer.query, f"SELECT count() FROM {table}").first_row == (0,)
            return
        call(write, table, data, **options)
        server_types = legacy_member_types if legacy_order else member_types
        result = call(observer.query, f"SELECT toString(variantType(v)) FROM {table} ORDER BY id")
        assert result.result_rows == [(name,) for name in server_types]
        result = call(client.query, f"SELECT v FROM {table} ORDER BY id")
        assert result.result_rows == expected_rows
        assert [member.name for member in result.column_types[0].element_types] == [
            get_from_name(name).name for name in sorted(server_types)
        ]


@pytest.fixture
def require_rust_insert(monkeypatch):
    core = pytest.importorskip("_ch_core")
    if getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0) < 1:
        pytest.skip("Requires Rust Variant wire order support")

    def fail(*args, **kwargs):
        pytest.fail("Insert fell back to the Python codec")

    monkeypatch.setattr(NativeTransform, "build_insert", fail)


@pytest.mark.local_only
@pytest.mark.usefixtures("require_rust_insert")
@pytest.mark.parametrize(
    "native_codec, aliases",
    [("rust", False), ("rust_strict", False), ("rust", True)],
)
def test_variant_json_skip_insert_order(client_factory, call, table_context, native_codec, aliases):
    client = client_factory(native_codec=native_codec)
    type_available(client, "json")
    table = "variant_json_skip_insert_order"
    first, second = "JSON(SKIP a)", "JSON(SKIP skip)"
    members = [first, second]
    if aliases:
        members.extend(("Tuple(a Bool, b Int8)", "Tuple(a Boolean)"))
    declaration = f"Variant({', '.join(members)})"
    with table_context(table, ["id UInt8", f"v {declaration}"], settings={"allow_suspicious_variant_types": 1}):
        observer = client_factory(interface="http", native_codec="python")
        data = [[1, typed_variant({"x": 13}, first)], [2, typed_variant({"y": 79}, second)]]
        call(client.insert, table, data, column_names=["id", "v"], column_type_names=["UInt8", declaration])
        result = call(observer.query, f"SELECT toString(variantType(v)) FROM {table} ORDER BY id")
        assert result.result_rows == [(first,), (second,)]


@pytest.mark.local_only
@pytest.mark.usefixtures("require_rust_insert")
@pytest.mark.parametrize("native_codec", ["rust", "rust_strict"])
@pytest.mark.parametrize("explicit_types", [False, True], ids=["inferred", "explicit"])
@pytest.mark.parametrize(
    "member, value, expected, scalar_type, scalar",
    [
        pytest.param("Tuple(x JSON(SKIP skip))", ({"skip": 13, "kept": 79},), {"x": {"kept": 79}}, "String", "user_1", id="tuple"),
        pytest.param("Map(String, JSON(SKIP skip))", {"k": {"skip": 13, "kept": 79}}, {"k": {"kept": 79}}, "UInt64", 13, id="map"),
    ],
)
def test_variant_json_skip_wrapped_insert(
    client_factory, call, table_context, native_codec, explicit_types, member, value, expected, scalar_type, scalar
):
    client = client_factory(native_codec=native_codec)
    type_available(client, "json")
    table = "variant_json_skip_wrapped_insert"
    declaration = f"Variant({member}, {scalar_type})"
    with table_context(table, ["id UInt8", f"v {declaration}"]):
        observer = client_factory(interface="http", native_codec="python")
        data = [[1, typed_variant(value, member)], [2, scalar]]
        column_type_names = ["UInt8", declaration] if explicit_types else None
        call(client.insert, table, data, column_names=["id", "v"], column_type_names=column_type_names)
        result = call(observer.query, f"SELECT v, toString(variantType(v)) FROM {table} ORDER BY id")
        assert result.result_rows == [(expected, member), (scalar, scalar_type)]


@pytest.mark.local_only
def test_variant_json_skip_guard_keeps_consistent_aliases(client_factory, call, table_context):
    core = pytest.importorskip("_ch_core")
    if getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0) < 1:
        pytest.skip("Requires Rust Variant wire order support")
    client = client_factory(native_codec="rust_strict")
    table = "variant_guard_consistent_aliases"
    declaration = "Variant(Bool, Boolean, String)"
    with table_context(table, ["id UInt8", f"v {declaration}"]):
        call(
            client.insert,
            table,
            [[1, typed_variant(True, "Bool")], [2, "user_1"]],
            column_names=["id", "v"],
            column_type_names=["UInt8", declaration],
        )
        result = call(client.query, f"SELECT v, toString(variantType(v)) FROM {table} ORDER BY id")
        assert result.result_rows == [(True, "Bool"), ("user_1", "String")]


@pytest.mark.local_only
def test_variant_tuple_json_path_insert_on_legacy_http(param_client, call, table_context, test_config):
    if test_config.interface != "http" or param_client.min_version("26.5"):
        pytest.skip("Checks inserts with explicit JSON typed paths over HTTP before ClickHouse 26.5")
    table = "variant_tuple_json_path"
    type_name = "JSON(p Variant(Tuple(a UInt8), Tuple(`values` UInt8)))"
    with table_context(table, ["id UInt8", f"j {type_name}"], settings={"allow_suspicious_variant_types": 1}):
        call(
            param_client.insert,
            table,
            [[1, {"p": {"a": 13}}], [2, {"p": {"values": 79}}]],
            column_names=["id", "j"],
            column_type_names=["UInt8", type_name],
        )
        result = call(param_client.query, f"SELECT toString(variantType(j.p)) FROM {table} ORDER BY id")
        assert result.result_rows == [("Tuple(a UInt8)",), ("Tuple(values UInt8)",)]


@pytest.mark.local_only
def test_variant_tuple_tcp_rejects_mismatched_wire_order(client_factory, call, table_context, test_config):
    if test_config.interface != "tcp":
        pytest.skip("Checks the TCP insert schema")
    core = pytest.importorskip("_ch_core")
    if getattr(core, "VARIANT_WIRE_ORDER_API_VERSION", 0) < 1:
        pytest.skip("Requires Rust Variant wire order support")
    table = "variant_tuple_tcp_mismatched_order"
    type_name = "Variant(Tuple(UInt8), Tuple(A UInt8))"
    with table_context(table, [f"v {type_name}"], order_by="()", settings={"allow_suspicious_variant_types": 1}):
        client = client_factory(native_codec="python")
        wrong_order = _get_from_server_name(type_name)
        context = InsertContext(table, ["v"], [wrong_order], [[typed_variant((13,), "Tuple(UInt8)")]])
        with pytest.raises(ProgrammingError, match="Variant.*order"):
            call(client.insert, context=context)
        observer = client_factory(interface="http", native_codec="python")
        assert call(observer.query, f"SELECT count() FROM {table}").first_row == (0,)


@pytest.mark.parametrize("named_field, second_type", [("A", "Tuple(UInt8)"), ("values", "Tuple(a UInt8)")])
def test_variant_tuple_python_read_order(client_factory, call, named_field, second_type):
    client = client_factory(native_codec="python")
    first_type = f"Tuple(`{named_field}` UInt8)"
    sql = (
        f"WITH 'Variant({first_type}, {second_type})' AS variant_name "
        f"SELECT if(number = 0, CAST(CAST(tuple(toUInt8(13)), '{first_type}'), variant_name), "
        f"CAST(CAST(tuple(toUInt8(79)), '{second_type}'), variant_name)) AS v FROM numbers(2) ORDER BY number"
    )
    settings = {"allow_suspicious_variant_types": 1}
    result = call(client.query, sql, settings=settings)
    expected_second = (79,) if named_field == "A" else {"a": 79}
    assert result.result_rows == [({named_field: 13},), (expected_second,)]


def test_dynamic_nested(param_client: Client, call, table_context: Callable):
    with table_context("nested_dynamics", ["m2 Map(String, Dynamic)"], order_by="()"):
        data = [({"k4": "string8", "k5": 5000},)]
        call(param_client.insert, "nested_dynamics", data)
        result = call(param_client.query, "SELECT * FROM nested_dynamics").result_set
        assert result[0][0]["k5"] == "5000"


def test_dynamic(param_client: Client, call, table_context: Callable):
    with table_context("basic_dynamic", ["key UInt64", "v1 Dynamic", "v2 Dynamic"]):
        data = [
            [1, 58322, 15.5],
            [3, "bef56f14-0870-4f82-a35e-9a47eff45a5b", 777.25],
            [2, "a string", 55.2],
            [4, [120, 250], 577.22],
        ]
        call(param_client.insert, "basic_dynamic", data)
        result = call(param_client.query, "SELECT * FROM basic_dynamic ORDER BY key").result_set
        assert result[2][1] == "bef56f14-0870-4f82-a35e-9a47eff45a5b"
        assert result[3][1] == "[120, 250]"
        assert result[2][2] == "777.25"


def test_dynamic_shared_variant_table_values(param_client: Client, call, table_context: Callable):
    expressions = ["toDate('2024-01-02')", "toDateTime('2024-01-02 03:04:05')", "[1, 2, 3]", "'hello'", "toDecimal64(1.5, 2)"]
    with table_context("dynamic_shared_variant", ["id UInt8", "shared Dynamic(max_types=0)", "regular Dynamic"]):
        for row_id, expression in enumerate(expressions, 1):
            call(param_client.command, f"INSERT INTO dynamic_shared_variant SELECT {row_id}, {expression}, {expression}")

        result = call(param_client.query, "SELECT * FROM dynamic_shared_variant ORDER BY id").result_set

        assert [row[1] for row in result[:4]] == [row[2] for row in result[:4]]
        assert result[0][1] == datetime.date(2024, 1, 2)
        assert result[2][1] == [1, 2, 3]
        assert result[3][1] == "hello"
        assert result[4][1] == result[4][2] == Decimal("1.50")


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("13::UInt64", 13),
        ("NULL", None),
        ("'user_1'", "user_1"),
        ("unhex('1e01020d4f')", "\x1e\x01\x02\x0d\x4f"),
        ("[13, 79]", [13, 79]),
        ("CAST([], 'Array(UInt8)')", []),
        ("[[13, 79], [], [5]]", [[13, 79], [], [5]]),
        ("[13::Nullable(UInt8), NULL, 79]", [13, None, 79]),
        ("('x', ('macro', 20::UInt64))", ("x", ("macro", 20))),
        ("[('user_1', 13::UInt64), ('user_2', 79::UInt64)]", [("user_1", 13), ("user_2", 79)]),
        ("tuple()", ()),
        ("CAST(('user_1', 13), 'Tuple(label String, count UInt64)')", {"label": "user_1", "count": 13}),
        ("map('user_1', [13, 79])", {"user_1": [13, 79]}),
        ("CAST('{\"a\":[13,79]}', 'JSON')", {"a": [13, 79]}),
        ("tuple(toDate('2024-01-02'))", (datetime.date(2024, 1, 2),)),
    ],
)
def test_dynamic_shared_compound_values(param_client: Client, call, expression, expected):
    shared, regular = call(
        param_client.query, f"SELECT CAST({expression}, 'Dynamic(max_types=0)'), CAST({expression}, 'Dynamic')"
    ).first_row
    assert regular == expected
    assert shared == expected


@pytest.mark.parametrize("formatted", [False, True])
@pytest.mark.parametrize(
    "type_name, value, read_format",
    [
        ("Date", "2024-01-02", "int"),
        ("Date32", "1969-12-31", "int"),
        ("DateTime", "2024-01-02 03:04:05", "int"),
        ("DateTime('America/New_York')", "2024-01-02 03:04:05", "int"),
        ("DateTime64(3)", "2024-01-02 03:04:05.125", "int"),
        ("DateTime64(3, 'America/New_York')", "2024-01-02 03:04:05.125", "int"),
        ("UUID", "00010203-0405-0607-0809-0a0b0c0d0e0f", "string"),
        ("IPv4", "4.3.2.1", "string"),
        ("IPv6", "2001:db8::13", "string"),
        ("BFloat16", "0", "native"),
        ("Time", "-01:02:03", "int"),
        ("Time64(3)", "-01:02:03.125", "int"),
    ],
)
def test_dynamic_shared_scalar_values(param_client: Client, call, test_config: TestConfig, formatted, type_name, value, read_format):
    base_type = type_name.split("(")[0]
    settings = {}
    if base_type in ("Time", "Time64"):
        if test_config.cloud or "enable_time_time64_type" not in param_client.server_settings:
            pytest.skip("Time/Time64 require an available, configurable enable_time_time64_type setting")
        settings["enable_time_time64_type"] = 1
    shared, regular = call(
        param_client.query,
        f"WITH {{value:String}}::{type_name} AS v SELECT CAST(v, 'Dynamic(max_types=0)'), CAST(v, 'Dynamic')",
        parameters={"value": value},
        settings=settings,
        query_formats={base_type.swapcase(): read_format} if formatted else None,
    ).first_row
    assert shared == regular
    assert not isinstance(shared, bytes)


@pytest.mark.parametrize("type_name", ["DateTime('America/New_York')", "DateTime64(3, 'America/New_York')"])
def test_dynamic_shared_scalar_column_timezone(param_client: Client, call, type_name):
    shared, regular = call(
        param_client.query,
        f"WITH '2024-01-02 03:04:05'::{type_name} AS v SELECT CAST(v, 'Dynamic(max_types=0)') AS shared, CAST(v, 'Dynamic') AS regular",
        column_tzs={"shared": "Asia/Tokyo", "regular": "Asia/Tokyo"},
    ).first_row
    assert shared == regular
    assert shared.utcoffset() == datetime.timedelta(hours=9)


@pytest.mark.parametrize("use_extended_dtypes", [True, False])
@pytest.mark.parametrize(
    "expression, expected",
    [
        ("[13, 0, 79]", [13, 0, 79]),
        ("tuple(0::UInt8)", (0,)),
        ("tuple(0.0::Float64)", (0.0,)),
        ("tuple(false)", (False,)),
        ("('x', ('macro', 20::UInt64))", ("x", ("macro", 20))),
        ("map('user_1', [13, 79])", {"user_1": [13, 79]}),
        ("13::UInt64", 13),
        ("0::UInt64", 0),
        ("false", False),
    ],
)
def test_dynamic_shared_values_dataframe(param_client: Client, call, use_extended_dtypes, expression, expected):
    pytest.importorskip("pandas")
    frame = call(
        param_client.query_df,
        f"SELECT CAST({expression}, 'Dynamic(max_types=0)') AS shared, CAST({expression}, 'Dynamic') AS regular",
        use_extended_dtypes=use_extended_dtypes,
    )
    assert frame.iloc[0, 1] == expected
    assert frame.iloc[0, 0] == expected


def test_json_shared_dynamic_compound_dataframe(param_client: Client, call):
    pytest.importorskip("pandas")
    value = {"a": ["template", "x", ["macro", 20], "y"]}
    frame = call(
        param_client.query_df,
        "SELECT {value:String}::JSON(max_dynamic_types=0) AS shared, {value:String}::JSON AS regular",
        parameters={"value": json.dumps(value)},
        settings={"input_format_json_infer_array_of_dynamic_from_array_of_different_types": 1},
    )
    assert frame.iloc[0, 1] == value
    assert frame.iloc[0, 0] == value


@pytest.mark.parametrize(
    "select, expected",
    [
        ("{value:String}::JSON(max_dynamic_paths=0)", lambda v: v),
        ("[{value:String}::JSON(max_dynamic_paths=0)]", lambda v: [v]),
        ("map('user_1', {value:String}::JSON(max_dynamic_paths=0))", lambda v: {"user_1": v}),
        ("tuple({value:String}::JSON(max_dynamic_paths=0), 'user_2')", lambda v: (v, "user_2")),
        ("[tuple({value:String}::JSON(max_dynamic_paths=0), 'user_2')]", lambda v: [(v, "user_2")]),
    ],
)
@pytest.mark.parametrize("use_extended_dtypes, max_str_len", [(True, 0), (False, 0), (False, 20)])
def test_json_shared_data_dataframe(param_client: Client, call, select, expected, use_extended_dtypes, max_str_len):
    pytest.importorskip("pandas")
    value = {"a": 13, "s": "user_1", "f": 1.5, "arr": [1, 2], "obj": {"k": "v"}, "zero": 0, "no": False, "empty": ""}
    kwargs = {"parameters": {"value": json.dumps(value)}, "max_str_len": max_str_len}
    query = f"SELECT {select} AS j"
    assert call(param_client.query, query, **kwargs).first_row[0] == expected(value)
    frame = call(param_client.query_df, query, use_extended_dtypes=use_extended_dtypes, **kwargs)
    assert frame.iloc[0, 0] == expected(value)
    np_result = call(param_client.query_np, query, **kwargs)
    assert np_result[0][0] == expected(value)


@pytest.mark.parametrize("json_type", ["JSON(max_dynamic_types=0)", "JSON(max_dynamic_paths=0)", "JSON"])
def test_json_shared_dynamic_compound_values(param_client: Client, call, json_type):
    value = {"a": ["template", "x", ["macro", 20], "y"], "n": [13, None, 79], "obj": [{"k": "v"}], "empty": []}
    result = call(
        param_client.query,
        f"SELECT {{value:String}}::{json_type}",
        parameters={"value": json.dumps(value)},
        settings={"input_format_json_infer_array_of_dynamic_from_array_of_different_types": 1},
    )
    assert result.first_row[0] == value


@pytest.mark.parametrize("shape", ["scalar", "array", "tuple", "array_tuple"])
@pytest.mark.parametrize(
    "expression, query_formats, expected",
    [
        ("map('n', 13, 'n', 79)", {"mAp": "pairs"}, [("n", 13), ("n", 79)]),
        ("CAST(('user_1', 13), 'Tuple(label String, count UInt64)')", {"Tuple": "tuple"}, ("user_1", 13)),
        (
            "CAST(('user_1', 13), 'Tuple(label String, count UInt64)')",
            {"tUpLe": "json"},
            b'{"label":"user_1","count":13}',
        ),
        ("['user_1']", {"sTrInG": "bytes"}, [b"user_1"]),
        ("[NULL, 'user_1']", {"String": "bytes"}, [None, b"user_1"]),
        ("CAST('{\"a\":[13,79]}', 'JSON')", {"jSoN": "string"}, b'{"a":[13,79]}'),
    ],
)
def test_dynamic_shared_compound_read_formats(param_client: Client, call, shape, expression, query_formats, expected):
    if "tuple" in shape:
        expression = f"tuple({expression})"
        expected = (expected,)
    if "array" in shape:
        expression = f"[{expression}]"
        expected = [expected]
    shared, regular = call(
        param_client.query,
        f"SELECT CAST({expression}, 'Dynamic(max_types=0)'), CAST({expression}, 'Dynamic')",
        query_formats=query_formats,
    ).first_row
    assert regular == expected
    assert shared == expected


@pytest.mark.parametrize("dynamic", [False, True])
def test_json_shared_compound_string_format(param_client: Client, call, dynamic):
    value = {"a": [{"k": [{"n": 13}]}]}
    expression = "{value:String}::JSON(max_dynamic_paths=0)"
    if dynamic:
        expression = f"CAST({expression}, 'Dynamic(max_types=0)')"
    result = call(
        param_client.query,
        f"SELECT {expression}",
        parameters={"value": json.dumps(value)},
        query_formats={"JSON": "string"},
    )
    assert json.loads(result.first_row[0]) == value


@pytest.mark.parametrize("use_none", [True, False])
@pytest.mark.parametrize(
    "expression, query_formats, expected_none, expected_default",
    [
        ("[13::Nullable(UInt8), NULL, 79]", {}, [13, None, 79], [13, 0, 79]),
        ("[13::Nullable(UInt8), NULL, 79]", {"UInt8": "string"}, ["13", "None", "79"], ["13", "0", "79"]),
        ("tuple(NULL::Nullable(String))", {}, (None,), ("",)),
        ("tuple(NULL::Nullable(String))", {"String": "bytes"}, (None,), (b"",)),
        ("[NULL::Nullable(Date)]", {}, [None], [datetime.date(1970, 1, 1)]),
        ("[NULL::Nullable(Date)]", {"Date": "int"}, [None], [0]),
        ("NULL", {}, None, None),
    ],
)
def test_dynamic_shared_nullable_values(param_client: Client, call, use_none, expression, query_formats, expected_none, expected_default):
    shared, regular = call(
        param_client.query,
        f"SELECT CAST({expression}, 'Dynamic(max_types=0)'), CAST({expression}, 'Dynamic')",
        use_none=use_none,
        query_formats=query_formats,
    ).first_row
    expected = expected_none if use_none else expected_default
    assert regular == expected
    assert shared == expected


@pytest.mark.parametrize("use_none", [True, False])
@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("value", [{}, {"a": None}, {"a": 79}])
def test_dynamic_shared_json_typed_nullable_paths(param_client: Client, call, use_none, nested, value):
    path = "a.n" if nested else "a"
    payload = {"a": {"n": value["a"]}} if nested and "a" in value else value
    expression = f"CAST({{value:String}}, 'JSON({path} Nullable(UInt8))')"
    shared, regular = call(
        param_client.query,
        f"SELECT CAST({expression}, 'Dynamic(max_types=0)'), CAST({expression}, 'Dynamic')",
        parameters={"value": json.dumps(payload)},
        use_none=use_none,
    ).first_row
    expected_value = value.get("a")
    if expected_value is None and not use_none:
        expected_value = 0
    expected = {"a": {"n": expected_value}} if nested else {"a": expected_value}
    assert regular == expected
    assert shared == expected


def test_basic_json(param_client: Client, call, table_context: Callable):
    with table_context("new_json_basic", ["key Int32", "value JSON", "null_value JSON"]):
        jv3 = {"key3": 752, "value.2": "v2_rules", "blank": None}
        jv1 = {"key1": 337, "value.2": "vvvv", "HKD@spéçiäl": "Special K", "blank": "not_really_blank"}
        njv2 = {"nk1": -302, "nk2": {"sub1": 372, "sub2": "a string"}}
        njv3 = {"nk1": 5832.44, "nk2": {"sub1": 47788382, "sub2": "sub2val", "sub3": "sub3str", "space key": "spacey"}}
        call(param_client.insert, "new_json_basic", [[5, jv1, None], [20, None, njv2], [25, jv3, njv3]])

        result = call(param_client.query, "SELECT * FROM new_json_basic ORDER BY key").result_set
        json1 = result[0][1]
        assert json1["HKD@spéçiäl"] == "Special K"
        assert "key3" not in json1
        json2 = result[1][2]
        assert json2["nk1"] == -302.0
        assert json2["nk2"]["sub2"] == "a string"
        assert json2["nk2"].get("sub3") is None
        json3 = result[2][1]
        assert json3["value"]["2"] == "v2_rules"
        assert "blank" not in json3
        assert "key1" not in json3
        assert json3["key3"] == 752
        null_json3 = result[2][2]
        assert null_json3["nk2"]["space key"] == "spacey"

        set_write_format("JSON", "string")
        call(param_client.insert, "new_json_basic", [[999, '{"key4": 283, "value.2": "str_value"}', '{"nk1":53}']])
        result = call(param_client.query, "SELECT value.key4, null_value.nk1 FROM new_json_basic ORDER BY key").result_set
        assert result[3][0] == 283
        assert result[3][1] == 53


def test_json_escaped_dots_roundtrip(param_client: Client, call, table_context: Callable):
    if param_client.server_settings.get("json_type_escape_dots_in_keys") is None:
        pytest.skip("json_type_escape_dots_in_keys setting unavailable on this server version")

    # Sent per request. A session SET only reaches one Cloud replica.
    call(param_client.set_client_setting, "json_type_escape_dots_in_keys", 1)
    with table_context("json_dots_escape", ["value JSON"], order_by="()"):
        payload = {"a.b": 123, "c": {"d.e": 456}}
        call(param_client.insert, "json_dots_escape", [[payload]])
        result = call(param_client.query, "SELECT value FROM json_dots_escape").result_set
        returned = result[0][0]

        assert "a.b" in returned
        assert "c" in returned
        assert "d.e" in returned["c"]
        assert returned["a.b"] == 123
        assert returned["c"]["d.e"] == 456

    # with escaping disabled dots create nested structure
    call(param_client.set_client_setting, "json_type_escape_dots_in_keys", 0)
    with table_context("json_dots_no_escape", ["value JSON"], order_by="()"):
        payload = {"a.b": 789}
        call(param_client.insert, "json_dots_no_escape", [[payload]])
        result = call(param_client.query, "SELECT value FROM json_dots_no_escape").result_set
        returned = result[0][0]

        assert "a" in returned
        assert "b" in returned["a"]
        assert returned["a"]["b"] == 789


def test_typed_json(param_client: Client, call, table_context: Callable):
    with table_context("new_json_typed", ["key Int32", "value JSON(max_dynamic_paths=150, `a.b` DateTime64(3), SKIP a.c)"]):
        v1 = '{"a":{"b":"2020-10-15T10:15:44.877", "c":"skip_me"}}'
        call(param_client.insert, "new_json_typed", [[1, v1]])
        result = call(param_client.query, "SELECT * FROM new_json_typed ORDER BY key")
        json1 = result.result_set[0][1]
        assert json1["a"]["b"] == datetime.datetime(2020, 10, 15, 10, 15, 44, 877000)


def test_nullable_json(param_client: Client, call, table_context: Callable):
    with table_context("nullable_json", ["key Int32", "value_1 Nullable(JSON)", "value_2 Nullable(JSON)", "value_3 Nullable(JSON)"]):
        v1 = {"item_a": 5, "item_b": 10}

        call(param_client.insert, "nullable_json", [[1, v1, json.dumps(v1), None], [2, v1, None, None]])
        result = call(param_client.query, "SELECT * FROM nullable_json ORDER BY key")
        assert result.result_set[0][1] == v1
        assert result.result_set[1][1] == v1
        assert result.result_set[0][2] == v1
        assert result.result_set[1][2] is None
        assert result.result_set[0][3] is None
        assert result.result_set[1][3] is None


def test_complex_json(param_client: Client, call, table_context: Callable):
    with table_context("new_json_complex", ["key Int32", "value Tuple(t JSON)"]):
        data = [[100, ({"a": "qwe123", "b": "main", "c": None},)]]
        call(param_client.insert, "new_json_complex", data)
        result = call(param_client.query, "SELECT * FROM new_json_complex ORDER BY key")
        json1 = result.result_set[0][1]
        assert json1["t"]["a"] == "qwe123"


def test_json_str_time(param_client: Client, call, test_config: TestConfig):

    if test_config.cloud:
        pytest.skip("Skipping JSON string inference test in cloud env")
    result = call(param_client.query, 'SELECT \'{"timerange": "2025-01-01T00:00:00+0000"}\'::JSON').result_set
    assert result[0][0]["timerange"] == datetime.datetime(2025, 1, 1)

    # The following query is broken -- looks like something to do with Nullable(String) in the Tuple
    # result = test_client.query("SELECT'{\"k\": [123, \"xyz\"]}'::JSON",
    #                           settings={'input_format_json_read_numbers_as_strings': 0}).result_set


def test_typed_variant_ambiguous_scalars(param_client: Client, call, table_context: Callable):
    with table_context("variant_ambig_scalars", ["key Int32", "v1 Variant(Int64, Float64)"]):
        data = [[1, typed_variant(57, "Int64")], [2, typed_variant(57, "Float64")], [3, None]]
        call(param_client.insert, "variant_ambig_scalars", data)
        result = call(param_client.query, "SELECT * FROM variant_ambig_scalars ORDER BY key").result_set
        assert result[0][1] == 57
        assert result[1][1] == 57
        assert result[2][1] is None


def test_typed_variant_mixed_with_inference(param_client: Client, call, table_context: Callable):
    with table_context("variant_mixed_infer", ["key Int32", "v1 Variant(Int64, String, Float64)"]):
        data = [[1, typed_variant(57, "Int64")], [2, "hello"], [3, 3.14]]
        call(param_client.insert, "variant_mixed_infer", data)
        result = call(param_client.query, "SELECT * FROM variant_mixed_infer ORDER BY key").result_set
        assert result[0][1] == 57
        assert result[1][1] == "hello"
        assert result[2][1] == 3.14


def test_typed_variant_validation():
    with pytest.raises(DataError):
        typed_variant(42, "Itn32")
    with pytest.raises(DataError):
        typed_variant(42, "NotAType")
    with pytest.raises(DataError):
        typed_variant(None, "Int32")


def test_typed_variant_member_mismatch(param_client: Client, call, table_context: Callable):
    with table_context("variant_mismatch", ["key Int32", "v1 Variant(Int32, String)"]):
        with pytest.raises(DataError):
            call(param_client.insert, "variant_mismatch", [[1, typed_variant(57, "Float64")]])


def test_variant_in_tuple(param_client: Client, call, table_context: Callable):
    with table_context("variant_in_tuple", ["key Int32", "t1 Tuple(Int64, Variant(Bool, String, Int32))"]):
        data = [[1, (-40, True)], [2, (340283, "str")], [3, (0, 55)]]
        call(param_client.insert, "variant_in_tuple", data)
        result = call(param_client.query, "SELECT * FROM variant_in_tuple ORDER BY key").result_set
        assert result[0][1] == (-40, True)
        assert result[1][1] == (340283, "str")
        assert result[2][1] == (0, 55)


def test_typed_variant_name_normalization(param_client: Client, call, table_context: Callable):
    with table_context("variant_norm", ["key Int32", "v1 Variant(Decimal(10, 2), String)"]):
        data = [[1, typed_variant(Decimal("1.50"), "Decimal(10,2)")]]
        call(param_client.insert, "variant_norm", data)
        result = call(param_client.query, "SELECT * FROM variant_norm ORDER BY key").result_set
        assert result[0][1] == Decimal("1.50")


@pytest.mark.local_only
def test_insert_described_variant_named_tuple(param_client, call, table_context):
    table = "test_insert_described_variant_named_tuple"
    named_type = "Map(String, Tuple(a UInt8))"
    unnamed_type = "Map(String, Tuple(UInt8))"
    variant_type = f"Variant({named_type}, {unnamed_type})"
    with table_context(table, ["key UInt8", f"v {variant_type}"], settings={"allow_suspicious_variant_types": 1}):
        rows = [(13, typed_variant({"key": {"a": 13}}, named_type)), (79, typed_variant({"key": (79,)}, unnamed_type))]
        call(param_client.insert, table, rows)
        result = call(param_client.query, f"SELECT key, v, variantType(v) FROM {table} ORDER BY key")
        assert result.result_rows == [(key, tagged.value, tagged.type_name) for key, tagged in rows]


@pytest.mark.parametrize(
    "variant_type, rows",
    [
        ("Variant(Float32, Float64)", [("Float32", 13.5), ("Float64", 79.25)]),
        ("Variant(Int32, Int64)", [("Int32", 13), ("Int64", 79)]),
        ("Variant(Array(UInt32), Array(String))", [("Array(UInt32)", [13, 79]), ("Array(String)", ["user_1", "user_2"])]),
    ],
)
def test_variant_read_typed_format(param_client: Client, call, table_context: Callable, variant_type, rows):
    with table_context("variant_read_typed", ["key Int32", f"v1 {variant_type}"], settings={"allow_suspicious_variant_types": 1}):
        null_key = len(rows) + 1
        data = [[ix + 1, typed_variant(value, type_name)] for ix, (type_name, value) in enumerate(rows)]
        data.append([null_key, None])
        call(param_client.insert, "variant_read_typed", data)

        # typed format recovers the per-row alternative identity
        typed = call(param_client.query, "SELECT * FROM variant_read_typed ORDER BY key", query_formats={"Variant": "typed"}).result_set
        for ix, (type_name, value) in enumerate(rows):
            tv = typed[ix][1]
            assert isinstance(tv, TypedVariant)
            assert tv.type_name == type_name
            assert tv.value == value
        assert typed[null_key - 1][1] is None

        # default (native) format is unchanged: bare values, no wrapper
        native = call(param_client.query, "SELECT * FROM variant_read_typed ORDER BY key").result_set
        for ix, (_type_name, value) in enumerate(rows):
            assert not isinstance(native[ix][1], TypedVariant)
            assert native[ix][1] == value
        assert native[null_key - 1][1] is None

        # round-trip: re-insert the typed values, dispatch by type_name
        roundtrip = [[100 + ix, typed[ix][1]] for ix in range(len(rows))]
        call(param_client.insert, "variant_read_typed", roundtrip)
        rt = call(
            param_client.query,
            "SELECT * FROM variant_read_typed WHERE key >= 100 ORDER BY key",
            query_formats={"Variant": "typed"},
        ).result_set
        for ix, (type_name, value) in enumerate(rows):
            assert rt[ix][1].type_name == type_name
            assert rt[ix][1].value == value


def test_json_with_many_paths(param_client: Client, call, table_context: Callable):
    """Test JSON with many dynamic paths to exercise the shared data structure."""
    with table_context("json_many_paths", ["id Int32", "data JSON(max_dynamic_paths=5)"]):
        large_json = {f"key_{i}": f"value_{i}" for i in range(20)}
        call(param_client.insert, "json_many_paths", [[1, large_json]])
        result = call(param_client.query, "SELECT * FROM json_many_paths").result_set

        assert result[0][0] == 1
        returned_json = result[0][1]
        assert isinstance(returned_json, dict)
        assert len(returned_json) == 20
        for i in range(20):
            assert f"key_{i}" in returned_json
            assert returned_json[f"key_{i}"] == f"value_{i}"


def test_json_with_long_values(param_client: Client, call, table_context: Callable):
    """Test JSON shared data with long string values (>127 chars) to verify VarInt decoding."""
    with table_context("json_long_values", ["id Int32", "data JSON(max_dynamic_paths=2)"]):
        short_val = "a" * 10
        medium_val = "b" * 150
        long_val = "c" * 300

        test_json = {
            "key_0": short_val,
            "key_1": medium_val,
            "key_2": long_val,
        }
        call(param_client.insert, "json_long_values", [[1, test_json]])
        result = call(param_client.query, "SELECT * FROM json_long_values").result_set

        assert result[0][0] == 1
        returned_json = result[0][1]
        assert isinstance(returned_json, dict)
        assert returned_json["key_0"] == short_val
        assert returned_json["key_1"] == medium_val
        assert returned_json["key_2"] == long_val


def test_json_shared_data_primitive_types(param_client: Client, call, table_context: Callable):
    """Tests round-trip of integers, floats, booleans, strings, and NULL in shared data."""

    with table_context("json_primitive_types", ["id Int32", "data JSON(max_dynamic_paths=2)"]):
        test_data = {
            "int8_val": -100,
            "int16_val": -30000,
            "int32_val": -2000000000,
            "int64_val": -9000000000000000000,
            "uint8_val": 200,
            "uint16_val": 60000,
            "uint32_val": 4000000000,
            "uint64_val": 18000000000000000000,
            "float32_val": 3.14159,
            "float64_val": 2.718281828459045,
            "bool_true": True,
            "bool_false": False,
            "string_val": "Hello, shared data!",
            "empty_string": "",
            "long_string": "x" * 200,
            "null_val": None,
            "zero_int": 0,
            "zero_float": 0.0,
            "negative_float": -123.456,
            "negative_int": -1,
        }

        call(param_client.insert, "json_primitive_types", [[1, test_data]])
        result = call(param_client.query, "SELECT * FROM json_primitive_types").result_set

        assert result[0][0] == 1
        returned = result[0][1]
        assert isinstance(returned, dict)

        assert returned["int8_val"] == test_data["int8_val"]
        assert returned["int16_val"] == test_data["int16_val"]
        assert returned["int32_val"] == test_data["int32_val"]
        assert returned["int64_val"] == test_data["int64_val"]
        assert returned["uint8_val"] == test_data["uint8_val"]
        assert returned["uint16_val"] == test_data["uint16_val"]
        assert returned["uint32_val"] == test_data["uint32_val"]
        assert returned["uint64_val"] == test_data["uint64_val"]
        assert returned["float32_val"] == pytest.approx(test_data["float32_val"])
        assert returned["float64_val"] == pytest.approx(test_data["float64_val"])
        assert returned["bool_true"] is test_data["bool_true"]
        assert returned["bool_false"] is test_data["bool_false"]
        assert returned["string_val"] == test_data["string_val"]
        assert returned["empty_string"] == test_data["empty_string"]
        assert returned["long_string"] == test_data["long_string"]
        assert "null_val" not in returned
        assert returned["zero_int"] == test_data["zero_int"]
        assert returned["zero_float"] == pytest.approx(test_data["zero_float"])
        assert returned["negative_float"] == pytest.approx(test_data["negative_float"])
        assert returned["negative_int"] == test_data["negative_int"]


def test_json_shared_data_multiple_rows(param_client: Client, call, table_context: Callable):
    """Test JSON shared data with multiple rows to ensure consistent decoding."""

    with table_context("json_multirow", ["id Int32", "data JSON(max_dynamic_paths=2)"]):
        test_data = [
            {"a": "string_val", "b": 100, "c": 3.14, "d": True, "e": "more"},
            {"a": 57, "b": "different", "c": False, "d": 2.718, "e": -999},
            {"a": 0, "b": 0.0, "c": "", "d": None, "e": False},
        ]
        rows = [[i + 1, data] for i, data in enumerate(test_data)]

        call(param_client.insert, "json_multirow", rows)
        result = call(param_client.query, "SELECT * FROM json_multirow ORDER BY id").result_set

        # Row 1
        assert result[0][0] == 1
        row1 = result[0][1]
        assert row1["a"] == test_data[0]["a"]
        assert row1["b"] == test_data[0]["b"]
        assert row1["c"] == pytest.approx(test_data[0]["c"])
        assert row1["d"] is test_data[0]["d"]
        assert row1["e"] == test_data[0]["e"]

        # Row 2
        assert result[1][0] == 2
        row2 = result[1][1]
        assert row2["a"] == test_data[1]["a"]
        assert row2["b"] == test_data[1]["b"]
        assert row2["c"] is test_data[1]["c"]
        assert row2["d"] == pytest.approx(test_data[1]["d"])
        assert row2["e"] == test_data[1]["e"]

        # Row 3
        assert result[2][0] == 3
        row3 = result[2][1]
        assert row3["a"] == test_data[2]["a"]
        assert row3["b"] == pytest.approx(test_data[2]["b"])
        assert row3["c"] == test_data[2]["c"]
        assert "d" not in row3
        assert row3["e"] is test_data[2]["e"]

        # Query column with nulls via dot notation
        result_w_nulls = call(param_client.query, "SELECT data.d FROM json_multirow ORDER BY id").result_set
        assert [result[0] for result in result_w_nulls] == [item["d"] for item in test_data]


def test_json_shared_data_nested_keys(param_client: Client, call, table_context: Callable):
    """Test that dotted keys in shared data are properly nested into dicts."""

    with table_context("json_shared_nested", ["id Int32", "data JSON(max_dynamic_paths=2)"]):
        test_data = {
            "top_a": "stays_dynamic",
            "top_b": "stays_dynamic_too",
            "nested.level1.level2": "deep_value",
            "nested.level1.other": 79,
            "nested.sibling": "sibling_value",
            "flat_overflow": "flat_value",
        }
        call(param_client.insert, "json_shared_nested", [[1, test_data]])
        result = call(param_client.query, "SELECT * FROM json_shared_nested").result_set

        returned = result[0][1]
        assert isinstance(returned, dict)
        assert returned["nested"]["level1"]["level2"] == "deep_value"
        assert returned["nested"]["level1"]["other"] == 79
        assert returned["nested"]["sibling"] == "sibling_value"
        assert returned["flat_overflow"] == "flat_value"


def test_json_dynamic_variant_decoding(param_client: Client, call, table_context: Callable):
    """Test with one nested JSON path changing type across rows."""
    with table_context("json_dyn_variant", ["id Int32", "attributes JSON"]):
        rows = [
            [1, {"agent.value": "computer-use", "meta.region": "us-west-2"}],
            [2, {"agent.value": 2164330, "meta.region": "us-east-1"}],
            [3, {"agent.value": True, "meta.region": "eu-central-1"}],
            [4, {"agent.value": 2.81, "meta.region": "ap-southeast-1"}],
        ]
        call(param_client.insert, "json_dyn_variant", rows)
        result = call(param_client.query, "SELECT * FROM json_dyn_variant ORDER BY id").result_set

        assert result[0][1]["agent"]["value"] == "computer-use"
        assert result[1][1]["agent"]["value"] == 2164330
        assert result[2][1]["agent"]["value"] is True
        assert result[3][1]["agent"]["value"] == pytest.approx(2.81)
        assert result[0][1]["meta"]["region"] == "us-west-2"
        assert result[1][1]["meta"]["region"] == "us-east-1"
        assert result[2][1]["meta"]["region"] == "eu-central-1"
        assert result[3][1]["meta"]["region"] == "ap-southeast-1"


def test_json_dynamic_variant_multiple_rows(param_client: Client, call, table_context: Callable):
    """Test with top-level JSON keys changing type across rows."""
    with table_context("json_dyn_multi", ["id Int32", "data JSON"]):
        rows = [
            [1, {"value": 95, "status": "user_1"}],
            [2, {"value": "user_2", "status": False}],
            [3, {"value": True, "status": 4.5}],
            [4, {"value": 0.0, "status": -10}],
        ]
        call(param_client.insert, "json_dyn_multi", rows)
        result = call(param_client.query, "SELECT * FROM json_dyn_multi ORDER BY id").result_set

        r1 = result[0][1]
        assert r1["value"] == 95
        assert r1["status"] == "user_1"

        r2 = result[1][1]
        assert r2["value"] == "user_2"
        assert r2["status"] is False

        r3 = result[2][1]
        assert r3["value"] is True
        assert r3["status"] == pytest.approx(4.5)

        r4 = result[3][1]
        assert r4["value"] == pytest.approx(0.0)
        assert r4["status"] == -10


def test_json_path_sorts_after_shared_variant(param_client: Client, call, table_context: Callable):
    # Value >= 2^63 forces UInt64 inference on default settings. "UInt64" sorts after
    # "SharedVariant" alphabetically, so this triggers the discriminator misalignment.
    huge_uint = 18000000000000000000
    with table_context("json_sort_uint64", ["id Int32", "j JSON"]):
        call(param_client.insert, "json_sort_uint64", [[1, {"k": huge_uint}]])
        result = call(param_client.query, "SELECT * FROM json_sort_uint64 ORDER BY id").result_set
        assert result[0][1] == {"k": huge_uint}


def test_dynamic_uint64_single_variant(param_client: Client, call, table_context: Callable):
    """Dynamic column whose only active typed variant is UInt64. Without the sort fix this
    would read each row as SharedVariant and crash or return garbage."""
    with table_context("dynamic_uint64", ["id Int32", "d Dynamic"]):
        call(param_client.command, "INSERT INTO dynamic_uint64 SELECT 1, toUInt64(17)")
        call(param_client.command, "INSERT INTO dynamic_uint64 SELECT 2, toUInt64(9223372036854775900)")
        result = call(param_client.query, "SELECT * FROM dynamic_uint64 ORDER BY id").result_set
        assert result[0][1] == 17
        assert result[1][1] == 9223372036854775900


def test_json_shared_data_compound_values(param_client: Client, call, table_context: Callable):
    """Compound values stored in JSON shared data must decode to Python objects.

    max_dynamic_paths=0 forces every path into shared data on insert, so this
    does not depend on merge history.
    """

    with table_context("json_shared_compound", ["id Int32", "data JSON(max_dynamic_paths=0)"]):
        call(
            param_client.command,
            """INSERT INTO json_shared_compound VALUES
               (1, '{"s": "hello", "arr": [{"k": "v"}]}'),
               (2, '{"obj": {"a": "1"}}'),
               (3, '{"nums": [1, 2, 3]}'),
               (4, '{"nested": [[1, 2], [3]]}'),
               (5, '{"nullable": [1, null, 3]}'),
               (6, '{"m": {"x": "1", "y": "2"}}'),
               (7, '{"ds": ["2024-01-15", "2024-02-20"]}'),
               (8, '{"ts": ["2024-01-15 12:30:45"]}'),
               (9, '{"ts64": ["2024-01-15 12:30:45.123"]}'),
               (10, '{"mix": [1, "a", null]}'),
               (11, '{"d": "2024-01-15"}'),
               (12, '{"empty": []}')""",
        )

        rows = {r[0]: r[1] for r in call(param_client.query, "SELECT id, data FROM json_shared_compound ORDER BY id").result_set}

        # the reported case: array of objects
        assert rows[1]["arr"] == [{"k": "v"}]
        # scalar path unchanged (guards against regression)
        assert rows[1]["s"] == "hello"
        # nested objects flatten into dotted scalar paths, not compound values
        assert rows[2]["obj"] == {"a": "1"}
        assert rows[3]["nums"] == [1, 2, 3]
        assert rows[4]["nested"] == [[1, 2], [3]]
        assert rows[5]["nullable"] == [1, None, 3]
        assert rows[6]["m"] == {"x": "1", "y": "2"}
        # date and datetime strings infer as Array(Nullable(Date)) and
        # Array(Nullable(DateTime)) under default settings. Expected temporal
        # values come from a regular column decode of the same literals so the
        # assertions hold for any server timezone.
        expected_ts, expected_ts64 = call(
            param_client.query,
            "SELECT toDateTime('2024-01-15 12:30:45'), toDateTime64('2024-01-15 12:30:45.123', 9)",
        ).result_set[0]
        assert rows[7]["ds"] == [datetime.date(2024, 1, 15), datetime.date(2024, 2, 20)]
        assert rows[8]["ts"] == [expected_ts]
        assert rows[9]["ts64"] == [expected_ts64]
        # Heterogeneous arrays infer as Array(Nullable(Dynamic)) when the server
        # supports it, otherwise every element coerces to String.
        mixed_setting = param_client.server_settings.get("input_format_json_infer_array_of_dynamic_from_array_of_different_types")
        if mixed_setting is not None and mixed_setting.value == "1":
            assert rows[10]["mix"] == [1, "a", None]
        else:
            assert rows[10]["mix"] == ["1", "a", None]
        # top-level non-string scalar outside the legacy discriminator table
        assert rows[11]["d"] == datetime.date(2024, 1, 15)
        assert rows[12]["empty"] == []
