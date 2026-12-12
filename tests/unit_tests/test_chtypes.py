from datetime import datetime, timedelta, timezone

import pytest

from clickhouse_connect.datatypes.base import _TypeArgs, type_map
from clickhouse_connect.datatypes.container import Nested
from clickhouse_connect.datatypes.dynamic import typed_variant
from clickhouse_connect.datatypes.registry import _WRAPPER_TYPE_ARGS
from clickhouse_connect.datatypes.registry import get_from_name as gfn
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.models import ColumnDef
from clickhouse_connect.driver.query import QueryContext

INTERVAL_TYPES = (
    "IntervalYear",
    "IntervalQuarter",
    "IntervalMonth",
    "IntervalWeek",
    "IntervalDay",
    "IntervalHour",
    "IntervalMinute",
    "IntervalSecond",
    "IntervalMillisecond",
    "IntervalMicrosecond",
    "IntervalNanosecond",
)


@pytest.mark.parametrize(
    "pretty, compact",
    [
        ("Map(String, Tuple(\n    a UInt8))", "Map(String, Tuple(a UInt8))"),
        ("Tuple(\n    a Tuple(\n        b UInt8,\n        c String),\n    d UInt8)", "Tuple(a Tuple(b UInt8, c String), d UInt8)"),
        ("Array(Array(Tuple(\n    a UInt8,\n    b String)))", "Array(Array(Tuple(a UInt8, b String)))"),
        (
            "Variant(Map(String, Tuple(UInt8)), Map(String, Tuple(\n    a UInt8)))",
            "Variant(Map(String, Tuple(UInt8)), Map(String, Tuple(a UInt8)))",
        ),
        ("Array(Tuple(\n    a UInt8,\n    b String))", "Array(Tuple(a UInt8, b String))"),  # Flattened Nested column
        ("Tuple(\n    a Enum8('left,(\\n right)' = 13),\n    b UInt8)", "Tuple(a Enum8('left,(\\n right)' = 13), b UInt8)"),
        ("Nullable(Tuple(a UInt8, b String))", "Nullable(Tuple(a UInt8, b String))"),
        ("UInt8", "UInt8"),
    ],
)
def test_describe_type_name(pretty, compact):
    column = ColumnDef("value", pretty, "", "", "", "", "")
    assert column.type_name == compact


def test_type_argument_metadata():
    expected = {
        "AggregateFunction": _TypeArgs(1, None, variadic_nested=1),
        "Array": _TypeArgs(1, 1, nested=(0,)),
        "DateTime": _TypeArgs(0, 1),
        "DateTime64": _TypeArgs(1, 2, integer_bounds=((0, 0, 9),)),
        "Decimal": _TypeArgs(2, 2, integer_bounds=((0, 1, 76), (1, 0, 76))),
        "Decimal32": _TypeArgs(1, 1, integer_bounds=((0, 0, 9),)),
        "Decimal64": _TypeArgs(1, 1, integer_bounds=((0, 0, 18),)),
        "Decimal128": _TypeArgs(1, 1, integer_bounds=((0, 0, 38),)),
        "Decimal256": _TypeArgs(1, 1, integer_bounds=((0, 0, 76),)),
        "Dynamic": _TypeArgs(0, 1, integer_bounds=(("max_types", 0, 254),)),
        "Enum": _TypeArgs(1, None, integer_bounds=(("value", -32768, 32767),)),
        "Enum8": _TypeArgs(1, None, integer_bounds=(("value", -128, 127),)),
        "Enum16": _TypeArgs(1, None, integer_bounds=(("value", -32768, 32767),)),
        "FixedString": _TypeArgs(1, 1, integer_bounds=((0, 1, None),)),
        "JSON": _TypeArgs(
            0,
            None,
            integer_bounds=(("max_dynamic_paths", 0, 10000), ("max_dynamic_types", 0, 254)),
        ),
        "Map": _TypeArgs(2, 2, nested=(0, 1)),
        "Nested": _TypeArgs(1, None, variadic_nested=0),
        "QBit": _TypeArgs(2, 2, nested=(0,), integer_bounds=((1, 1, None),)),
        "SimpleAggregateFunction": _TypeArgs(2, 2, nested=(1,)),
        "Time64": _TypeArgs(1, 1, integer_bounds=((0, 0, 9),)),
        "Tuple": _TypeArgs(0, None, variadic_nested=0),
        "Variant": _TypeArgs(1, None, variadic_nested=0),
    }

    assert {name: type_map[name]._type_args for name in expected} == expected
    assert _WRAPPER_TYPE_ARGS == {
        "LowCardinality": _TypeArgs(1, 1, nested=(0,)),
        "Nullable": _TypeArgs(1, 1, nested=(0,)),
    }
    assert type_map["String"]._type_args == _TypeArgs()


def test_enum_parse():
    enum_type = gfn("Enum8('OZC|8;' = -125, '6MQ4v-t' = -114, 'As7]sEg\\'' = 40, 'v~l$PR5' = 84)")
    assert "OZC|8;" in enum_type._name_map
    enum_type = gfn("Enum8('\\'\"2Af' = 93,'KG;+\\' = -114,'j0' = -40)")
    assert "'\"2Af" in enum_type._name_map
    enum_type = gfn("Enum8('value1' = 7, 'value2'=5)")
    assert enum_type.name == "Enum8('value2' = 5, 'value1' = 7)"
    assert 7 in enum_type._int_map
    assert 5 in enum_type._int_map
    enum_type = gfn(r"Enum16('beta&&' = -3, '' = 0, 'alpha\'' = 3822)")
    assert r"alpha'" == enum_type._int_map[3822]
    assert -3 == enum_type._name_map["beta&&"]


def test_names():
    array_type = gfn("Array(Nullable(FixedString(50)))")
    assert array_type.name == "Array(Nullable(FixedString(50)))"
    array_type = gfn("Array(Enum8('user_name' = 1, 'ip_address' = -2, 'forwarded_ip_address' = 3, 'client_key' = 4))")
    assert array_type.name == ("Array(Enum8('ip_address' = -2, 'user_name' = 1, 'forwarded_ip_address' = 3, 'client_key' = 4))")


def test_nested_parse():
    nested_type = gfn("Nested(str1 String, int32 UInt32)")
    assert nested_type.name == "Nested(str1 String, int32 UInt32)"
    assert isinstance(nested_type, Nested)
    nested_type = gfn("Nested(id Int64, data Nested(inner_key String, inner_map Map(String, UUID)))")
    assert nested_type.name == "Nested(id Int64, data Nested(inner_key String, inner_map Map(String, UUID)))"
    nest = "key_0 Enum16('[m(X*' = -18773, '_9as' = 11854, '&e$LE' = 27685), key_1 Nullable(Decimal(62, 38))"
    nested_name = f"Nested({nest})"
    nested_type = gfn(nested_name)
    assert nested_type.name == nested_name


def test_named_tuple():
    tuple_type = gfn("Tuple(Int64, String)")
    assert tuple_type.name == "Tuple(Int64, String)"
    tuple_type = gfn("Tuple(`key` Int64, `value` String)")
    assert tuple_type.name == "Tuple(`key` Int64, `value` String)"


def test_datetime_fixed_offset_timezone():
    """DateTime('Fixed/UTC+05:30:00') is emitted by ClickHouse servers without IANA tzdb."""
    dt_type = gfn("DateTime('Fixed/UTC+05:30:00')")
    assert dt_type.tzinfo == timezone(timedelta(hours=5, minutes=30))


def test_datetime_fixed_offset_negative_timezone():
    dt_type = gfn("DateTime('Fixed/UTC-03:00:00')")
    assert dt_type.tzinfo == timezone(timedelta(hours=-3))


def test_datetime64_fixed_offset_timezone():
    dt64_type = gfn("DateTime64(3, 'Fixed/UTC+05:30:00')")
    assert dt64_type.tzinfo == timezone(timedelta(hours=5, minutes=30))


def test_intervals_use_signed_i64_storage():
    for type_name in INTERVAL_TYPES:
        interval_type = gfn(type_name)
        assert interval_type.byte_size == 8
        assert interval_type.np_type == "<i8"


def test_nullable_interval_finalizes_to_pandas_int64():
    pd = pytest.importorskip("pandas")
    ctx = QueryContext(use_numpy=True, as_pandas=True, use_extended_dtypes=True)
    for type_name in INTERVAL_TYPES:
        result = gfn(f"Nullable({type_name})")._finalize_column([-13, None, 79], ctx)
        assert str(result.dtype) == "Int64"
        assert list(result) == [-13, pd.NA, 79]


@pytest.mark.parametrize(
    "type_name, expected_name",
    [
        ("DateTime64", "DateTime64(3)"),
        ("DateTime64()", "DateTime64(3)"),
        ("Time64", "Time64(3)"),
        ("Time64()", "Time64(3)"),
        ("Nullable(DateTime64)", "Nullable(DateTime64(3))"),
        ("Nullable(Time64)", "Nullable(Time64(3))"),
        ("Array(DateTime64)", "Array(DateTime64(3))"),
        ("Array(Time64)", "Array(Time64(3))"),
        ("Variant(DateTime64, Time64)", "Variant(DateTime64(3), Time64(3))"),
    ],
)
def test_bare_datetime64_and_time64_default_precision(type_name, expected_name):
    ch_type = gfn(type_name)
    assert ch_type.name == expected_name
    if type_name in ("DateTime64", "DateTime64()"):
        assert ch_type.scale == 3
        assert ch_type.prec == 1000
        assert ch_type.unit == "[ms]"
        assert ch_type.tzinfo is None
    elif type_name in ("Time64", "Time64()"):
        assert ch_type.scale == 3
        assert ch_type.precision == 1000
        assert ch_type.unit == "[ms]"


@pytest.mark.parametrize(
    "type_name, expected_insert_name",
    [
        ("Map(String, Time64)", "Map(String, Time64(3))"),
        ("Tuple(DateTime64, Time64)", "Tuple(DateTime64(3), Time64(3))"),
        ("Array(Tuple(DateTime64, Int8))", "Array(Tuple(DateTime64(3), Int8))"),
    ],
)
def test_bare_datetime64_and_time64_in_containers(type_name, expected_insert_name):
    ch_type = gfn(type_name)
    assert ch_type.insert_name == expected_insert_name


def test_bare_datetime64_and_time64_typed_variant():
    dt_variant = typed_variant(datetime(2026, 12, 5, 13, 0, 0, 79000), "DateTime64")
    assert dt_variant.type_name == "DateTime64(3)"
    t_variant = typed_variant(timedelta(hours=13), "Time64")
    assert t_variant.type_name == "Time64(3)"


def test_time64_invalid_scale_still_raises():
    with pytest.raises(ProgrammingError):
        gfn("Time64(10)")
