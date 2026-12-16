import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver.exceptions import InternalError


@pytest.mark.parametrize(
    "type_name, expected_name",
    [
        pytest.param("bool", "Bool", id="bool"),
        pytest.param("BOOLEAN", "Bool", id="boolean"),
        pytest.param("BIGINT", "Int64", id="bigint"),
        pytest.param("TEXT", "String", id="text"),
        pytest.param("decimal(9,2)", "Decimal(9, 2)", id="decimal"),
        pytest.param("VARCHAR(10)", "String", id="varchar-width"),
        pytest.param("BIGINT UNSIGNED", "UInt64", id="unsigned-bigint"),
        pytest.param("BINARY LARGE OBJECT", "String", id="binary-large-object"),
        pytest.param("DOUBLE PRECISION", "Float64", id="double-precision"),
    ],
)
def test_sql_type_alias(type_name, expected_name):
    for spelling in dict.fromkeys((type_name, type_name.lower(), type_name.upper())):
        assert get_from_name(spelling).name == expected_name


@pytest.mark.parametrize("type_name", ["int64", "INT8"])
def test_unregistered_canonical_case_remains_invalid(type_name):
    with pytest.raises(InternalError, match="Unrecognized ClickHouse type base"):
        get_from_name(type_name)


@pytest.mark.parametrize(
    "type_name, root_base, wrappers, arguments, children",
    [
        pytest.param("Nullable(bool)", "Bool", ("Nullable",), (), (), id="nullable"),
        pytest.param("Array(TEXT)", "Array", (), ("TEXT",), (("element_type", "String", ()),), id="array"),
        pytest.param(
            "Tuple(bool,TEXT)",
            "Tuple",
            (),
            ("bool", "TEXT"),
            (("element_types.0", "Bool", ()), ("element_types.1", "String", ())),
            id="tuple",
        ),
        pytest.param(
            "Array(Tuple(BIGINT,TEXT))",
            "Array",
            (),
            ("Tuple(BIGINT,TEXT)",),
            (("element_type.element_types.0", "Int64", ()), ("element_type.element_types.1", "String", ())),
            id="array-tuple",
        ),
        pytest.param(
            "Array(Nullable(TEXT))",
            "Array",
            (),
            ("Nullable(TEXT)",),
            (("element_type", "String", ("Nullable",)),),
            id="array-nullable",
        ),
        pytest.param(
            "Array(BIGINT UNSIGNED)",
            "Array",
            (),
            ("BIGINT UNSIGNED",),
            (("element_type", "UInt64", ()),),
            id="array-multiword",
        ),
    ],
)
def test_sql_alias_composition_preserves_metadata(type_name, root_base, wrappers, arguments, children):
    ch_type = get_from_name(type_name)

    assert ch_type.base_type == root_base
    assert ch_type.type_def.wrappers == wrappers
    assert ch_type.type_def.values == arguments
    for path, expected_base, expected_wrappers in children:
        child = ch_type
        for part in path.split("."):
            child = child[int(part)] if part.isdigit() else getattr(child, part)
        assert child.base_type == expected_base
        assert child.type_def.wrappers == expected_wrappers


def test_sql_alias_uses_the_existing_name_cache():
    ch_type = get_from_name("BIGINT")

    assert ch_type.name == "Int64"
    assert get_from_name("BIGINT") is ch_type


def test_registered_alias_names_and_cache_are_preserved():
    boolean = get_from_name("Boolean")
    decimal = get_from_name("Decimal32(2)")

    assert boolean.name == "Boolean"
    assert boolean.type_def.values == ()
    assert get_from_name("Boolean") is boolean
    assert decimal.name == "Decimal(9, 2)"
    assert decimal.type_def.values == (2,)
    assert get_from_name("Decimal32(2)") is decimal
