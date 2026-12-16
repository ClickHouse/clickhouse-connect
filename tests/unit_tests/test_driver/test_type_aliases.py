import pytest

from clickhouse_connect.datatypes.registry import get_from_name, parse_name
from clickhouse_connect.driver.exceptions import InternalError
from clickhouse_connect.driver.parser import parse_columns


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


@pytest.mark.parametrize(
    "container, identifiers, expected_keys",
    [
        pytest.param("Tuple", ("count", "ratio", "payload"), ("count", "ratio", "payload"), id="named-tuple"),
        pytest.param("Nested", ("count", "ratio", "payload"), ("count", "ratio", "payload"), id="named-nested"),
        pytest.param(
            "Tuple",
            ("`BIGINT UNSIGNED`", '"DOUBLE PRECISION"', "`BINARY LARGE OBJECT`"),
            ("BIGINT UNSIGNED", "DOUBLE PRECISION", "BINARY LARGE OBJECT"),
            id="quoted-tuple-names",
        ),
    ],
)
def test_multiword_sql_alias_named_members(container, identifiers, expected_keys):
    for aliases in (
        ("BIGINT UNSIGNED", "DOUBLE PRECISION", "BINARY LARGE OBJECT"),
        ("bigint unsigned", "double precision", "binary large object"),
        ("BIGINT  UNSIGNED", "DOUBLE  PRECISION", "BINARY\tLARGE\tOBJECT"),
    ):
        members = ", ".join(f"{identifier} {alias}" for identifier, alias in zip(identifiers, aliases))
        ch_type = get_from_name(f"{container}({members})")

        assert ch_type.base_type == container
        assert ch_type.type_def.keys == expected_keys
        assert ch_type.type_def.values == aliases
        assert tuple(element.base_type for element in ch_type.element_types) == ("UInt64", "Float64", "String")


def test_multiword_sql_alias_variant_members():
    with pytest.raises(InternalError, match="Unrecognized ClickHouse type base"):
        get_from_name("Variant(value BIGINT UNSIGNED)")
    ch_type = get_from_name("Variant(BIGINT UNSIGNED, DOUBLE PRECISION, BINARY LARGE OBJECT)")

    assert ch_type.name == "Variant(Float64, String, UInt64)"
    assert ch_type.type_def.keys == ()
    assert ch_type.type_def.values == ("Float64", "String", "UInt64")
    assert tuple(element.base_type for element in ch_type.element_types) == ("Float64", "String", "UInt64")


def test_tuple_member_name_takes_precedence_over_a_multiword_alias():
    assert parse_columns("(value BIGINT UNSIGNED)") == (("value",), ("BIGINTUNSIGNED",))
    base, _, type_def = parse_name("Tuple(BIGINT UNSIGNED)")

    assert base == "Tuple"
    assert type_def.keys == ("BIGINT",)
    assert type_def.values == ("UNSIGNED",)


@pytest.mark.parametrize("type_name", ["Tuple(DOUBLE PRECISION)", "Tuple(BINARY LARGE OBJECT)"])
def test_multiword_aliases_do_not_change_tuple_member_grammar(type_name):
    with pytest.raises(InternalError, match="Unrecognized ClickHouse type base"):
        get_from_name(type_name)


def test_multiword_aliases_preserve_quoted_names_and_enum_labels():
    enum_name = "Enum8('DOUBLE PRECISION' = 1, 'BINARY LARGE OBJECT' = 2)"
    ch_type = get_from_name(f"Tuple(`BIGINT UNSIGNED` BINARY LARGE OBJECT, state {enum_name})")

    assert ch_type.type_def.keys == ("BIGINT UNSIGNED", "state")
    assert ch_type.type_def.values == ("BINARY LARGE OBJECT", enum_name)
    assert ch_type.element_types[0].base_type == "String"
    assert ch_type.element_types[1].type_def.keys == ("DOUBLE PRECISION", "BINARY LARGE OBJECT")
    assert ch_type.element_types[1].type_def.values == (1, 2)
