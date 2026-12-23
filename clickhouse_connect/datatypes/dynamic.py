import logging
import re
from collections import namedtuple
from collections.abc import Collection, Sequence
from functools import cache
from typing import Any
from urllib.parse import unquote

from clickhouse_connect.datatypes.base import ClickHouseType, TypeDef, _TypeArgs
from clickhouse_connect.datatypes.binary_value import (
    ARRAY,
    CUSTOM,
    DATETIME64,
    DATETIME64_TZ,
    DATETIME_TZ,
    DECIMAL32,
    DECIMAL64,
    DECIMAL128,
    DECIMAL256,
    DYNAMIC,
    ENUM8,
    ENUM16,
    FIXED_STRING,
    INTERVAL,
    LOW_CARDINALITY,
    MAP,
    NAMED_TUPLE,
    NULLABLE,
    SCALAR_TYPE_INDEXES,
    TIME64,
    TUPLE,
    _decode_binary_value,
)
from clickhouse_connect.datatypes.binary_value import (
    JSON as JSON_TYPE_INDEX,
)
from clickhouse_connect.datatypes.container import Array, Map, Nested, Tuple
from clickhouse_connect.datatypes.registry import _building_server_type_name, _get_client_type, _get_from_server_name, get_from_name
from clickhouse_connect.datatypes.special import SimpleAggregateFunction
from clickhouse_connect.datatypes.string import String
from clickhouse_connect.driver.binding import _decode_ch_string_literal, _format_identifier, format_str
from clickhouse_connect.driver.bytesource import ByteArraySource
from clickhouse_connect.driver.common import first_value, unescape_identifier, write_uint64
from clickhouse_connect.driver.ctypes import data_conv
from clickhouse_connect.driver.errors import handle_error
from clickhouse_connect.driver.exceptions import DataError, InternalError, NotSupportedError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.parser import escape_enum_key
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.types import ByteSource
from clickhouse_connect.json_impl import any_to_json

SHARED_DATA_TYPE: ClickHouseType
STRING_DATA_TYPE: ClickHouseType
SHARED_VARIANT_TYPE: ClickHouseType
_JSON_NULL = b"null"
_JSON_NULL_STR = "null"

logger = logging.getLogger(__name__)

# Serialization version written in JSON insert prefixes.
_JSON_SERIALIZATION_VERSION = 0x1

# Deprecated module attribute retained for compatibility. Assigning it does not
# change insert behavior.
json_serialization_format = _JSON_SERIALIZATION_VERSION

VariantState = namedtuple("VariantState", "discriminator_mode element_states")


def _json_path_segments(path: str) -> list[str]:
    segments = path.split(".")
    if "%" in path:
        return [unquote(segment) for segment in segments]
    return segments


def _nest_value(target: dict, path: str, value) -> None:
    """Insert a value into a nested dict structure using a dot-separated path."""
    chain = _json_path_segments(path)
    item = target
    for key in chain[:-1]:
        child = item.get(key)
        if child is None:
            child = {}
            item[key] = child
        item = child
    item[chain[-1]] = value


class SharedDataString(String):
    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        return source.read_str_col(num_rows, None)

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        # Keep the raw bytes for decode_shared_data_value, String would convert them to pandas or NumPy strings
        return column


TypedVariant = namedtuple("TypedVariant", "value type_name")
_BARE_TYPE_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_LEGACY_QUOTED_TYPE_IDENTIFIERS = frozenset(("null", "distinct", "all", "table", "select"))
_QUOTED_TYPE_IDENTIFIERS = _LEGACY_QUOTED_TYPE_IDENTIFIERS | {"from", "values"}
_LEGACY_VARIANT_KEYWORD = re.compile(r"\b(?:from|values)\b", re.ASCII | re.IGNORECASE)


def typed_variant(value: Any, type_name: str) -> TypedVariant:
    """Tag a value with an explicit ClickHouse type for insertion into a Variant column.

    When a Variant has members that map to the same Python type (e.g. Array(UInt32) and
    Array(String) are both Python lists), automatic dispatch cannot determine which member
    to use. Wrap the value with this helper to resolve the ambiguity.

    :param value: The value to insert. Must not be None — use None directly for nulls.
    :param type_name: ClickHouse type name, e.g. ``'Array(UInt32)'`` or ``'Int64'``.
    :returns: A TypedVariant that the Variant write path uses for explicit dispatch.
    :raises DataError: If type_name is not a valid ClickHouse type or value is None.

    Example::

        from clickhouse_connect.datatypes.dynamic import typed_variant

        data = [[typed_variant([1, 2], 'Array(UInt32)')],
                [typed_variant(['a', 'b'], 'Array(String)')]]
        client.insert('my_table', data, column_names=['variant_col'])
    """
    if value is None:
        raise DataError("Use None directly instead of typed_variant for null Variant values")
    try:
        return TypedVariant(value, get_from_name(type_name).name)
    except InternalError:
        raise DataError(f"Unknown ClickHouse type '{type_name}'") from None


def _server_type_identifier(name: str, legacy: bool) -> str:
    quoted_identifiers = _LEGACY_QUOTED_TYPE_IDENTIFIERS if legacy else _QUOTED_TYPE_IDENTIFIERS
    if _BARE_TYPE_IDENTIFIER.fullmatch(name) and name.lower() not in quoted_identifiers:
        return name
    # Backtick-quoted type identifiers leave apostrophes bare.
    escaped = escape_enum_key(name).replace("\\'", "'").replace("`", "\\`")
    return f"`{escaped}`"


def _variant_member_name(ch_type: ClickHouseType, legacy: bool = False) -> str:
    """Build the compact type name used to order Variant alternatives on the wire."""
    if isinstance(ch_type, Variant):
        if not legacy or ch_type.base_type != "Variant":
            return ch_type.insert_name
        names = sorted(_variant_member_name(element, legacy) for element in ch_type.element_types)
        name = f"Variant({', '.join(names)})"
    elif isinstance(ch_type, Array):
        name = f"Array({_variant_member_name(ch_type.element_type, legacy)})"
    elif isinstance(ch_type, Map):
        name = f"Map({_variant_member_name(ch_type.key_type, legacy)}, {_variant_member_name(ch_type.value_type, legacy)})"
    elif isinstance(ch_type, (Tuple, Nested)):
        elements = [_variant_member_name(element, legacy) for element in ch_type.element_types]
        if ch_type.element_names:
            elements = [f"{_server_type_identifier(key, legacy)} {element}" for key, element in zip(ch_type.element_names, elements)]
        name = f"{ch_type.base_type}({', '.join(elements)})"
    elif isinstance(ch_type, SimpleAggregateFunction):
        name = f"SimpleAggregateFunction({ch_type.type_def.values[0]}, {_variant_member_name(ch_type.element_type, legacy)})"
    elif isinstance(ch_type, JSON):
        args = [
            f"{key}={value}"
            for key, value in zip(ch_type.type_def.keys, ch_type.type_def.values)
            if key in ("max_dynamic_types", "max_dynamic_paths")
        ]
        for path, path_type in zip(ch_type.typed_paths, ch_type.typed_types):
            path_name = _format_identifier(path) if path.lower() == "skip" else _server_type_identifier(path, legacy)
            args.append(f"{path_name} {_variant_member_name(path_type, legacy)}")
        args.extend(f"SKIP {_server_type_identifier(path, legacy)}" for path in ch_type.skip_paths)
        args.extend(f"SKIP REGEXP '{escape_enum_key(regexp)}'" for regexp in ch_type.skip_regexps)
        name = f"JSON({', '.join(args)})" if args else "JSON"
    else:
        return ch_type.name
    for wrapper in reversed(ch_type.wrappers):
        name = f"{wrapper}({name})"
    return name


def _could_have_legacy_variant_order(ch_type: ClickHouseType) -> bool:
    suffix = ch_type._name_suffix
    return (ch_type.base_type == "Variant" or "Variant(" in suffix) and _LEGACY_VARIANT_KEYWORD.search(suffix) is not None


@cache
def _legacy_variant_order_differs(ch_type: ClickHouseType) -> bool:
    children: Sequence[ClickHouseType]
    if isinstance(ch_type, Variant):
        if ch_type.base_type != "Variant":
            return False
        children = ch_type.element_types
        legacy_names = [_variant_member_name(element, legacy=True) for element in children]
        if legacy_names != sorted(legacy_names):
            return True
    elif isinstance(ch_type, (Tuple, Nested)):
        children = ch_type.element_types
    elif isinstance(ch_type, (Array, SimpleAggregateFunction)):
        children = (ch_type.element_type,)
    elif isinstance(ch_type, Map):
        children = (ch_type.key_type, ch_type.value_type)
    else:
        return False
    return any(_could_have_legacy_variant_order(element) and _legacy_variant_order_differs(element) for element in children)


def _validate_variant_order(ch_type: ClickHouseType) -> None:
    if ch_type._server_type_name is None and _could_have_legacy_variant_order(ch_type) and _legacy_variant_order_differs(ch_type):
        raise NotSupportedError(
            f"Unsupported ClickHouse type '{ch_type.name}': Variant member order differs on servers before 26.5. "
            "Omit column_types and column_type_names, or use ClickHouse 26.5 or later."
        )


class Variant(ClickHouseType):
    __slots__ = ("element_types", "_insert_name", "_python_map", "_name_index")
    python_type: type | None = object
    valid_formats: str | tuple[str, ...] = "typed", "native"
    _type_args = _TypeArgs(1, None, variadic_nested=0)

    @property
    def insert_name(self) -> str:
        return self._insert_name

    def __init__(self, type_def: TypeDef):
        elements = [get_from_name(name) for name in type_def.values]
        server_name = _building_server_type_name.get()
        self.element_types: list[ClickHouseType]
        if server_name is not None:
            self.element_types = elements
            self._insert_name = server_name
        else:
            elements_by_name = {ch_type.name: ch_type for ch_type in elements}
            members = [(_variant_member_name(ch_type), ch_type) for ch_type in elements_by_name.values()]
            members.sort(key=lambda member: member[0])
            self.element_types = [ch_type for _, ch_type in members]
            name = f"Variant({', '.join(name for name, _ in members)})"
            for wrapper in reversed(type_def.wrappers):
                name = f"{wrapper}({name})"
            self._insert_name = name
        display_names = tuple(ch_type.name for ch_type in self.element_types)
        canonical_type_def = TypeDef(type_def.wrappers, type_def.keys, display_names)
        super().__init__(canonical_type_def)
        self._name_suffix = f"({', '.join(display_names)})"
        self._build_dispatch()

    def _build_dispatch(self):
        seen = {}
        collisions = set()
        for i, etype in enumerate(self.element_types):
            pt = etype.python_type
            if pt is None:
                continue
            if pt in seen:
                collisions.add(pt)
            else:
                seen[pt] = i
        self._python_map = {pt: idx for pt, idx in seen.items() if pt not in collisions}
        self._name_index = {etype.name: i for i, etype in enumerate(self.element_types)}
        for i, etype in enumerate(self.element_types):
            if etype._server_type_name is not None:
                # typed_variant uses client order for nested Variant names.
                self._name_index.setdefault(_get_client_type(etype._server_type_name).name, i)

    def _resolve_disc(self, v: Any) -> tuple[int, Any]:
        if isinstance(v, TypedVariant):
            idx = self._name_index.get(v.type_name)
            if idx is None:
                raise DataError(f"Type '{v.type_name}' is not a member of {self.name}")
            return idx, v.value
        # Use type() rather than isinstance() so that bool and int dispatch separately
        disc = self._python_map.get(type(v))
        if disc is not None:
            return disc, v
        raise DataError(f"Cannot map Python type {type(v).__name__} to any member of {self.name}")

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext) -> VariantState:
        discriminator_mode = source.read_uint64()
        element_states = [e_type.read_column_prefix(source, ctx) for e_type in self.element_types]
        return VariantState(discriminator_mode, element_states)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: VariantState) -> Sequence:
        typed = self.read_format(ctx) == "typed"
        return read_variant_column(source, num_rows, ctx, self.element_types, read_state.element_states, typed=typed)

    def write_column_prefix(self, dest: bytearray):
        write_uint64(0, dest)  # discriminator_mode = 0
        for e_type in self.element_types:
            e_type.write_column_prefix(dest)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        self.write_column_data([None if hidden else value for value, hidden in zip(column, null_map)], dest, ctx)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        sub_columns: list[list] = [[] for _ in range(len(self.element_types))]
        discriminators = bytearray()
        for v in column:
            if v is None:
                discriminators.append(255)
                continue
            disc, val = self._resolve_disc(v)
            discriminators.append(disc)
            sub_columns[disc].append(val)
        dest += discriminators
        for ix, e_type in enumerate(self.element_types):
            if sub_columns[ix]:
                e_type.write_column_data(sub_columns[ix], dest, ctx)

    def _data_size(self, sample: Collection) -> int:
        if len(sample) == 0:
            return 1
        v_count = len(self.element_types)
        if v_count == 0:
            return 1
        sub_samples: list[list[Any]] = [[] for _ in range(v_count)]
        for v in sample:
            if v is None:
                continue
            disc, val = self._resolve_disc(v)
            sub_samples[disc].append(val)

        total_data_size = 0
        for ix, sub_sample in enumerate(sub_samples):
            if sub_sample:
                etype = self.element_types[ix]
                if etype.byte_size:
                    total_data_size += etype.byte_size * len(sub_sample)
                else:
                    total_data_size += etype.data_size(sub_sample) * len(sub_sample)

        return (total_data_size // len(sample)) + 1


def read_variant_column(
    source: ByteSource,
    num_rows: int,
    ctx: QueryContext,
    variant_types: list[ClickHouseType],
    element_states: list[Any],
    typed: bool = False,
) -> Sequence:
    v_count = len(variant_types)
    discriminators = source.read_array("B", num_rows)
    # We have to count up how many of each discriminator there are in the block to read the sub columns correctly
    disc_rows = [0] * v_count
    for disc in discriminators:
        if disc < v_count:
            disc_rows[disc] += 1
        elif disc != 255:
            raise DataError(
                f"Column '{ctx.column_name or '<unknown>'}' has Variant discriminator {disc}, but the type definition has "
                f"{v_count} alternatives. The server sent an unknown type member or the Native stream is corrupt."
            )
    sub_columns: list[Sequence] = [[]] * v_count
    # Read all the sub-columns
    for ix in range(v_count):
        if disc_rows[ix] > 0:
            sub_columns[ix] = variant_types[ix].read_column_data(source, disc_rows[ix], ctx, element_states[ix])
    # Now we have to walk through each of the discriminators again to assign the correct value from
    # the sub-column to the final result column
    sub_indexes = [0] * v_count
    col: list[Any] = []
    app_col = col.append
    if typed:
        type_names = [t.name for t in variant_types]
        for disc in discriminators:
            if disc == 255:
                app_col(None)
            else:
                app_col(TypedVariant(sub_columns[disc][sub_indexes[disc]], type_names[disc]))
                sub_indexes[disc] += 1
    else:
        for disc in discriminators:
            if disc == 255:
                app_col(None)
            else:
                app_col(sub_columns[disc][sub_indexes[disc]])
                sub_indexes[disc] += 1
    return col


DynamicState = namedtuple("DynamicState", "struct_version variant_types variant_states")


def read_dynamic_prefix(_, source: ByteSource, ctx: QueryContext) -> DynamicState:
    struct_version = source.read_uint64()
    if struct_version == 1:
        source.read_leb128()  # max dynamic types, we ignore this value
    elif struct_version != 2:
        raise DataError("Unrecognized dynamic structure version")
    num_variants = source.read_leb128()
    variants = []
    for _ in range(num_variants):
        name = source.read_leb128_str()
        ch_type = _get_from_server_name(name)
        variants.append((name, ch_type))
    shared = SHARED_VARIANT_TYPE  # noqa: F821 (undefined-name)
    variants.append((shared.name, shared))
    variants.sort(key=lambda variant: variant[0].encode("utf-8", "surrogateescape"))
    variant_types = [ch_type for _, ch_type in variants]
    if source.read_uint64() != 0:  # discriminator format, currently only 0 is recognized
        raise DataError("Unexpected discriminator format in Variant column prefix")
    variant_states = [e_type.read_column_prefix(source, ctx) for e_type in variant_types]
    return DynamicState(struct_version, variant_types, variant_states)


class Dynamic(ClickHouseType):
    python_type = object
    _type_args = _TypeArgs(0, 1, integer_bounds=(("max_types", 0, 254),))

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext) -> DynamicState:
        return read_dynamic_prefix(self, source, ctx)

    @property
    def insert_name(self):
        return "String"

    def __init__(self, type_def: TypeDef):
        super().__init__(type_def)
        if type_def.keys and type_def.keys[0] == "max_types":
            self._name_suffix = f"(max_types={type_def.values[0]})"

    def _read_column_binary(
        self,
        source: ByteSource,
        num_rows: int,
        ctx: QueryContext,
        read_state: DynamicState,
    ) -> Sequence:
        return read_variant_column(source, num_rows, ctx, read_state.variant_types, read_state.variant_states)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        write_str_values(self, column, dest, ctx)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        # Dynamic's text writer represents a hidden None as the String "NULL".
        self.write_column_data([None if hidden else value for value, hidden in zip(column, null_map)], dest, ctx)


def json_sample_size(_, sample: Collection) -> int:
    if len(sample) == 0:
        return 0
    total = 0
    for x in sample:
        if isinstance(x, str):
            total += len(x)
        elif x:
            total += len(any_to_json(x))
    return total // len(sample) + 1


def write_json(ch_type: ClickHouseType, column: Sequence, dest: bytearray, ctx: InsertContext):
    if ch_type.nullable:
        dest += bytearray(1 if v is None else 0 for v in column)
    _write_json_values(ch_type, column, dest, ctx, first_value(column, ch_type.nullable), ch_type.nullable)


def _write_json_values(
    ch_type: ClickHouseType,
    column: Sequence,
    dest: bytearray,
    ctx: InsertContext,
    first: Any,
    null_rows: bool,
):
    """Write JSON text using the first visible value to select string or object input."""
    write_col = column
    encoding: str | None = ctx.encoding or ch_type.encoding
    if not isinstance(first, str) and ch_type.write_format(ctx) != "string":
        to_json = any_to_json
        if null_rows:
            write_col = [_JSON_NULL if v is None else to_json(v) for v in column]
        else:
            write_col = [to_json(v) for v in column]
        encoding = None
    else:
        write_col = [_JSON_NULL_STR if v is None else v for v in column]

    handle_error(data_conv.write_str_col(write_col, null_rows, encoding, dest), ctx)


def write_str_values(ch_type: ClickHouseType, column: Sequence, dest: bytearray, ctx: InsertContext):
    encoding = ctx.encoding or ch_type.encoding
    col = [""] * len(column)
    for ix, v in enumerate(column):
        if v is None:
            col[ix] = "NULL"
        else:
            col[ix] = str(v)
    handle_error(data_conv.write_str_col(col, False, encoding, dest), ctx)


JSONState = namedtuple("JSONState", "serialize_version dynamic_paths typed_states dynamic_states shared_state")

# Discriminator byte to ClickHouse type name for types we can decode.
# From ClickHouse src/DataTypes/DataTypesBinaryEncoding.cpp BinaryTypeIndex enum.
STANDARD_DISCRIMINATOR_TYPES = {
    0x00: "Nothing",
    0x01: "UInt8",
    0x02: "UInt16",
    0x03: "UInt32",
    0x04: "UInt64",
    0x05: "UInt128",
    0x06: "UInt256",
    0x07: "Int8",
    0x08: "Int16",
    0x09: "Int32",
    0x0A: "Int64",
    0x0B: "Int128",
    0x0C: "Int256",
    0x0D: "Float32",
    0x0E: "Float64",
    0x15: "String",
    0x2D: "Bool",
}

# Known fixed payload sizes for BinaryTypeIndex values outside STANDARD_DISCRIMINATOR_TYPES.
# Used to validate variant-encoded data in the printable ASCII overlap range (0x20+).
_EXTENDED_PAYLOAD_SIZE = {
    0x0F: 2,  # Date (UInt16)
    0x10: 4,  # Date32 (Int32)
    0x11: 4,  # DateTimeUTC (UInt32)
    0x13: 8,  # DateTime64UTC (Int64)
    0x1D: 16,  # UUID
    0x28: 4,  # IPv4
    0x29: 16,  # IPv6
    0x31: 2,  # BFloat16
}

# Type indexes routed through the recursive single-value decoder: supported
# compounds plus the scalars the legacy path leaves as raw bytes.
_BINARY_DECODER_DISCRIMINATORS = frozenset(
    {
        CUSTOM,
        ENUM8,
        ENUM16,
        FIXED_STRING,
        INTERVAL,
        DECIMAL32,
        DECIMAL64,
        DECIMAL128,
        DECIMAL256,
        ARRAY,
        TUPLE,
        NAMED_TUPLE,
        NULLABLE,
        LOW_CARDINALITY,
        MAP,
        DYNAMIC,
        JSON_TYPE_INDEX,
        DATETIME_TZ,
        DATETIME64,
        DATETIME64_TZ,
        TIME64,
    }
    | (SCALAR_TYPE_INDEXES.keys() - STANDARD_DISCRIMINATOR_TYPES.keys())
)
_CUSTOM_BINARY_TYPE_PREFIXES = tuple(
    bytes((CUSTOM, len(name))) + name
    for name in (b"Point", b"Ring", b"LineString", b"MultiPoint", b"Polygon", b"MultiLineString", b"MultiPolygon")
)

# Expected payload sizes for fixed-size discriminator types.
# Used to validate that binary data is actually variant-encoded vs a plain string
# whose first byte happens to collide with a discriminator value.
_DISCRIMINATOR_PAYLOAD_SIZE = {
    0x00: 0,  # Nothing
    0x01: 1,  # UInt8
    0x02: 2,  # UInt16
    0x03: 4,  # UInt32
    0x04: 8,  # UInt64
    0x05: 16,  # UInt128
    0x06: 32,  # UInt256
    0x07: 1,  # Int8
    0x08: 2,  # Int16
    0x09: 4,  # Int32
    0x0A: 8,  # Int64
    0x0B: 16,  # Int128
    0x0C: 32,  # Int256
    0x0D: 4,  # Float32
    0x0E: 8,  # Float64
    0x2D: 1,  # Bool
    # String (0x15) is variable-length and validated separately
}


def _validate_variant_length(binary_data: bytes, discriminator: int) -> bool:
    """Check whether binary_data has the correct length for a variant-encoded value."""
    payload = binary_data[1:]
    expected = _DISCRIMINATOR_PAYLOAD_SIZE.get(discriminator)
    if expected is not None:
        return len(payload) == expected
    if discriminator == 0x15:  # String: LEB128 length prefix + that many bytes
        if len(payload) == 0:
            return False
        length = 0
        shift = 0
        for i, b in enumerate(payload):
            length |= (b & 0x7F) << shift
            shift += 7
            if (b & 0x80) == 0:
                return len(payload) == i + 1 + length
        return False
    return True  # Unknown discriminator, skip validation


def _decode_variant(
    binary_data: bytes,
    ctx: QueryContext,
    validate_length: bool = True,
    decode_compound: bool = False,
):
    """Try to decode variant-encoded binary data.

    Returns the decoded value on success, or the original bytes on failure
    (unknown discriminator, unsupported type, decode error).
    """
    if len(binary_data) == 0:
        return b""

    discriminator = binary_data[0]
    if discriminator == 255:
        return None

    type_name = STANDARD_DISCRIMINATOR_TYPES.get(discriminator)
    if type_name is None:
        # JSON shared data decodes all supported binary types. Dynamic routes
        # additional supported types through its own entry point.
        if not decode_compound:
            return binary_data
        try:
            return _decode_binary_value(binary_data, ctx)
        except Exception as e:  # noqa: BLE001 - never raise out of a decode
            logger.debug("Compound variant decode failed: %s", e)
            return binary_data

    if validate_length and not _validate_variant_length(binary_data, discriminator):
        return None

    value_type = get_from_name(type_name)
    try:
        byte_source = ByteArraySource(binary_data[1:])
        read_state = value_type.read_column_prefix(byte_source, ctx)
        result = value_type.read_column_data(byte_source, 1, ctx, read_state)
        # len(), because a one-value NumPy or pandas result is falsy for 0, False and empty strings
        return result[0] if len(result) else None

    except Exception as e:
        logger.debug("Variant decode failed: %s", e)
        return binary_data


def decode_shared_data_value(binary_data: bytes, ctx: QueryContext):
    """Decode a variant-encoded value from JSON shared data."""
    if binary_data is None:
        return None
    if not isinstance(binary_data, bytes):
        if isinstance(binary_data, memoryview):
            binary_data = bytes(binary_data)
        elif isinstance(binary_data, str):
            return binary_data  # already decoded
        else:
            binary_data = bytes(binary_data)
    return _decode_variant(binary_data, ctx, decode_compound=True)


def decode_shared_variant_value(binary_data: bytes, ctx: QueryContext):
    """Decode a value from a Dynamic column's shared variant.

    The server writes an encoded type followed by its single-value binary data.
    Decode supported compound and scalar types when the decoder consumes the whole value.
    Preserve the legacy scalar and plain UTF-8 string fallbacks otherwise.
    """
    if binary_data is None:
        return None
    if not isinstance(binary_data, bytes):
        if isinstance(binary_data, memoryview):
            binary_data = bytes(binary_data)
        elif isinstance(binary_data, str):
            return binary_data
        else:
            binary_data = bytes(binary_data)
    if len(binary_data) == 0:
        return ""

    discriminator = binary_data[0]
    if discriminator == 255:
        return None

    if discriminator in _BINARY_DECODER_DISCRIMINATORS and (
        discriminator != CUSTOM or binary_data.startswith(_CUSTOM_BINARY_TYPE_PREFIXES)
    ):
        try:
            return _decode_binary_value(binary_data, ctx, format_json=True)
        except Exception as e:  # noqa: BLE001 - preserve the legacy fallback for undecodable values
            logger.debug("Shared variant decode failed: %s", e)

    # 1. Supported type we can fully decode —> validate length and decode
    if discriminator in STANDARD_DISCRIMINATOR_TYPES:
        if _validate_variant_length(binary_data, discriminator):
            return _decode_variant(binary_data, ctx, validate_length=False)
        # Length mismatch —> not variant-encoded -> fall through to string

    # 2. Control character range -> almost certainly variant-encoded
    elif discriminator < 0x20:
        return _decode_variant(binary_data, ctx)

    # 3. Printable range with known fixed payload size —> validate length
    else:
        expected = _EXTENDED_PAYLOAD_SIZE.get(discriminator)
        if expected is not None and len(binary_data) == 1 + expected:
            return binary_data  # variant-encoded but unsupported fixed-size type

    # 4. Plain UTF-8 string
    try:
        return binary_data.decode("utf-8")
    except UnicodeDecodeError:
        return binary_data


class SharedVariant(String):
    """Reads the shared variant sub-column in Dynamic columns."""

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        raw_values = source.read_str_col(num_rows, None)
        return [decode_shared_variant_value(v, ctx) for v in raw_values]

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        return column


def _split_shared_path(value: str) -> tuple[str, str]:
    """Split the "path type" argument of a JSON SHARED directive.

    The path may be a compound identifier whose parts are backtick or double quoted, such as `a`.`b` or `a`.b,
    so quoting is tracked per part and only whitespace outside of a quote ends the path.
    """
    quote = None
    end = 0
    while end < len(value):
        char = value[end]
        if quote:
            if char == "\\":
                end += 1
            elif char == quote:
                if value[end + 1 : end + 2] == quote:
                    end += 1
                else:
                    quote = None
        elif char in ("`", '"'):
            quote = char
        elif char.isspace():
            break
        end += 1
    return value[:end], value[end:].lstrip()


class JSON(ClickHouseType):
    __slots__ = "typed_paths", "typed_types", "shared_paths", "skips", "skip_paths", "skip_regexps"
    python_type = dict
    valid_formats = "string", "native"
    _data_size = json_sample_size
    write_column_data = write_json
    shared_data_type: ClickHouseType
    max_dynamic_paths = 0
    max_dynamic_types = 0
    typed_paths: list[str]
    typed_types: list[ClickHouseType]
    shared_paths: list[str]
    skips: list[str]
    skip_paths: list[str]
    skip_regexps: list[str]
    _type_args = _TypeArgs(
        0,
        None,
        integer_bounds=(("max_dynamic_paths", 0, 10000), ("max_dynamic_types", 0, 254)),
    )

    def __init__(self, type_def: TypeDef):
        limits: dict[str, int] = {}
        typed: list[tuple[str, ClickHouseType, bool]] = []
        skip_paths: set[str] = set()
        skip_regexps: list[str] = []
        for raw_key, raw_value in zip(type_def.keys, type_def.values):
            key = str(raw_key)
            value = str(raw_value)
            if key == "max_dynamic_paths":
                try:
                    limits[key] = int(value)
                    continue
                except ValueError:
                    pass
            if key == "max_dynamic_types":
                try:
                    limits[key] = int(value)
                    continue
                except ValueError:
                    pass
            if key.upper() == "SKIP":
                literal = value[6:].lstrip() if value[:6].upper() == "REGEXP" else ""
                if len(literal) >= 2 and literal[0] == "'" and literal[-1] == "'":
                    skip_regexps.append(_decode_ch_string_literal(literal))
                else:
                    skip_paths.add(unescape_identifier(value))
            elif key.upper() == "SHARED":
                # SHARED only changes how MergeTree parts store the path, the Native bytes match a plain typed path
                path, type_name = _split_shared_path(value)
                typed.append((unescape_identifier(path), get_from_name(type_name), True))
            else:
                typed.append((unescape_identifier(key), get_from_name(value), False))

        typed.sort(key=lambda item: item[0])
        sorted_skip_paths = sorted(skip_paths)
        skip_regexps.sort()
        self.typed_paths = [path for path, _, _ in typed]
        self.typed_types = [ch_type for _, ch_type, _ in typed]
        self.shared_paths = [path for path, _, shared in typed if shared]
        self.skip_paths = sorted_skip_paths
        self.skip_regexps = skip_regexps
        self.skips = [_format_identifier(path) for path in sorted_skip_paths]
        self.skips.extend(f"REGEXP {format_str(regexp)}" for regexp in skip_regexps)
        self.max_dynamic_paths = limits.get("max_dynamic_paths", 0)
        self.max_dynamic_types = limits.get("max_dynamic_types", 0)

        keys: list[str] = []
        values: list[str | int] = []
        parts: list[str] = []
        for key, default in (("max_dynamic_types", 32), ("max_dynamic_paths", 1024)):
            limit_value = limits.get(key)
            if limit_value is not None and limit_value != default:
                keys.append(key)
                values.append(limit_value)
                parts.append(f"{key} = {limit_value}")
        for path, ch_type, shared in typed:
            quoted_path = _format_identifier(path)
            if shared:
                keys.append("SHARED")
                values.append(f"{quoted_path} {ch_type.name}")
                parts.append(f"SHARED {quoted_path} {ch_type.name}")
            else:
                keys.append(quoted_path)
                values.append(ch_type.name)
                parts.append(f"{quoted_path} {ch_type.name}")
        for path in sorted_skip_paths:
            quoted_path = _format_identifier(path)
            keys.append("SKIP")
            values.append(quoted_path)
            parts.append(f"SKIP {quoted_path}")
        for regexp in skip_regexps:
            value = f"REGEXP {format_str(regexp)}"
            keys.append("SKIP")
            values.append(value)
            parts.append(f"SKIP {value}")

        canonical_type_def = TypeDef(type_def.wrappers, tuple(keys), tuple(values))
        super().__init__(canonical_type_def)
        if parts:
            self._name_suffix = f"({', '.join(parts)})"

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        first = next((value for value, hidden in zip(column, null_map) if not hidden), None)
        column = [None if hidden else value for value, hidden in zip(column, null_map)]
        if self.nullable:
            write_json(self, column, dest, ctx)
        else:
            _write_json_values(self, column, dest, ctx, first, True)

    def write_column_prefix(self, dest: bytearray):
        write_uint64(_JSON_SERIALIZATION_VERSION, dest)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext) -> JSONState:
        serialize_version = source.read_uint64()
        if serialize_version == 0:
            source.read_leb128()  # max dynamic types, we ignore this value
        elif serialize_version != 2:
            raise DataError(f"Unrecognized json structure version: {serialize_version} column: `{ctx.column_name}`")
        dynamic_path_cnt = source.read_leb128()
        dynamic_paths = [source.read_leb128_str() for _ in range(dynamic_path_cnt)]
        typed_states = [typed.read_column_prefix(source, ctx) for typed in self.typed_types]
        dynamic_states = [read_dynamic_prefix(self, source, ctx) for _ in range(dynamic_path_cnt)]
        shared_state = SHARED_DATA_TYPE.read_column_prefix(source, ctx)  # noqa: F821  (undefined-name)
        return JSONState(serialize_version, dynamic_paths, typed_states, dynamic_states, shared_state)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: JSONState):
        typed_columns = [
            ch_type.read_column_data(source, num_rows, ctx, read_state)
            for ch_type, read_state in zip(self.typed_types, read_state.typed_states)
        ]
        dynamic_columns = [
            read_variant_column(source, num_rows, ctx, dynamic_state.variant_types, dynamic_state.variant_states)
            for dynamic_state in read_state.dynamic_states
        ]
        shared_columns = SHARED_DATA_TYPE.read_column_data(source, num_rows, ctx, read_state.shared_state)  # noqa: F821 (undefined-name)
        col = []
        for row_num in range(num_rows):
            top: dict[str, Any] = {}
            for ix, field in enumerate(self.typed_paths):
                _nest_value(top, field, typed_columns[ix][row_num])
            for ix, field in enumerate(read_state.dynamic_paths):
                value = dynamic_columns[ix][row_num]
                if value is not None:
                    _nest_value(top, field, value)
            if shared_columns and row_num < len(shared_columns):
                shared_data = shared_columns[row_num]
                if shared_data:
                    for key, raw_value in shared_data.items():
                        value = decode_shared_data_value(raw_value, ctx)
                        if value is not None:
                            _nest_value(top, key, value)
            col.append(top)
        if self.read_format(ctx) == "string":
            return [any_to_json(v) for v in col]
        return col
