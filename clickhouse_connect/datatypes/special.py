import array
from collections.abc import Collection, MutableSequence, Sequence
from typing import Any
from uuid import UUID as PYUUID

from clickhouse_connect.datatypes.base import ArrayType, ClickHouseType, TypeDef, UnsupportedType, _TypeArgs
from clickhouse_connect.datatypes.container import _contains_dynamic
from clickhouse_connect.datatypes.registry import _canonicalize_variant_name, get_from_name
from clickhouse_connect.driver import options
from clickhouse_connect.driver.ctypes import data_conv
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.types import ByteSource

empty_uuid_b = bytes(b"\x00" * 16)
_UUID_INPUT_TYPES = (str, int, PYUUID, bytes, bytearray, memoryview)


def _write_big_endian_uuids(values: list[bytes], dest: bytearray):
    # The values are big-endian and ClickHouse wants each 8 byte half little-endian, so swap every half
    halves = array.array("Q", b"".join(values))
    halves.byteswap()
    dest += halves


class UUID(ClickHouseType):
    python_type = PYUUID
    valid_formats = "string", "native"
    np_type = "U36"
    byte_size = 16

    def python_null(self, ctx):
        return "" if self.read_format(ctx) == "string" else PYUUID(int=0)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        if self.read_format(ctx) == "string":
            return self._read_binary_str(source, num_rows)
        return data_conv.read_uuid_col(source, num_rows)

    @staticmethod
    def _read_binary_str(source: ByteSource, num_rows: int):
        v = source.read_array("Q", num_rows * 2)
        column: list[str] = []
        app = column.append
        for i in range(num_rows):
            ix = i << 1
            x = f"{(v[ix] << 64 | v[ix + 1]):032x}"
            app(f"{x[:8]}-{x[8:12]}-{x[12:16]}-{x[16:20]}-{x[20:]}")
        return column

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        # The first str, int, UUID or binary value selects the writer
        first = next((v for v in column if v is not None and isinstance(v, _UUID_INPUT_TYPES)), None)
        empty = empty_uuid_b
        if isinstance(first, str) or self.write_format(ctx) == "string":
            _write_big_endian_uuids([int(v.replace("-", ""), 16).to_bytes(16, "big") if v else empty for v in column], dest)
        elif isinstance(first, int):
            # Unbound int.to_bytes so a non-int value later in the column still raises TypeError
            _write_big_endian_uuids([int.to_bytes(x, 16, "big") if x else empty for x in column], dest)
        elif isinstance(first, PYUUID):
            _write_big_endian_uuids([v.bytes if v else empty for v in column], dest)
        elif isinstance(first, (bytes, bytearray, memoryview)):
            for v in column:
                # len() of a memoryview counts items, not bytes
                if isinstance(v, memoryview):
                    v = v.tobytes()
                if not v:
                    dest += empty
                elif len(v) != 16:
                    raise ctx.data_error(f"UUID bytes length is {len(v)}, expected 16")
                else:
                    dest += v[7::-1] + v[:7:-1]
        else:
            for v in column:
                if (
                    v is not None
                    and not (isinstance(v, float) and v != v)
                    and not (options.pd is not None and (v is options.pd.NA or v is options.pd.NaT))
                ):
                    raise ctx.data_error(f"Unsupported UUID value type: {type(v).__name__}")
            dest += empty * len(column)


class Nothing(ArrayType):
    _array_type = "b"

    def __init__(self, type_def: TypeDef):
        super().__init__(type_def)
        self.nullable = True

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        # base_type is not a pandas dtype; every value is null regardless of token
        if ctx.use_extended_dtypes:
            return options.np.full(len(column), None, dtype="object")
        return super()._finalize_column(column, ctx)

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, _ctx):
        dest += bytes(0x30 for _ in range(len(column)))


class SimpleAggregateFunction(ClickHouseType):
    _slots = ("element_type", "nullable_type")
    _type_args = _TypeArgs(2, 2, nested=(1,))

    @property
    def insert_name(self) -> str:
        if _contains_dynamic(self.element_type):
            name = self.element_type.insert_name
            for wrapper in reversed(self.wrappers):
                name = f"{wrapper}({name})"
            return name
        return super().insert_name

    def __init__(self, type_def: TypeDef):
        self.element_type: ClickHouseType = get_from_name(type_def.values[1])
        element_name = _canonicalize_variant_name(type_def.values[1], self.element_type)
        canonical_type_def = TypeDef(type_def.wrappers, type_def.keys, (type_def.values[0], element_name))
        super().__init__(canonical_type_def)
        self._name_suffix = canonical_type_def.arg_str
        self.byte_size = self.element_type.byte_size
        self.python_type = self.element_type.python_type
        self.nano_divisor = self.element_type.nano_divisor
        # Nullable(SimpleAggregateFunction(f, T)) has the column bytes of Nullable(T), unless T is already
        # Nullable or reads its column without a null map, as Array and Map do
        self.nullable_type: ClickHouseType | None = None
        reads_null_map = (
            isinstance(self.element_type, SimpleAggregateFunction)
            or type(self.element_type).read_column_data is ClickHouseType.read_column_data
        )
        if self.nullable and reads_null_map and not (self.element_type.low_card or self.element_type.nullable):
            self.nullable_type = get_from_name(f"Nullable({element_name})")

    @property
    def np_type(self) -> str:  # type: ignore[override]
        return self.element_type.np_type

    def _data_size(self, sample: Collection[Any]) -> int:
        return self.element_type.data_size(sample)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return self.element_type.read_column_prefix(source, ctx)

    def write_column_prefix(self, dest: bytearray):
        self.element_type.write_column_prefix(dest)

    def read_column_data(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        if self.nullable_type is not None and ctx.as_pandas and ctx.use_extended_dtypes:
            return self.nullable_type.read_column_data(source, num_rows, ctx, read_state)
        return super().read_column_data(source, num_rows, ctx, read_state)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any):
        return self.element_type.read_column_data(source, num_rows, ctx, read_state)

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        if self.nullable:
            self.element_type._write_masked_column_data(column, dest, ctx, [value is None for value in column])
        else:
            self.element_type.write_column_data(column, dest, ctx)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        if self.nullable:
            null_map = [hidden or value is None for value, hidden in zip(column, null_map)]
            dest += bytes(null_map)
        self.element_type._write_masked_column_data(column, dest, ctx, null_map)


class AggregateFunction(UnsupportedType):
    _type_args = _TypeArgs(1, None, variadic_nested=1)

    def __init__(self, type_def: TypeDef):
        values = tuple(_canonicalize_argument(value) for value in type_def.values)
        super().__init__(TypeDef(type_def.wrappers, type_def.keys, values) if values != type_def.values else type_def)


def _canonicalize_argument(value: Any) -> Any:
    """Canonicalize an AggregateFunction argument, leaving anything that is not a type alone."""
    if not isinstance(value, str) or "Variant" not in value:
        return value
    try:
        return _canonicalize_variant_name(value, get_from_name(value))
    except Exception:  # noqa: BLE001 - a non-type argument keeps its original spelling
        return value
