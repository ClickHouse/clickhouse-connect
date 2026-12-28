from collections.abc import Collection, Sequence
from typing import Any

from clickhouse_connect.datatypes.base import ClickHouseType, TypeDef, _TypeArgs, _writing_geometry_collection
from clickhouse_connect.datatypes.container import Array
from clickhouse_connect.datatypes.dynamic import Variant, VariantState, read_variant_column
from clickhouse_connect.datatypes.registry import _building_server_type_name, get_from_name
from clickhouse_connect.driver.common import write_uint64
from clickhouse_connect.driver.context import BaseQueryContext
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.types import ByteSource

POINT_DATA_TYPE: ClickHouseType
RING_DATA_TYPE: ClickHouseType
POLYGON_DATA_TYPE: ClickHouseType
MULTI_POLYGON_DATA_TYPE: ClickHouseType

# ruff: noqa: F821 (Undefine name)


class Point(ClickHouseType):
    def _data_size(self, sample: Collection) -> int:
        return POINT_DATA_TYPE._data_size(sample)

    def _write_column_binary(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        # Nullable(Point) rows that are None are hidden by the NULL map the base class writes
        if self.nullable:
            POINT_DATA_TYPE._write_masked_column_data(column, dest, ctx, [value is None for value in column])
        else:
            POINT_DATA_TYPE.write_column_data(column, dest, ctx)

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
        POINT_DATA_TYPE._write_masked_column_data(column, dest, ctx, null_map)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return POINT_DATA_TYPE.read_column_prefix(source, ctx)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        return POINT_DATA_TYPE.read_column_data(source, num_rows, ctx, read_state)


class Ring(ClickHouseType):
    def _data_size(self, sample: Collection) -> int:
        return RING_DATA_TYPE._data_size(sample)

    def write_column(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return RING_DATA_TYPE.write_column(column, dest, ctx)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return RING_DATA_TYPE.write_column_data(column, dest, ctx)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        RING_DATA_TYPE._write_masked_column_data(column, dest, ctx, null_map)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return RING_DATA_TYPE.read_column_prefix(source, ctx)

    def read_column_data(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state) -> Sequence:
        return RING_DATA_TYPE.read_column_data(source, num_rows, ctx, read_state)


class Polygon(ClickHouseType):
    def _data_size(self, sample: Collection) -> int:
        return POLYGON_DATA_TYPE._data_size(sample)

    def write_column(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return POLYGON_DATA_TYPE.write_column(column, dest, ctx)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return POLYGON_DATA_TYPE.write_column_data(column, dest, ctx)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        POLYGON_DATA_TYPE._write_masked_column_data(column, dest, ctx, null_map)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return POLYGON_DATA_TYPE.read_column_prefix(source, ctx)

    def read_column_data(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        return POLYGON_DATA_TYPE.read_column_data(source, num_rows, ctx, read_state)


class MultiPolygon(ClickHouseType):
    def _data_size(self, sample: Collection) -> int:
        return MULTI_POLYGON_DATA_TYPE._data_size(sample)

    def write_column(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return MULTI_POLYGON_DATA_TYPE.write_column(column, dest, ctx)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        return MULTI_POLYGON_DATA_TYPE.write_column_data(column, dest, ctx)

    def _write_masked_column_data(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
        null_map: Sequence[bool],
    ) -> None:
        MULTI_POLYGON_DATA_TYPE._write_masked_column_data(column, dest, ctx, null_map)

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return MULTI_POLYGON_DATA_TYPE.read_column_prefix(source, ctx)

    def read_column_data(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        return MULTI_POLYGON_DATA_TYPE.read_column_data(source, num_rows, ctx, read_state)


class LineString(Ring):
    pass


class MultiLineString(Polygon):
    pass


class MultiPoint(Ring):
    pass


class _GeometryCollectionVariant(Variant, registered=False):
    @classmethod
    def read_format(cls, ctx: BaseQueryContext) -> str:
        return Geometry.read_format(ctx)


class _GeometryCollection(ClickHouseType, registered=False):
    base_type = "GeometryCollection"
    python_type = None

    def __init__(self, type_def: TypeDef, physical_type: ClickHouseType):
        super().__init__(type_def)
        self._physical_type = physical_type

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext):
        return self._physical_type.read_column_prefix(source, ctx)

    def read_column_data(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        return self._physical_type.read_column_data(source, num_rows, ctx, read_state)

    def write_column_prefix(self, dest: bytearray):
        self._physical_type.write_column_prefix(dest)

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        self._physical_type.write_column_data(column, dest, ctx)

    def _data_size(self, sample: Collection) -> int:
        return self._physical_type._data_size(sample)


class Geometry(Variant):
    """ClickHouse Geometry with its fixed Native discriminator order."""

    python_type = None
    valid_formats = "typed", "native"
    _type_args = _TypeArgs()
    _alternative_names = (
        "LineString",
        "MultiLineString",
        "MultiPolygon",
        "Point",
        "Polygon",
        "Ring",
        "MultiPoint",
    )
    _collection_member_names = (
        "LineString",
        "MultiLineString",
        "MultiPoint",
        "MultiPolygon",
        "Point",
        "Polygon",
    )

    def __init__(self, type_def: TypeDef):
        ClickHouseType.__init__(self, type_def)
        self._insert_name = self.name
        self.element_types = [get_from_name(name) for name in self._alternative_names]
        token = _building_server_type_name.set(None)
        try:
            inner_variant = _GeometryCollectionVariant(TypeDef((), (), self._collection_member_names))
        finally:
            _building_server_type_name.reset(token)
        collection_array = Array.__new__(Array)
        ClickHouseType.__init__(collection_array, TypeDef((), (), (inner_variant.name,)))
        collection_array.element_type = inner_variant
        collection_array._name_suffix = f"({inner_variant.name})"
        collection_array._insert_name = f"Array({inner_variant.insert_name})"
        self._collection_element = _GeometryCollection(TypeDef(), collection_array)
        self._element_types_with_collection = [*self.element_types, self._collection_element]
        self._build_dispatch()

    def _active_elements(self, ctx: BaseQueryContext | None) -> list[ClickHouseType]:
        if ctx is not None and ctx._has_geometry_collection:
            return self._element_types_with_collection
        return self.element_types

    def read_column_prefix(self, source: ByteSource, ctx: QueryContext) -> VariantState:
        discriminator_mode = source.read_uint64()
        element_states = [e_type.read_column_prefix(source, ctx) for e_type in self._active_elements(ctx)]
        return VariantState(discriminator_mode, element_states)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: VariantState) -> Sequence:
        typed = self.read_format(ctx) == "typed"
        return read_variant_column(source, num_rows, ctx, self._active_elements(ctx), read_state.element_states, typed=typed)

    def write_column_prefix(self, dest: bytearray):
        write_uint64(0, dest)  # discriminator_mode = 0
        elements = self._element_types_with_collection if _writing_geometry_collection.get() else self.element_types
        for e_type in elements:
            e_type.write_column_prefix(dest)
