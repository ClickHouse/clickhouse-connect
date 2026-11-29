import array
import decimal
import struct
from collections.abc import MutableSequence, Sequence
from math import isfinite, nan
from operator import index
from typing import Any

from clickhouse_connect.datatypes.base import ArrayType, ClickHouseType, TypeDef, _TypeArgs
from clickhouse_connect.driver import ctypes as driver_ctypes
from clickhouse_connect.driver import options
from clickhouse_connect.driver.common import array_type, decimal_prec, decimal_size, first_value, write_array
from clickhouse_connect.driver.ctypes import data_conv
from clickhouse_connect.driver.exceptions import DataError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.parser import escape_enum_key
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.types import ByteSource


class IntBase(ArrayType, registered=False):
    _array_type: str

    def _read_nullable_column(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        # Matches _active_null, which only returns pd.NA for pandas results with extended dtypes
        if not (ctx.use_numpy and ctx.as_pandas and ctx.use_extended_dtypes) or self.read_format(ctx) == "string":
            return super()._read_nullable_column(source, num_rows, ctx, read_state)
        # Build the masked array from the NULL map and the NumPy values instead of one Python object per row.
        # _finalize_column copies it into the column's pandas dtype.
        np = options.np
        null_map = np.frombuffer(source.read_bytes(num_rows), dtype=np.bool_)
        values = self._read_column_binary(source, num_rows, ctx, read_state)
        # dtype.str maps platform aliases such as "<q" to the sized NumPy type pandas uses for a list of ints
        return options.pd.arrays.IntegerArray(values.view(values.dtype.str), null_map)

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        if len(column) == 0:
            return
        np = options.np
        if np is not None and isinstance(column, np.ndarray) and column.dtype.kind in ("i", "u"):
            data_conv.write_native_col(self._array_type, column, dest, ctx.column_name)
            return
        try:
            if self.nullable:
                first = next((x for x in column if x is not None), None)
                if isinstance(first, int):
                    column = [0 if x is None else x for x in column]
                elif isinstance(first, float) or (np is not None and isinstance(first, np.floating)):
                    column = [0 if x is None else int(x) for x in column]
                else:
                    column = [int(x) if x else 0 for x in column]
            elif not isinstance(column[0], int):
                column = [int(x) for x in column]
        except (ValueError, OverflowError):
            float_types = (float, np.floating) if np is not None else (float,)
            value = next((x for x in column if isinstance(x, float_types) and not isfinite(x)), None)
            if value is None:
                raise
            raise ctx.data_error(f"{self.name} value {float(value)} is not finite; pass an integer value") from None
        except TypeError:
            if not self.nullable and any(x is None for x in column):
                raise ctx.data_error(f"None in non-Nullable {self.name} column") from None
            raise
        data_conv.write_native_col(self._array_type, column, dest, ctx.column_name)


class Int8(IntBase):
    _array_type = "b"
    np_type = "b"


class UInt8(IntBase):
    _array_type = "B"
    np_type = "B"


class Int16(IntBase):
    _array_type = "h"
    np_type = "<i2"


class UInt16(IntBase):
    _array_type = "H"
    np_type = "<u2"


class Int32(IntBase):
    _array_type = "i"
    np_type = "<i4"


class UInt32(IntBase):
    _array_type = "I"
    np_type = "<u4"


class Int64(IntBase):
    _array_type = "q"
    np_type = "<i8"


class UInt64(IntBase):
    valid_formats = "signed", "native"
    _array_type = "Q"
    np_type = "<u8"
    python_type = int

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        fmt = self.read_format(ctx)
        if ctx.use_numpy:
            np_type = "<q" if fmt == "signed" else "<u8"
            return driver_ctypes.numpy_conv.read_numpy_array(source, np_type, num_rows)
        arr_type = "q" if fmt == "signed" else "Q"
        return source.read_array(arr_type, num_rows)

    def _read_nullable_column(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        if ctx.use_numpy and ctx.as_pandas and ctx.use_extended_dtypes:
            return super()._read_nullable_column(source, num_rows, ctx, read_state)
        return data_conv.read_nullable_array(source, "q" if self.read_format(ctx) == "signed" else "Q", num_rows, self._active_null(ctx))

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        fmt = self.read_format(ctx)
        if fmt == "string":
            return [str(x) for x in column]
        if ctx.use_extended_dtypes and self.nullable:
            return options.pd.array(column, dtype="Int64" if fmt == "signed" else "UInt64")
        if ctx.use_numpy and self.nullable and (not ctx.use_none):
            return options.np.array(column, dtype="<q" if fmt == "signed" else "<u8")
        return column


class BigInt(ClickHouseType, registered=False):
    _signed = True
    valid_formats = "string", "native"
    python_type = int

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        signed = self._signed
        sz = self.byte_size
        column: list[Any] = []
        app = column.append
        ifb = int.from_bytes
        if self.read_format(ctx) == "string":
            for _ in range(num_rows):
                app(str(ifb(source.read_bytes(sz), "little", signed=signed)))
        else:
            for _ in range(num_rows):
                app(ifb(source.read_bytes(sz), "little", signed=signed))
        return column

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        if len(column) == 0:
            return
        first = first_value(column, self.nullable)
        sz = self.byte_size
        signed = self._signed
        empty = bytes(b"\x00" * sz)
        ext = dest.extend
        if isinstance(first, str) or self.write_format(ctx) == "string":
            if self.nullable:
                for x in column:
                    if x:
                        ext(int(x).to_bytes(sz, "little", signed=signed))
                    else:
                        ext(empty)
            else:
                for x in column:
                    ext(int(x).to_bytes(sz, "little", signed=signed))
            return
        if isinstance(first, int):
            start = len(dest)
            try:
                if self.nullable:
                    for x in column:
                        if x:
                            ext(x.to_bytes(sz, "little", signed=signed))
                        else:
                            ext(empty)
                else:
                    for x in column:
                        ext(x.to_bytes(sz, "little", signed=signed))
                return
            except AttributeError:
                del dest[start:]
        if self.nullable:
            for x in column:
                if x:
                    ext(index(x).to_bytes(sz, "little", signed=signed))
                else:
                    ext(empty)
        else:
            for x in column:
                ext(index(x).to_bytes(sz, "little", signed=signed))

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if ctx.as_pandas and self.nullable:
            # pandas infers float64 for ints with None, and pd.concat of int64 and uint64 blocks gives float64.
            # Both lose precision above 2**53, so keep the Python ints in an object column.
            return options.np.array(column, dtype=object)
        return column


class Int128(BigInt):
    byte_size = 16
    _signed = True


class UInt128(BigInt):
    byte_size = 16
    _signed = False


class Int256(BigInt):
    byte_size = 32
    _signed = True


class UInt256(BigInt):
    byte_size = 32
    _signed = False


class Float(ArrayType, registered=False):
    _array_type = "f"
    python_type = float

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if self.read_format(ctx) == "string":
            return [str(x) for x in column]
        if ctx.use_numpy and self.nullable and (not ctx.use_none):
            return options.np.array(column, dtype=self.np_type)
        return column

    def _active_null(self, ctx: QueryContext):
        if ctx.use_extended_dtypes:
            return nan
        if ctx.use_none:
            return None
        if ctx.use_numpy:
            return nan
        return 0.0

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        if len(column) == 0:
            return
        np = options.np
        if np is not None and isinstance(column, np.ndarray) and column.dtype.kind == "f":
            data_conv.write_native_col(self._array_type, column, dest, ctx.column_name)
            return
        if self.nullable:
            first = next((x for x in column if x is not None), None)
            if not isinstance(first, float):
                column = [0 if x is None else float(x) for x in column]
            else:
                column = [0 if x is None else x for x in column]
        elif not isinstance(column[0], float):
            column = [float(x) for x in column]
        data_conv.write_native_col(self._array_type, column, dest, ctx.column_name)


class Float32(Float):
    np_type = "<f4"


class Float64(Float):
    _array_type = "d"
    np_type = "<f8"


class BFloat16(ArrayType):
    _array_type = "H"
    python_type = float
    np_type = "<f4"

    def _write_column_binary(
        self,
        column: Sequence[Any],
        dest: bytearray,
        ctx: InsertContext,
    ):
        if len(column) == 0:
            return

        if self.nullable:
            first = next((x for x in column if x is not None), None)
            if isinstance(first, float):
                column = [0 if x is None else x for x in column]
            else:
                column = [0 if x is None else float(x) for x in column]
        elif not isinstance(column[0], float):
            column = [float(x) for x in column]

        vals = array.array("H")
        extend = vals.extend
        for x in column:
            bits32 = struct.unpack("<I", struct.pack("<f", x))[0]
            extend([bits32 >> 16])

        write_array(self._array_type, vals, dest, ctx.column_name)

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        if ctx.use_numpy:
            arr16 = driver_ctypes.numpy_conv.read_numpy_array(source, "<u2", num_rows)
            return (arr16.astype(options.np.uint32) << options.np.uint32(16)).view(options.np.float32)

        raw = source.read_array(self._array_type, num_rows)
        return [struct.unpack("<f", struct.pack("<I", v << 16))[0] for v in raw]

    def _read_nullable_column(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        null_map = source.read_bytes(num_rows)

        if ctx.use_numpy:
            arr16 = driver_ctypes.numpy_conv.read_numpy_array(source, "<u2", num_rows)
            floats = (arr16.astype(options.np.uint32) << options.np.uint32(16)).view(options.np.float32)
            return data_conv.build_nullable_column(floats, null_map, self._active_null(ctx))

        raw = source.read_array(self._array_type, num_rows)
        floats = [struct.unpack("<f", struct.pack("<I", v << 16))[0] for v in raw]
        return data_conv.build_nullable_column(floats, null_map, self._active_null(ctx))

    def _finalize_column(self, column, ctx: QueryContext):
        if ctx.use_extended_dtypes and self.nullable:
            return options.pd.array(column, dtype="Float32")
        if ctx.use_numpy and not isinstance(column, options.np.ndarray):
            return options.np.array(column, dtype=self.np_type)
        return column

    def _active_null(self, ctx: QueryContext):
        if ctx.use_extended_dtypes:
            return nan
        if ctx.use_none:
            return None
        if ctx.use_numpy:
            return nan
        return 0.0


class Bool(ClickHouseType):
    np_type = "?"
    python_type = bool
    byte_size = 1

    def _read_column_binary(self, source: ByteSource, num_rows: int, _ctx: QueryContext, _read_state: Any):
        column = source.read_bytes(num_rows)
        return [b != 0 for b in column]

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if ctx.use_numpy:
            return options.np.array(column)
        return column

    def _write_column_binary(self, column, dest, ctx):
        write_array("B", [1 if x else 0 for x in column], dest, ctx.column_name)


class Boolean(Bool):
    pass


class Enum(ClickHouseType):
    __slots__ = "_name_map", "_int_map", "_write_name_map"
    _array_type = "b"
    valid_formats = "native", "int"
    python_type = str
    _type_args = _TypeArgs(1, None, integer_bounds=(("value", -32768, 32767),))

    def __init__(self, type_def: TypeDef):
        super().__init__(type_def)
        escaped_keys = [escape_enum_key(key) for key in type_def.keys]
        self._name_map = dict(zip(type_def.keys, type_def.values))
        self._write_name_map = {None: 0, **self._name_map} if self.nullable else self._name_map
        self._int_map = dict(zip(type_def.values, type_def.keys))
        val_str = ", ".join(f"'{key}' = {value}" for key, value in zip(escaped_keys, type_def.values))
        self._name_suffix = f"({val_str})"

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        column = source.read_array(self._array_type, num_rows)
        if self.read_format(ctx) == "int":
            return column
        lookup = self._int_map.get
        return [lookup(x, None) for x in column]

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        lookup = self._name_map
        nullable = self.nullable
        valid_codes = self._int_map

        def check_codes(values):
            for value in values:
                if value is None or isinstance(value, str):
                    continue
                try:
                    valid = value in valid_codes
                except TypeError:
                    continue
                if not valid and not (nullable and value == 0):
                    raise ctx.data_error(f"Enum code {value!r} is not defined in {self.name}") from None

        if isinstance(first_value(column, nullable), str):
            write_lookup = self._write_name_map
            try:
                values = [write_lookup[value] for value in column]
            except (KeyError, TypeError):
                pass
            else:
                check_codes(values)
                write_array(self._array_type, values, dest, ctx.column_name)
                return
        else:
            check_codes(column)
            try:
                if nullable:
                    column = [0 if value is None else value for value in column]
                write_array(self._array_type, column, dest, ctx.column_name)
                return
            except DataError:
                pass
        try:
            column = [lookup[value] if isinstance(value, str) else 0 if value is None and nullable else value for value in column]
        except KeyError as ex:
            raise ctx.data_error(f"Enum label {ex.args[0]!r} is not defined in {self.name}") from None
        check_codes(column)
        write_array(self._array_type, column, dest, ctx.column_name)


class Enum8(Enum):
    _array_type = "b"
    byte_size = 1
    _type_args = _TypeArgs(1, None, integer_bounds=(("value", -128, 127),))


class Enum16(Enum):
    _array_type = "h"
    byte_size = 2


class Decimal(ClickHouseType):
    __slots__ = "prec", "scale", "_mult", "_zeros", "byte_size", "_array_type"
    python_type = decimal.Decimal
    dec_size = 0
    _type_args = _TypeArgs(2, 2, integer_bounds=((0, 1, 76), (1, 0, 76)))

    @classmethod
    def build(cls: type["Decimal"], type_def: TypeDef):
        size = cls.dec_size
        if size == 0:
            prec = type_def.values[0]
            scale = type_def.values[1]
            size = decimal_size(prec)
        else:
            prec = decimal_prec[size]
            scale = type_def.values[0]
        type_cls = BigDecimal if size > 64 else Decimal
        return type_cls(type_def, prec, size, scale)

    def __init__(self, type_def: TypeDef, prec, size, scale):
        super().__init__(type_def)
        self.prec = prec
        self.scale = scale
        self._mult = 10**scale
        self.byte_size = size // 8
        self._zeros = bytes([0] * self.byte_size)
        self._name_suffix = f"({prec}, {scale})"
        self._array_type = array_type(self.byte_size, True)

    def _read_column_binary(self, source: ByteSource, num_rows: int, _ctx: QueryContext, _read_state: Any):
        column = source.read_array(self._array_type, num_rows)
        dec = decimal.Decimal
        scale = self.scale
        if scale == 0:
            return [dec(x) for x in column]
        return [dec(x).scaleb(-scale) for x in column]

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        with decimal.localcontext() as dec_ctx:
            dec_ctx.prec = decimal.MAX_PREC
            dec_ctx.clamp = 0
            dec = decimal.Decimal
            mult = self._mult
            if self.nullable:
                write_array(self._array_type, [int(dec(str(x)) * mult) if x else 0 for x in column], dest, ctx.column_name)
            else:
                write_array(self._array_type, [int(dec(str(x)) * mult) for x in column], dest, ctx.column_name)

    def _active_null(self, ctx: QueryContext):
        if ctx.use_none:
            return None
        digits = "0".rjust(self.prec, "0")
        scale = self.scale
        return decimal.Decimal(f"{digits[:-scale]}.{digits[-scale:]}")


class BigDecimal(Decimal, registered=False):
    def _read_column_binary(self, source: ByteSource, num_rows: int, _ctx: QueryContext, _read_state: Any):
        dec = decimal.Decimal
        scale = self.scale
        column: list[Any] = []
        app = column.append
        sz = self.byte_size
        ifb = int.from_bytes
        if scale == 0:
            for _ in range(num_rows):
                app(dec(ifb(source.read_bytes(sz), "little", signed=True)))
            return column
        # localcontext with ctx.prec = self.prec is required because scaleb()
        # rounds to context precision. Default prec is 28 which would silently
        # truncate Decimal128 (prec up to 38) and Decimal256 (prec up to 76) values.
        with decimal.localcontext() as ctx:
            ctx.prec = self.prec
            for _ in range(num_rows):
                app(dec(ifb(source.read_bytes(sz), "little", signed=True)).scaleb(-scale))
        return column

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, _ctx):
        with decimal.localcontext() as ctx:
            ctx.prec = decimal.MAX_PREC
            ctx.clamp = 0
            mult = decimal.Decimal(f"{self._mult}.{'0' * self.scale}")
            sz = self.byte_size
            itb = int.to_bytes
            if self.nullable:
                v = self._zeros
                for x in column:
                    dest += v if not x else itb(int(decimal.Decimal(str(x)) * mult), sz, "little", signed=True)
            else:
                for x in column:
                    dest += itb(int(decimal.Decimal(str(x)) * mult), sz, "little", signed=True)


class Decimal32(Decimal):
    dec_size = 32
    _type_args = _TypeArgs(1, 1, integer_bounds=((0, 0, 9),))


class Decimal64(Decimal):
    dec_size = 64
    _type_args = _TypeArgs(1, 1, integer_bounds=((0, 0, 18),))


class Decimal128(BigDecimal):
    dec_size = 128
    _type_args = _TypeArgs(1, 1, integer_bounds=((0, 0, 38),))


class Decimal256(BigDecimal):
    dec_size = 256
    _type_args = _TypeArgs(1, 1, integer_bounds=((0, 0, 76),))


class Interval(Int64, registered=False):
    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if self.read_format(ctx) == "string":
            return [str(x) for x in column]
        if ctx.use_extended_dtypes and self.nullable:
            # base_type is the interval type name, which is not a pandas dtype
            return options.pd.array(column, dtype="Int64")
        if ctx.use_numpy and self.nullable and (not ctx.use_none):
            return options.np.array(column, dtype=self.np_type)
        return column


class IntervalNanosecond(Interval):
    pass


class IntervalMicrosecond(Interval):
    pass


class IntervalMillisecond(Interval):
    pass


class IntervalSecond(Interval):
    pass


class IntervalMinute(Interval):
    pass


class IntervalHour(Interval):
    pass


class IntervalDay(Interval):
    pass


class IntervalWeek(Interval):
    pass


class IntervalMonth(Interval):
    pass


class IntervalQuarter(Interval):
    pass


class IntervalYear(Interval):
    pass
