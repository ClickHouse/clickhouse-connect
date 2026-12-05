from __future__ import annotations

import array
import re
import zoneinfo
from abc import abstractmethod
from collections.abc import Callable, MutableSequence, Sequence
from datetime import date, datetime, time, timedelta, tzinfo
from math import floor
from typing import TYPE_CHECKING, Any, NamedTuple, cast

if TYPE_CHECKING:
    import numpy

from clickhouse_connect import common
from clickhouse_connect.datatypes.base import ClickHouseType, TypeDef, _TypeArgs
from clickhouse_connect.driver import ctypes as driver_ctypes
from clickhouse_connect.driver import options, tzutil
from clickhouse_connect.driver.common import first_value, int_size, np_date_types, write_array
from clickhouse_connect.driver.ctypes import data_conv
from clickhouse_connect.driver.exceptions import DataError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.types import ByteSource

epoch_start_date = date(1970, 1, 1)
epoch_start_datetime = datetime(1970, 1, 1)
_EPOCH_ORDINAL = epoch_start_date.toordinal()
_NUMPY_TIME_UNITS = {
    "W": (604_800, 1),
    "D": (86_400, 1),
    "h": (3_600, 1),
    "m": (60, 1),
    "s": (1, 1),
    "ms": (1, 1_000),
    "us": (1, 1_000_000),
    "ns": (1, 1_000_000_000),
    "ps": (1, 1_000_000_000_000),
    "fs": (1, 1_000_000_000_000_000),
    "as": (1, 1_000_000_000_000_000_000),
}


def _numpy_datetime64_to_ticks(value: numpy.datetime64, precision: int, column_name: str | None) -> int:
    raw = int(value.astype("int64"))
    if raw == -(1 << 63):
        raise DataError(f"column '{column_name}' cannot insert NumPy datetime64 NaT")
    unit, multiplier = options.np.datetime_data(value.dtype)
    if unit in ("Y", "M"):
        days = value.astype("datetime64[D]")
        if int(days.astype(value.dtype).astype("int64")) != raw:
            raise DataError(f"column '{column_name}' NumPy datetime64 value out of range")
        raw = int(days.astype("int64"))
        unit, multiplier = "D", 1
    numerator, denominator = _NUMPY_TIME_UNITS[unit]
    return raw * int(multiplier) * numerator * precision // denominator


def _legacy_days(value: Any, epoch: date) -> int | float:
    toordinal = getattr(value, "toordinal", None)
    if toordinal is not None:
        try:
            return toordinal() - _EPOCH_ORDINAL
        except (AttributeError, ValueError):
            pass
    return (value - epoch).days


def _localized_timestamp(value: datetime, target_tz: tzinfo) -> float:
    if value.utcoffset() is None:
        value = value.replace(tzinfo=target_tz)
    return value.timestamp()


def _local_timestamp(value: datetime) -> float:
    try:
        return value.timestamp()
    except OSError:
        # Bypass Windows C runtime limits near the epoch.
        return value.replace(tzinfo=tzutil.local_tz).timestamp()


class Date(ClickHouseType):
    _array_type = "H"
    np_type = "datetime64[D]"
    nano_divisor = 86400 * 1000000000
    valid_formats = "native", "int"
    python_type = date
    byte_size = 2

    @property
    def pandas_dtype(self):
        return "datetime64[s]"

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        if self.read_format(ctx) == "int":
            return source.read_array(self._array_type, num_rows)
        if ctx.use_numpy:
            return driver_ctypes.numpy_conv.read_numpy_array(source, "<u2", num_rows).astype(self.np_type)
        return data_conv.read_date_col(source, num_rows)

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        first = first_value(column, self.nullable)
        if isinstance(first, int) or self.write_format(ctx) == "int":
            if self.nullable:
                column = [x if x else 0 for x in column]
        else:
            days = None
            try:
                if self.nullable:
                    days = [0 if x is None else x.toordinal() - _EPOCH_ORDINAL for x in column]
                else:
                    days = [x.toordinal() - _EPOCH_ORDINAL for x in column]
            except (AttributeError, ValueError):
                pass
            if days is None:
                # Cold path for invalid values. Raises the previous error for the offending value.
                epoch = epoch_start_datetime if isinstance(first, datetime) else epoch_start_date
                if self.nullable:
                    days = [0 if x is None else _legacy_days(x, epoch) for x in column]
                else:
                    days = [_legacy_days(x, epoch) for x in column]
            column = days
        write_array(self._array_type, column, dest, ctx.column_name)

    def _build_lc_dictionary(self, column: Sequence, ctx: InsertContext) -> tuple[list[Any], list[int]]:
        index, keys = super()._build_lc_dictionary(column, ctx)
        if isinstance(first_value(index, self.nullable), int) or self.write_format(ctx) == "int":
            return index, keys
        for x in index:
            if isinstance(x, datetime) and x.tzinfo is not None and x.utcoffset() is not None:
                break
        else:
            return index, keys
        # Equal instants can have different calendar dates. Rebuild from dates so none are collapsed.
        column = [x.date() if isinstance(x, datetime) and x.tzinfo is not None else x for x in column]
        return super()._build_lc_dictionary(column, ctx)

    def _read_nullable_column(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        if not (ctx.use_numpy and ctx.as_pandas and ctx.use_extended_dtypes) or self.read_format(ctx) == "int":
            return super()._read_nullable_column(source, num_rows, ctx, read_state)
        # Mask NULLs on the datetime64 array instead of building one Python object per row
        np = options.np
        is_null = np.frombuffer(source.read_bytes(num_rows), dtype=np.bool_)
        column = self._read_column_binary(source, num_rows, ctx, read_state)
        column[is_null] = np.datetime64("NaT")
        return column

    def _active_null(self, ctx: QueryContext):
        fmt = self.read_format(ctx)
        if ctx.use_extended_dtypes:
            if fmt == "int":
                return options.pd.NA
            if ctx.use_numpy and not ctx.use_none:
                # NumPy's datetime64 conversion rejects Pandas NaT.
                return options.np.datetime64("NaT", self._null_time_unit)
            return options.pd.NaT
        if ctx.use_none:
            return None
        if fmt == "int":
            return 0
        if ctx.use_numpy:
            return options.np.datetime64(0, self._null_time_unit)
        return epoch_start_date

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if self.read_format(ctx) == "int":
            return column

        if ctx.use_numpy and self.nullable and not ctx.use_none:
            return options.np.array(column, dtype=self.np_type)

        if ctx.use_extended_dtypes:
            if isinstance(column, options.np.ndarray) and options.np.issubdtype(column.dtype, options.np.datetime64):
                return column.astype(self.pandas_dtype)

            if isinstance(column, options.pd.DatetimeIndex):
                if column.tz is None:
                    return column.astype(self.pandas_dtype)

                naive = column.tz_convert("UTC").tz_localize(None).astype(self.pandas_dtype)
                return naive.tz_localize("UTC").tz_convert(column.tz)

            if self.nullable and isinstance(column, list):
                return options.np.array([None if options.pd.isna(s) else s for s in column]).astype(self.pandas_dtype)

            return options.pd.to_datetime(column, errors="coerce").to_numpy(dtype=self.pandas_dtype, copy=False)

        return column


class Date32(Date):
    byte_size = 4
    _array_type = "l" if int_size == 2 else "i"

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any):
        if ctx.use_numpy:
            return driver_ctypes.numpy_conv.read_numpy_array(source, "<i4", num_rows).astype(self.np_type)
        if self.read_format(ctx) == "int":
            return source.read_array(self._array_type, num_rows)
        return data_conv.read_date32_col(source, num_rows)


class DateTimeBase(ClickHouseType, registered=False):
    __slots__ = ("tzinfo",)
    tzinfo: tzinfo | None
    valid_formats = "native", "int"
    python_type = datetime

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        np = options.np
        if self.nullable and np is not None:
            sample = first_value(column, True)
            if isinstance(sample, datetime):
                # NumPy NaT values after a Python datetime sample fail the datetime path.
                start = len(dest)
                try:
                    super().write_column_data(column, dest, ctx)
                    return
                except (AttributeError, TypeError):
                    del dest[start:]
            elif not isinstance(sample, np.datetime64):
                super().write_column_data(column, dest, ctx)
                return
            column = [None if isinstance(value, np.datetime64) and np.isnat(value) else value for value in column]
        super().write_column_data(column, dest, ctx)

    @property
    def pandas_dtype(self):
        """Sets dtype for pandas datetime objects"""
        return "datetime64[s]"

    def _read_nullable_column(self, source: ByteSource, num_rows: int, ctx: QueryContext, read_state: Any) -> Sequence:
        if not (ctx.use_numpy and ctx.as_pandas and ctx.use_extended_dtypes) or self.read_format(ctx) == "int":
            return super()._read_nullable_column(source, num_rows, ctx, read_state)
        null_map = source.read_bytes(num_rows)
        column = self._read_column_binary(source, num_rows, ctx, read_state)
        if isinstance(column, options.pd.DatetimeIndex):
            # Mask NULLs on the timezone-aware DatetimeIndex instead of building one Timestamp per row
            is_valid = ~options.np.frombuffer(null_map, dtype=options.np.bool_)
            return column.where(is_valid)
        return data_conv.build_nullable_column(column, null_map, self._active_null(ctx))

    def _active_null(self, ctx: QueryContext):
        fmt = self.read_format(ctx)
        if ctx.use_extended_dtypes:
            return options.pd.NA if fmt == "int" else options.pd.NaT
        if ctx.use_none:
            return None
        if self.read_format(ctx) == "int":
            return 0
        if ctx.use_numpy:
            return options.np.datetime64(0, self._null_time_unit)
        return epoch_start_datetime

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        if ctx.use_extended_dtypes:
            if isinstance(column, options.np.ndarray) and options.np.issubdtype(column.dtype, options.np.datetime64):
                return column.astype(self.pandas_dtype)

            if isinstance(column, options.pd.DatetimeIndex) or (
                isinstance(column, list) and hasattr(next((s for s in column if not options.pd.isna(s)), None), "tz")
            ):
                if isinstance(column, list):
                    column = options.pd.DatetimeIndex(column)

                dti = cast(Any, column)
                if dti.tz is None:
                    result = dti.astype(self.pandas_dtype)
                    return options.pd.array(result) if self.nullable else result

                naive_ns = dti.tz_convert("UTC").tz_localize(None).astype(self.pandas_dtype)
                tz_aware_result = naive_ns.tz_localize("UTC").tz_convert(dti.tz)
                return options.pd.array(tz_aware_result) if self.nullable else tz_aware_result

            if self.nullable:
                return options.pd.array([None if options.pd.isna(s) else s for s in column], dtype=self.pandas_dtype)
        return column


class DateTime(DateTimeBase):
    _array_type = "L" if int_size == 2 else "I"
    np_type = "datetime64[s]"
    nano_divisor = 1000000000
    byte_size = 4
    _type_args = _TypeArgs(0, 1)

    @classmethod
    def build(cls: type[DateTime], type_def: TypeDef):
        # Like the server, read DateTime(P[, tz]) as DateTime64(P[, tz]) when P > 0, and DateTime(0[, tz]) as DateTime([tz])
        if type_def.values and isinstance(type_def.values[0], int):
            if type_def.values[0] > 0:
                return DateTime64(type_def)
            type_def = TypeDef(type_def.wrappers, type_def.keys, type_def.values[1:])
        return cls(type_def)

    def __init__(self, type_def: TypeDef):
        super().__init__(type_def)
        self._name_suffix = type_def.arg_str
        if len(type_def.values) > 0:
            tz_name = type_def.values[0][1:-1]
            try:
                self.tzinfo = tzutil.resolve_zone(tz_name)
            except zoneinfo.ZoneInfoNotFoundError as ex:
                raise ProgrammingError(f"Column timezone {tz_name} is not recognized; {tzutil.TZDATA_HINT}") from ex
        else:
            self.tzinfo = None

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any) -> Sequence:
        if self.read_format(ctx) == "int":
            return source.read_array(self._array_type, num_rows)
        active_tz = ctx.active_tz(self.tzinfo)
        if ctx.use_numpy:
            np_array = driver_ctypes.numpy_conv.read_numpy_array(source, "<u4", num_rows).astype(self.np_type)
            if ctx.as_pandas and active_tz:
                return options.pd.DatetimeIndex(np_array, tz="UTC").tz_convert(active_tz)
            return np_array
        return data_conv.read_datetime_col(source, num_rows, active_tz)

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        first = first_value(column, self.nullable)
        if isinstance(first, int) or self.write_format(ctx) == "int":
            if self.nullable:
                column = [x if x else 0 for x in column]
        elif options.np is not None and isinstance(first, options.np.datetime64):
            if self.nullable:
                column = [0 if x is None else _numpy_datetime64_to_ticks(x, 1, ctx.column_name) for x in column]
            else:
                column = [_numpy_datetime64_to_ticks(x, 1, ctx.column_name) for x in column]
        elif common.get_setting("naive_datetime_insert") == "server":
            active_tz = self.tzinfo or ctx.server_tz
            if self.nullable:
                column = [int(_localized_timestamp(x, active_tz)) if x else 0 for x in column]
            else:
                column = [int(_localized_timestamp(x, active_tz)) for x in column]
        else:
            if self.nullable:
                column = [int(_local_timestamp(x)) if x else 0 for x in column]
            else:
                column = [int(_local_timestamp(x)) for x in column]
        write_array(self._array_type, column, dest, ctx.column_name)


class DateTime64(DateTimeBase):
    __slots__ = "scale", "prec", "unit"
    byte_size = 8
    _type_args = _TypeArgs(1, 2, integer_bounds=((0, 0, 9),))

    def __init__(self, type_def: TypeDef):
        super().__init__(type_def)
        self._name_suffix = type_def.arg_str
        self.scale = type_def.values[0]
        self.prec = 10**self.scale
        self.unit = np_date_types.get(self.scale)
        if len(type_def.values) > 1:
            tz_name = type_def.values[1][1:-1]
            try:
                self.tzinfo = tzutil.resolve_zone(tz_name)
            except zoneinfo.ZoneInfoNotFoundError as ex:
                raise ProgrammingError(f"Column timezone {tz_name} is not recognized; {tzutil.TZDATA_HINT}") from ex
        else:
            self.tzinfo = None

    @property
    def pandas_dtype(self):
        """Sets dtype for pandas datetime objects"""
        return f"datetime64{self.unit}"

    @property
    def np_type(self):
        if self.unit:
            return f"datetime64{self.unit}"
        raise ProgrammingError(
            f"Cannot use {self.name} as a numpy or Pandas datatype. Only milliseconds(3), "
            + "microseconds(6), or nanoseconds(9) are supported for numpy based queries."
        )

    @property
    def nano_divisor(self):
        return 1000000000 // self.prec

    def _read_column_binary(self, source: ByteSource, num_rows: int, ctx: QueryContext, _read_state: Any) -> Sequence:
        if self.read_format(ctx) == "int":
            return source.read_array("q", num_rows)
        active_tz = ctx.active_tz(self.tzinfo)
        if ctx.use_numpy:
            np_array = driver_ctypes.numpy_conv.read_numpy_array(source, self.np_type, num_rows)
            if ctx.as_pandas and active_tz:
                return options.pd.DatetimeIndex(np_array, tz="UTC").tz_convert(active_tz)
            return np_array
        column = source.read_array("q", num_rows)
        if active_tz:
            return self._read_binary_tz(column, active_tz)
        return self._read_binary_naive(column)

    def _read_binary_tz(self, column: Sequence, tz_info: tzinfo):
        if tzutil.is_utc_timezone(tz_info):
            return data_conv.read_datetime64_naive_col(column, self.prec, tz_info)
        return data_conv.read_datetime64_tz_col(column, self.prec, tz_info)

    def _read_binary_naive(self, column: Sequence):
        return data_conv.read_datetime64_naive_col(column, self.prec)

    def _datetime64_ticks(self, value: datetime, active_tz: tzinfo | None = None) -> int:
        timestamp = _localized_timestamp(value, active_tz) if active_tz is not None else _local_timestamp(value)
        if type(value) is not datetime:
            # pandas.Timestamp carries nanoseconds, and its timestamp() rounds to microseconds,
            # which can carry into the next second
            nanos = value.microsecond * 1000 + getattr(value, "nanosecond", 0)
            seconds = round(timestamp - nanos / 1000000000)
            return ((seconds * 1000000000 + nanos) * self.prec) // 1000000000
        seconds = floor(timestamp)
        return ((seconds * 1000000 + value.microsecond) * self.prec) // 1000000

    def _write_column_binary(self, column: Sequence | MutableSequence, dest: bytearray, ctx: InsertContext):
        first = first_value(column, self.nullable)
        if isinstance(first, int) or self.write_format(ctx) == "int":
            if self.nullable:
                column = [x if x else 0 for x in column]
        elif options.np is not None and isinstance(first, options.np.datetime64):
            if self.nullable:
                column = [0 if x is None else _numpy_datetime64_to_ticks(x, self.prec, ctx.column_name) for x in column]
            else:
                column = [_numpy_datetime64_to_ticks(x, self.prec, ctx.column_name) for x in column]
        else:
            server_mode = common.get_setting("naive_datetime_insert") == "server"
            active_tz = (self.tzinfo or ctx.server_tz) if server_mode else None
            if isinstance(first, str):
                original_column = column
                column = []

                for x in original_column:
                    if not x and self.nullable:
                        v = 0
                    else:
                        dt = datetime.fromisoformat(x)
                        v = self._datetime64_ticks(dt, active_tz)

                    column.append(v)
            elif self.nullable:
                column = [self._datetime64_ticks(x, active_tz) if x else 0 for x in column]
            else:
                column = [self._datetime64_ticks(x, active_tz) for x in column]
        write_array("q", column, dest, ctx.column_name)


class _HMSParts(NamedTuple):
    """Internal structure for parsed HMS time components."""

    hours: int
    minutes: int
    seconds: int
    frac: str | None
    is_negative: bool


class TimeBase(ClickHouseType, registered=False):
    """
    Abstract base for ClickHouse Time and Time64 types.

    Subclasses must define:
      - _array_type: Array type specifier (e.g. 'i' or 'q')
      - byte_size: Size in bytes for binary representation
      - np_type: NumPy array type (e.g. 'timedelta64[s]' or 'timedelta64[ns]')

    And implement these abstract methods:
      - _string_to_ticks(self, str) -> int
      - _timedelta_to_ticks(self, timedelta) -> int
      - _ticks_to_timedelta(self, int) -> timedelta
      - _ticks_to_string(self, int) -> str
      - max_ticks and min_ticks properties
    """

    _HMS_RE = re.compile(
        r"""^\s*
        (?P<sign>-?)
        (?P<hours>\d+):
        (?P<minutes>\d+):
        (?P<seconds>\d+)
        (?:\.(?P<frac>\d+))?
        \s*$""",
        re.VERBOSE,
    )

    MAX_TIME_SECONDS = 999 * 3600 + 59 * 60 + 59  # 999:59:59
    MIN_TIME_SECONDS = -MAX_TIME_SECONDS  # -999:59:59
    _MICROS_PER_SECOND = 1_000_000
    _NANOS_PER_SECOND = 1_000_000_000
    _SECONDS_PER_DAY = 86_400
    _NUMPY_TIME_UNITS = _NUMPY_TIME_UNITS

    _array_type: str
    byte_size: int
    valid_formats = ("native", "string", "int", "time")
    python_type = timedelta

    def _read_column_binary(
        self,
        source: ByteSource,
        num_rows: int,
        ctx: QueryContext,
        _read_state: Any,
    ) -> Sequence:
        """Read binary column data and convert to requested format."""
        ticks = source.read_array(self._array_type, num_rows)
        fmt = self.read_format(ctx)

        if ctx.use_numpy:
            return options.np.array([self._ticks_to_np_timedelta(t) for t in ticks], dtype=self.np_type)

        if fmt == "int":
            return ticks

        if fmt == "string":
            return [self._ticks_to_string(t) for t in ticks]

        if fmt == "time":
            return [self._ticks_to_time(t) for t in ticks]

        return [self._ticks_to_timedelta(t) for t in ticks]

    def _write_column_binary(
        self,
        column: Sequence,
        dest: bytearray,
        ctx: InsertContext,
    ):
        """Write column data in binary format."""
        ticks = self._to_ticks_array(column)
        write_array(self._array_type, ticks, dest, ctx.column_name)

    def _parse_core(self, time_str: str) -> _HMSParts:
        """Parse an hhh:mm:ss[.fff] time literal."""
        match = self._HMS_RE.match(time_str)
        if not match:
            raise ValueError(f"Invalid time literal {time_str}")

        hours = int(match["hours"])
        minutes = int(match["minutes"])
        seconds = int(match["seconds"])

        if hours > 999:
            raise ValueError(f"Hours out of range; cannot exceed 999: got {hours} in '{time_str}'")
        if not 0 <= minutes < 60:
            raise ValueError(f"Minutes out of range; must be 0-59: got {minutes} in '{time_str}'")
        if not 0 <= seconds < 60:
            raise ValueError(f"Seconds out of range; must be 0-59: got {seconds} in '{time_str}'")

        return _HMSParts(
            hours=hours,
            minutes=minutes,
            seconds=seconds,
            frac=match["frac"],
            is_negative=bool(match["sign"]),
        )

    def _to_ticks_array(self, column: Sequence) -> Sequence[int]:
        """Convert column data to internal tick representation."""
        first = first_value(column, self.nullable)
        expected_type = type(first) if first is not None else None

        if expected_type is None:
            if self.nullable:
                return [0] * len(column)
            return []

        converter_map: dict[type, Callable[..., int]] = {
            timedelta: self._timedelta_to_ticks,
            time: self._time_to_ticks,
            float: self._numerical_to_ticks,
            int: self._numerical_to_ticks,
            str: self._string_to_ticks,
        }
        if options.np is not None:
            converter_map[options.np.timedelta64] = self._timedelta_to_ticks
            converter_map[options.np.int64] = self._numerical_to_ticks
        converter = converter_map.get(expected_type, None)
        if converter is None:
            # Subclasses such as pandas Timedelta miss the exact type lookup
            for base, base_converter in converter_map.items():
                if isinstance(first, base):
                    converter = base_converter
                    break

        if converter is None:
            raise TypeError(
                f"Unsupported column type '{expected_type.__name__}' for {self.__class__.__name__}. "
                "Expected 'int', 'str', 'time', or 'timedelta'."
            )

        if self.nullable:
            return [converter(x) if x is not None else 0 for x in column]

        return [converter(x) for x in column]

    def _validate_standard_range(self, ticks: int, original: Any) -> None:
        """Validate that ticks is within valid ClickHouse range."""
        if not self.min_ticks <= ticks <= self.max_ticks:
            raise ValueError(f"{original} out of range for {self.__class__.__name__}")

    def _validate_time_obj_range(self, ticks: int) -> None:
        """Ensure ticks can form a valid datetime.time object."""
        if not self.min_time_ticks <= ticks <= self.max_time_ticks:
            raise ValueError(f"Ticks value {ticks} is outside valid range for datetime.time object.")

    def _numerical_to_ticks(self, value: int | float | numpy.int64) -> int:
        """Convert numerical value to ticks, with range validation."""
        value = int(value)
        self._validate_standard_range(value, value)
        return value

    @classmethod
    def _numpy_timedelta_to_ticks(cls, td: numpy.timedelta64, precision: int) -> int:
        """Rescale a NumPy duration with exact integer math and no intermediate overflow."""
        unit, multiplier = options.np.datetime_data(td.dtype)
        try:
            numerator, denominator = cls._NUMPY_TIME_UNITS[unit]
        except KeyError as ex:
            raise ValueError(f"Unsupported NumPy timedelta64 unit {unit!r}; only fixed-duration time units are supported") from ex
        raw = int(td.astype("int64"))
        scaled = raw * int(multiplier) * numerator * precision
        ticks = abs(scaled) // denominator
        return -ticks if scaled < 0 else ticks

    @staticmethod
    def _normalize_timedelta_value(value: Any) -> Any:
        if options.np is not None and isinstance(value, options.np.timedelta64):
            return None if options.np.isnat(value) else value
        if options.pd is not None:
            if value is options.pd.NaT:
                return None
            if isinstance(value, options.pd.Timedelta):
                return value.to_timedelta64()
        return value

    def write_column_data(self, column: Sequence, dest: bytearray, ctx: InsertContext):
        if self.nullable:
            # Treat NumPy/pandas NaT like None before the base implementation
            # writes the Native null map. This also composes inside Array and
            # LowCardinality because their writers delegate back here. A python
            # timedelta sample can still precede NaT values, so it triggers the
            # same pass.
            sample = first_value(column, True)
            is_timedelta = isinstance(sample, timedelta)
            is_numpy_time = options.np is not None and isinstance(sample, options.np.timedelta64)
            is_pandas_nat = options.pd is not None and sample is options.pd.NaT
            if is_timedelta or is_numpy_time or is_pandas_nat:
                column = [self._normalize_timedelta_value(value) for value in column]
        super().write_column_data(column, dest, ctx)

    def _active_null(self, ctx: QueryContext):
        """Return appropriate null value based on context."""
        fmt = self.read_format(ctx)
        if ctx.use_extended_dtypes:
            return options.pd.NA if fmt == "int" else options.pd.NaT
        if ctx.use_none:
            return None
        if fmt == "int":
            return 0
        if fmt == "string":
            return "00:00:00"
        if ctx.use_numpy:
            return options.np.timedelta64("NaT")

        return timedelta(0)

    @property
    def pandas_dtype(self):
        """Sets dtype for pandas timedelta objects"""
        return "timedelta64[s]"

    def _finalize_column(self, column: Sequence, ctx: QueryContext) -> Sequence:
        """Finalize column data based on context requirements."""
        if ctx.use_extended_dtypes:
            if isinstance(column, options.np.ndarray) and options.np.issubdtype(column.dtype, options.np.timedelta64):
                return column.astype(self.pandas_dtype)

            if isinstance(column, options.pd.TimedeltaIndex):
                return column.astype(self.pandas_dtype)

            if self.nullable:
                return options.np.array([None if options.pd.isna(s) else s for s in column]).astype(self.pandas_dtype)
        return column

    def _build_lc_column(self, index: Sequence, keys: array.array, ctx: QueryContext):
        """Build low-cardinality column from index and keys."""
        if ctx.use_numpy:
            return options.np.array([index[k] for k in keys], dtype=self.np_type)

        return super()._build_lc_column(index, keys, ctx)

    @abstractmethod
    def _string_to_ticks(self, time_str: str) -> int:
        """Parse a string into integer ticks."""
        raise NotImplementedError

    @abstractmethod
    def _timedelta_to_ticks(self, td: timedelta | numpy.timedelta64) -> int:
        """Convert a timedelta into integer ticks."""
        raise NotImplementedError

    @abstractmethod
    def _ticks_to_time(self, ticks: int) -> time:
        """Convert integer ticks into a time."""
        raise NotImplementedError

    @abstractmethod
    def _time_to_ticks(self, t: time) -> int:
        """Convert a time into integer ticks."""
        raise NotImplementedError

    @abstractmethod
    def _ticks_to_timedelta(self, ticks: int) -> timedelta:
        """Convert integer ticks into a timedelta."""
        raise NotImplementedError

    @abstractmethod
    def _ticks_to_np_timedelta(self, ticks: int) -> timedelta | numpy.timedelta64:
        """Convert integer ticks into an np.timedelta."""
        raise NotImplementedError

    @abstractmethod
    def _ticks_to_string(self, ticks: int) -> str:
        """Format integer ticks as a string."""
        raise NotImplementedError

    @property
    def min_time_ticks(self) -> int:
        """Minimum tick value representable by datetime.time type."""
        return 0

    @property
    @abstractmethod
    def max_time_ticks(self) -> int:
        """Maximum tick value representable by datetime.time type."""
        raise NotImplementedError

    @property
    @abstractmethod
    def max_ticks(self) -> int:
        """Maximum tick value representable by this type."""
        raise NotImplementedError

    @property
    @abstractmethod
    def min_ticks(self) -> int:
        """Minimum tick value representable by this type."""
        raise NotImplementedError


class Time(TimeBase):
    """ClickHouse Time type with second precision."""

    _array_type = "i"
    byte_size = 4
    np_type = "timedelta64[s]"

    @classmethod
    def build(cls: type[Time], type_def: TypeDef):
        # Like the server, read Time(P) as Time64(P) when P > 0, and Time(0) as Time
        if type_def.values and isinstance(type_def.values[0], int):
            if type_def.values[0] > 0:
                return Time64(type_def)
            type_def = TypeDef(type_def.wrappers, type_def.keys, type_def.values[1:])
        return cls(type_def)

    @property
    def max_ticks(self) -> int:
        return self.MAX_TIME_SECONDS

    @property
    def min_ticks(self) -> int:
        return self.MIN_TIME_SECONDS

    @property
    def max_time_ticks(self) -> int:
        return self._SECONDS_PER_DAY - 1

    def _string_to_ticks(self, time_str: str) -> int:
        """Parse string format 'HHH:MM:SS[.fff]' to ticks (seconds), flooring fractional seconds."""
        parts = self._parse_core(time_str)
        ticks = parts.hours * 3600 + parts.minutes * 60 + parts.seconds

        if parts.is_negative:
            ticks = -ticks
        self._validate_standard_range(ticks, time_str)

        return ticks

    def _ticks_to_string(self, ticks: int) -> str:
        """Format ticks (seconds) as 'HHH:MM:SS' string."""
        sign = "-" if ticks < 0 else ""
        t = abs(ticks)
        h, rem = divmod(t, 3600)
        m, s = divmod(rem, 60)

        return f"{sign}{h:03d}:{m:02d}:{s:02d}"

    def _timedelta_to_ticks(self, td: timedelta | numpy.timedelta64) -> int:
        """Convert timedelta to ticks (seconds), truncating fractional seconds toward zero."""
        if isinstance(td, timedelta):
            total = int(td.total_seconds())
        else:
            total = self._numpy_timedelta_to_ticks(td, 1)
        self._validate_standard_range(total, td)

        return total

    def _ticks_to_timedelta(self, ticks: int) -> timedelta:
        """Convert ticks (seconds) to timedelta."""
        return timedelta(seconds=ticks)

    def _ticks_to_np_timedelta(self, ticks: int) -> timedelta:
        """Convert ticks (seconds) to np.timedelta."""
        return options.np.timedelta64(ticks, "s")

    def _time_to_ticks(self, t: time) -> int:
        """Converts time to ticks (seconds), flooring fraction seconds."""
        return t.hour * 3600 + t.minute * 60 + t.second

    def _ticks_to_time(self, ticks: int) -> time:
        """Converts ticks (seconds) to time."""
        self._validate_time_obj_range(ticks)
        h, rem = divmod(ticks, 3600)
        m, s = divmod(rem, 60)

        return time(hour=h, minute=m, second=s)


class Time64(TimeBase):
    """ClickHouse Time64 type with configurable sub-second precision."""

    __slots__ = ("scale", "precision", "unit")
    _array_type = "q"
    byte_size = 8
    scale: int
    precision: int
    unit: str | None
    _type_args = _TypeArgs(1, 1, integer_bounds=((0, 0, 9),))

    def __init__(self, type_def):
        super().__init__(type_def)
        self._name_suffix = type_def.arg_str
        scale = type_def.values[0]
        if not isinstance(scale, int) or scale < 0 or scale > 9:
            raise ProgrammingError(f"Unsupported Time64 scale {scale}; expected a value from 0 through 9.")
        self.scale = scale
        self.precision = 10**scale
        self.unit = np_date_types.get(scale)

    @property
    def pandas_dtype(self):
        """Sets dtype for pandas timedelta objects"""
        return self.np_type

    @property
    def max_time_ticks(self) -> int:
        return self._SECONDS_PER_DAY * self.precision - 1

    @property
    def np_type(self):
        if self.unit:
            return f"timedelta64{self.unit}"
        raise ProgrammingError(
            f"Cannot use {self.name} as a numpy or Pandas datatype. Only seconds(0), milliseconds(3), "
            "microseconds(6), or nanoseconds(9) are supported for numpy based queries."
        )

    @property
    def max_ticks(self) -> int:
        return self.MAX_TIME_SECONDS * self.precision + (self.precision - 1)

    @property
    def min_ticks(self) -> int:
        return -self.max_ticks

    def _string_to_ticks(self, time_str: str) -> int:
        """Parse string format 'HHH:MM:SS[.fff]' to ticks with sub-second precision."""
        parts = self._parse_core(time_str)
        frac_ticks = int((parts.frac or "").ljust(self.scale, "0")[: self.scale]) if self.scale else 0
        ticks = (parts.hours * 3600 + parts.minutes * 60 + parts.seconds) * self.precision + frac_ticks
        if parts.is_negative:
            ticks = -ticks
        self._validate_standard_range(ticks, time_str)

        return ticks

    def _ticks_to_string(self, ticks: int) -> str:
        """Format ticks as 'HHH:MM:SS[.fff]' string with sub-second precision."""
        sign = "-" if ticks < 0 else ""
        t = abs(ticks)
        sec_part, frac_part = divmod(t, self.precision)
        h, rem = divmod(sec_part, 3600)
        m, s = divmod(rem, 60)
        frac_str = f".{frac_part:0{self.scale}d}" if self.scale else ""

        return f"{sign}{h:03d}:{m:02d}:{s:02d}{frac_str}"

    def _timedelta_to_ticks(self, td: timedelta | numpy.timedelta64) -> int:
        """Convert timedelta to ticks with sub-second precision."""
        if isinstance(td, timedelta):
            total_us = (td.days * self._SECONDS_PER_DAY + td.seconds) * self._MICROS_PER_SECOND + td.microseconds
            scaled = total_us * self.precision
            ticks = abs(scaled) // self._MICROS_PER_SECOND
            if scaled < 0:
                ticks = -ticks
        else:
            ticks = self._numpy_timedelta_to_ticks(td, self.precision)
        self._validate_standard_range(ticks, td)

        return ticks

    def _ticks_to_timedelta(self, ticks: int) -> timedelta:
        """Convert ticks to timedelta with microsecond precision."""
        neg = ticks < 0
        t = abs(ticks)
        sec_part = t // self.precision
        frac_part = t - sec_part * self.precision
        micros = (frac_part * self._MICROS_PER_SECOND) // self.precision
        td = timedelta(seconds=sec_part, microseconds=micros)

        return -td if neg else td

    def _ticks_to_np_timedelta(self, ticks: int) -> numpy.timedelta64:
        """Convert ticks to numpy timedelta64 with nanosecond precision."""
        res_map = {0: "s", 3: "ms", 6: "us", 9: "ns"}
        unit = res_map.get(self.scale)
        if unit is None:
            raise ProgrammingError(f"Cannot use {self.name} as a numpy or Pandas datatype. Only scales 0, 3, 6, and 9 are supported.")

        return options.np.timedelta64(ticks, unit)

    def _time_to_ticks(self, t: time) -> int:
        """Convert time to ticks with sub-second precision."""
        total_us = (t.hour * 3600 + t.minute * 60 + t.second) * self._MICROS_PER_SECOND + t.microsecond
        ticks = (total_us * self.precision) // self._MICROS_PER_SECOND
        self._validate_time_obj_range(ticks)

        return ticks

    def _ticks_to_time(self, ticks: int) -> time:
        """Convert ticks to time with microsecond precision."""
        self._validate_time_obj_range(ticks)
        sec_part, frac_part = divmod(ticks, self.precision)
        h, rem = divmod(sec_part, 3600)
        m, s = divmod(rem, 60)
        micros = (frac_part * self._MICROS_PER_SECOND) // self.precision

        return time(hour=h, minute=m, second=s, microsecond=micros)
