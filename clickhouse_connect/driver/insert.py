import logging
from collections.abc import Generator, Iterable, Sequence
from datetime import timedelta, timezone, tzinfo
from math import log
from typing import TYPE_CHECKING, Any, NamedTuple

from clickhouse_connect.driver import options
from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.context import BaseQueryContext
from clickhouse_connect.driver.ctypes import data_conv
from clickhouse_connect.driver.exceptions import DataError, ProgrammingError

if TYPE_CHECKING:
    from numpy import datetime64, int64
    from numpy.typing import NDArray

    from clickhouse_connect.datatypes.base import ClickHouseType

logger = logging.getLogger(__name__)
DEFAULT_BLOCK_BYTES = 1 << 21  # Try to generate blocks between 1MB and 2MB in raw size


class InsertBlock(NamedTuple):
    prefix: bytes
    column_count: int
    row_count: int
    column_names: Iterable[str]
    column_types: Iterable["ClickHouseType"]
    column_data: Iterable[Sequence[Any]]


class InsertContext(BaseQueryContext):
    """
    Reusable Argument/parameter object for inserts.
    """

    _fresh_insert_schema = False

    def __init__(
        self,
        table: str,
        column_names: Sequence[str],
        column_types: Sequence["ClickHouseType"],
        data: Any = None,
        column_oriented: bool | None = None,
        settings: dict[str, Any] | None = None,
        compression: str | bool | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        block_size: int | None = None,
        transport_settings: dict[str, str] | None = None,
        server_tz: tzinfo = timezone.utc,
    ):
        super().__init__(settings, query_formats, column_formats, transport_settings=transport_settings)
        self.table = table
        self.column_names = column_names
        self.column_types = column_types
        self.column_oriented = False if column_oriented is None else column_oriented
        self.compression = compression
        self.protocol_revision = 0
        self.server_tz = server_tz
        self.req_block_size = block_size
        self.block_row_count = DEFAULT_BLOCK_BYTES
        self.data = data
        self.insert_exception: Exception | None = None

    @property
    def empty(self) -> bool:
        return self._data is None

    @property
    def data(self):
        return self._raw_data

    @data.setter
    def data(self, data: Any):
        self._raw_data = data
        self.current_block = 0
        self.current_row = 0
        self.row_count = 0
        self.column_count = 0
        self._data = None
        if data is None or len(data) == 0:
            return
        if options.pd and isinstance(data, options.pd.DataFrame):
            data = self._convert_pandas(data)
            self.column_oriented = True
        if options.np and isinstance(data, options.np.ndarray):
            data = self._convert_numpy(data)
        if self.column_oriented:
            self._next_block_data = self._column_block_data
            self._block_columns = data  # [SliceView(column) for column in data]
            self._block_rows = None
            self.column_count = len(data)
            self.row_count = len(data[0])
        else:
            self._next_block_data = self._row_block_data
            self._block_rows = data
            self._block_columns = None
            self.row_count = len(data)
            self.column_count = len(data[0])
        if self.row_count and self.column_count:
            if self.column_count != len(self.column_names):
                raise ProgrammingError("Insert data column count does not match column names")
            self._data = data
            self.block_row_count = self._calc_block_size()

    def _calc_block_size(self) -> int:
        assert self._data is not None
        if self.req_block_size:
            return self.req_block_size
        row_size = 0
        sample_size = min((log(self.row_count) + 1) * 2, 64)
        sample_freq = max(1, int(self.row_count / sample_size))
        for i, d_type in enumerate(self.column_types):
            if d_type.byte_size:
                row_size += d_type.byte_size
                continue
            if self.column_oriented:
                col_data = self._data[i]
                if sample_freq == 1:
                    d_size = d_type.data_size(col_data)
                else:
                    sample = [col_data[j] for j in range(0, self.row_count, sample_freq)]
                    d_size = d_type.data_size(sample)
            else:
                data = self._data
                sample = [data[j][i] for j in range(0, self.row_count, sample_freq)]
                d_size = d_type.data_size(sample)
            row_size += d_size
        shift_size = 21 - int(log(row_size, 2))
        return 1 if shift_size < 0 else 1 << (21 - int(log(row_size, 2)))

    def next_block(self) -> Generator[InsertBlock, None, None]:
        while True:
            block_end = min(self.current_row + self.block_row_count, self.row_count)
            row_count = block_end - self.current_row
            if row_count <= 0:
                return
            if self.current_block == 0 and not self.protocol_revision:
                cols = f" ({', '.join([quote_identifier(x) for x in self.column_names])})"
                prefix = f"INSERT INTO {self.table}{cols} FORMAT Native\n".encode()
            else:
                prefix = b""
            self.current_block += 1
            data = self._next_block_data(self.current_row, block_end)
            yield InsertBlock(prefix, self.column_count, row_count, self.column_names, self.column_types, data)
            self.current_row = block_end

    def _column_block_data(self, block_start, block_end):
        if block_start == 0 and self.row_count <= block_end:
            return self._block_columns  # Optimization if we don't need to break up the block
        return [col[block_start:block_end] for col in self._block_columns]

    def _row_block_data(self, block_start, block_end):
        return data_conv.pivot(self._block_rows, block_start, block_end)

    def _convert_pandas(self, df):
        from clickhouse_connect.datatypes.special import SimpleAggregateFunction

        data = []
        for df_col_name, col_name, ch_type in zip(df.columns, self.column_names, self.column_types):
            if isinstance(ch_type, SimpleAggregateFunction) and not ch_type.wrappers:
                element_type = ch_type.element_type
                while isinstance(element_type, SimpleAggregateFunction) and not element_type.wrappers:
                    element_type = element_type.element_type
                if element_type.nullable:
                    ch_type = element_type
            df_col = df[df_col_name]
            d_type_kind = df_col.dtype.kind
            if ch_type.base_type == "UUID" and not ch_type.nullable:
                data.append(df_col.to_numpy(dtype=object, na_value=None))
                continue
            if ch_type.base_type in ("Enum8", "Enum16") and (d_type_kind in ("f", "O") or df_col.hasnans):
                # Only dtypes that can hold missing values need the per-row NA and float-code handling.
                enum_values = []
                for row, value in enumerate(df_col):
                    if options.pd.isna(value):
                        enum_values.append(None if ch_type.nullable else 0)
                    elif isinstance(value, (float, options.np.floating)):
                        if not options.np.isfinite(value):
                            raise DataError(
                                f"Column {col_name!r} row {row} has non-finite enum code {value!r}; "
                                "use a valid enum label or finite integral code"
                            )
                        if not float(value).is_integer():
                            raise DataError(
                                f"Column {col_name!r} row {row} has enum code {value!r} that would lose fractional data; "
                                "use a valid enum label or integral code"
                            )
                        enum_values.append(int(value))
                    else:
                        enum_values.append(value)
                data.append(enum_values)
                continue
            try:
                np_type = ch_type.np_type
            except ProgrammingError:
                if ch_type.python_type is not timedelta:
                    raise
                # Time64 scales with no NumPy equivalent insert through the object path
                np_type = "O"
            if ch_type.python_type is int:
                if not ch_type.nullable and ch_type.byte_size <= 8 and d_type_kind in ("f", "i", "u") and df_col.hasnans:
                    df_col = df_col.fillna(0)
                elif (
                    not ch_type.nullable
                    and ch_type.byte_size <= 8
                    and d_type_kind == "O"
                    and isinstance(df_col.iloc[0], float)
                    and df_col.hasnans
                ):
                    data.append([0.0 if value is None or value != value else value for value in df_col])
                    continue
                if d_type_kind == "f":
                    df_col = df_col.round().astype(ch_type.base_type)
                elif d_type_kind in ("i", "u") and not df_col.hasnans:
                    data.append(df_col.to_list())
                    continue
            elif d_type_kind == "m" and df_col.hasnans and ch_type.nullable:
                # to_numpy na_value does not replace NaT in timedelta64 columns
                nat_mask = options.pd.isnull(df_col).to_numpy()
                obj_col = df_col.to_numpy(dtype=object)
                data.append([None if nat_mask[i] else obj_col[i] for i in range(len(obj_col))])
                continue
            elif "datetime" in np_type and (options.pd_time_test(df_col) or "datetime64" in str(df_col.dtype)):
                src_dtype = df_col.dtype
                # keep the source unit (also for tz-aware and Arrow columns) so the range check sees the original ticks
                src_unit = getattr(src_dtype, "unit", None) or getattr(getattr(src_dtype, "pyarrow_dtype", None), "unit", None)
                if isinstance(src_dtype, options.np.dtype) and src_dtype.kind == "M":
                    np_col = _cast_datetime64(df_col.to_numpy(), np_type, col_name)
                elif src_unit:
                    np_col = _cast_datetime64(df_col.to_numpy(dtype=f"datetime64[{src_unit}]"), np_type, col_name)
                else:
                    np_col = df_col.to_numpy(dtype=np_type)
                int_col = np_col.astype("int64")
                if df_col.hasnans:
                    nat_mask = options.pd.isnull(df_col).to_numpy()
                    int_list = int_col.tolist()
                    data.append([None if nat_mask[i] else int_list[i] for i in range(len(int_list))])
                else:
                    data.append(int_col.tolist())
                self.column_formats[col_name] = "int"
                continue
            if ch_type.nullable:
                if d_type_kind == "O" or np_type == "O":
                    data.append(df_col.to_numpy(dtype=object, na_value=None))
                    continue
                if "Float" in ch_type.base_type:
                    data.append([None if options.pd.isnull(x) else x for x in df_col])
                    continue
                df_col = df_col.replace({options.np.nan: None})
            if np_type == "O":
                data.append(df_col.to_numpy(dtype=object, na_value=None))
            else:
                data.append(df_col.to_numpy(copy=False))
        return data

    def _convert_numpy(self, np_array):
        if np_array.dtype.names is None:
            if "date" in str(np_array.dtype) and np_array.size:
                columns = np_array if self.column_oriented else np_array.swapaxes(0, 1)
                if len(columns) != len(self.column_names):
                    raise ProgrammingError("Insert data column count does not match column names")
                ticks = options.np.stack(
                    [
                        self._np_datetime_ticks(col, col_name, col_type)
                        for col, col_name, col_type in zip(columns, self.column_names, self.column_types)
                    ],
                    axis=0 if self.column_oriented else 1,
                )
                return ticks.tolist()
            for col_type in self.column_types:
                if col_type.byte_size == 0 or col_type.byte_size > np_array.dtype.itemsize:
                    return np_array.tolist()
            return np_array

        if set(self.column_names).issubset(set(np_array.dtype.names)):
            data = [np_array[col_name] for col_name in self.column_names]
        else:
            # Column names don't match, so we have to assume they are in order
            data = [np_array[col_name] for col_name in np_array.dtype.names]
        for ix, (col_name, col_type) in enumerate(zip(self.column_names, self.column_types)):
            d_type = data[ix].dtype
            if "date" in str(d_type) and "date" in col_type.np_type:
                data[ix] = self._np_datetime_ticks(data[ix], col_name, col_type).tolist()
            elif col_type.byte_size == 0 or col_type.byte_size > d_type.itemsize:
                data[ix] = data[ix].tolist()
        self.column_oriented = True
        return data

    def _np_datetime_ticks(self, column: "NDArray[datetime64]", col_name: str, col_type: "ClickHouseType") -> "NDArray[int64]":
        if "date" in col_type.np_type:
            self.column_formats[col_name] = "int"
            column = _cast_datetime64(column, col_type.np_type, col_name)
        return column.view("int64")

    def data_error(self, error_message: str) -> DataError:
        return DataError(f"Failed to write column '{self.column_name}': {error_message}")


def _cast_datetime64(column, np_type: str, col_name: str):
    """Cast a datetime64 array to np_type, raising DataError if a value does not fit.

    NumPy before 2.5 wraps the int64 ticks when it casts to a finer unit, so a value
    outside the target range would be stored as a different time with no error.
    """
    np = options.np
    dst_dtype = np.dtype(np_type)
    if column.dtype.kind == "M" and column.dtype != dst_dtype and np.can_cast(column.dtype, dst_dtype, "safe"):
        # The largest target value expressed in the source dtype (unit and multiplier), rounded toward zero.
        # The range is symmetric because the smallest int64 is NaT.
        limit = np.array(2**63 - 1, dtype="int64").view(dst_dtype).astype(column.dtype).astype("int64")
        ticks = column.astype("int64")
        wrapped = ((ticks > limit) | (ticks < -limit)) & ~np.isnat(column)
        if wrapped.any():
            bad = column[wrapped].flat[0]
            raise DataError(f"Column '{col_name}': datetime value {bad} is out of range for {np_type}")
    try:
        return column.astype(np_type, copy=False)
    except OverflowError as ex:
        raise DataError(f"Column '{col_name}': datetime value out of range for {np_type}") from ex
