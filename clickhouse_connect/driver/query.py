import logging
import re
from collections.abc import Generator, Sequence
from datetime import timezone, tzinfo
from io import IOBase
from typing import TYPE_CHECKING, Any, BinaryIO, Literal
from zoneinfo import ZoneInfoNotFoundError

from clickhouse_connect.driver import tzutil
from clickhouse_connect.driver.binding import (
    _binding_has_binary_values,
    _binding_keeps_query_structure,
    _needs_trailing_semicolon_lexer,
    _query_is_insert,
    _sql_opaque_regions,
    _sql_opaque_start_re,
    _strip_trailing_semicolons,
    bind_query,
)
from clickhouse_connect.driver.common import ShowClickHouseErrors, StreamContext, _close_async, dict_copy, empty_gen, get_rename_method
from clickhouse_connect.driver.context import BaseQueryContext
from clickhouse_connect.driver.ctypes import sql_scan as _c_sqlscan
from clickhouse_connect.driver.exceptions import ProgrammingError, StreamClosedError, StreamFailureError
from clickhouse_connect.driver.external import ExternalData
from clickhouse_connect.driver.options import check_arrow
from clickhouse_connect.driver.types import Closable, Matrix

if TYPE_CHECKING:
    from clickhouse_connect.datatypes.base import ClickHouseType

logger = logging.getLogger(__name__)

TzMode = Literal["naive_utc", "aware", "schema"]
TzSource = Literal["auto", "server", "local"]

_VALID_TZ_MODES = {"naive_utc", "aware", "schema"}

_VALID_TZ_SOURCES = {"auto", "server", "local"}


commands = "CREATE|ALTER|SYSTEM|GRANT|REVOKE|CHECK|DETACH|ATTACH|DROP|DELETE|KILL|OPTIMIZE|SET|RENAME|TRUNCATE|USE|UPDATE"

limit_re = re.compile(r"\s+LIMIT($|\s)", re.IGNORECASE)
select_re = re.compile(r"(^|\s)SELECT\s", re.IGNORECASE)
leading_select_re = re.compile(r"^\s*SELECT(?:\s|$)", re.IGNORECASE)
insert_re = re.compile(r"(^|\s)INSERT\s*INTO", re.IGNORECASE)
command_re = re.compile(r"(^\s*)(" + commands + r")\s", re.IGNORECASE)
bare_row_policy_show_re = re.compile(r"^\s*SHOW\s+(ROW\s+)?POLICIES\s*(?:;\s*)*$", re.IGNORECASE)
comment_re = re.compile(r"(\".*?\"|\'.*?\')|(/\*.*?\*/|(--)[^\n]*$)", re.MULTILINE | re.DOTALL)  # compatibility export

# Mirrored in clickhouse_connect/driverc/sqlscan.pyx.
_SQL_COMMENT_MARKERS = ("--", "/*", "//", "# ", "#!")
_SQL_COMMENT_START_CHARS = "-/#"


class QueryContext(BaseQueryContext):
    """
    Argument/parameter object for queries.  This context is used to set thread/query specific formats
    """

    bind_params: dict[str, str]
    uncommented_query: str

    def __init__(
        self,
        query: str | bytes = "",
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        server_tz: tzinfo = timezone.utc,
        use_none: bool | None = None,
        column_oriented: bool | None = None,
        use_numpy: bool | None = None,
        max_str_len: int | None = 0,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        use_extended_dtypes: bool | None = None,
        as_pandas: bool = False,
        streaming: bool = False,
        apply_server_tz: bool = False,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        rename_response_column: str | None = None,
        tz_mode: TzMode | None = None,
    ):
        """
        Initializes various configuration settings for the query context

        :param query:  Query string with Python style format value replacements
        :param parameters: Optional dictionary of substitution values
        :param settings: Optional ClickHouse settings for the query
        :param query_formats: Optional dictionary of query formats with the key of a ClickHouse type name
          (with * wildcards) and a value of valid query formats for those types.
          The value 'encoding' can be sent to change the expected encoding for this query, with a value of
          the desired encoding such as `latin-1`
        :param column_formats: Optional dictionary of column specific formats.  The key is the column name,
          The value is either the format for the data column (such as 'string' for a UUID column) or a
          second level "format" dictionary of a ClickHouse type name and a value of query formats.  This
          secondary dictionary can be used for nested column types such as Tuples or Maps
        :param encoding: Optional string encoding for this query, such as 'latin-1'
        :param column_formats: Optional dictionary
        :param use_none: Use a Python None for ClickHouse NULL values in nullable columns.  Otherwise the default
          value of the column (such as 0 for numbers) will be returned in the result_set
        :param max_str_len: Limit returned ClickHouse String values to this length, which allows a Numpy
          structured array even with ClickHouse variable length String columns.  If 0, Numpy arrays for
          String columns will always be object arrays
        :param query_tz: Either a string IANA timezone name or a tzinfo object (strings are resolved via zoneinfo).
          Values for any DateTime or DateTime64 column in the query will be converted to Python datetime.datetime
          objects with the selected timezone
        :param column_tzs: A dictionary of column names to tzinfo objects (or strings that will be converted to
          tzinfo objects).  The timezone will be applied to datetime objects returned in the query
        :param tz_mode: Controls timezone-aware behavior for UTC DateTime columns. "naive_utc" (default) returns
          naive UTC timestamps. "aware" forces timezone-aware UTC datetimes. "schema" returns datetimes that
          match the server's column definition which means timezone-aware when the column schema defines a timezone
          (e.g. DateTime('UTC')) and naive for bare DateTime columns.
        """
        super().__init__(
            settings,
            query_formats,
            column_formats,
            encoding,
            use_extended_dtypes if use_extended_dtypes is not None else False,
            use_numpy if use_numpy is not None else False,
            transport_settings=transport_settings,
        )
        self.query = query
        self.parameters = parameters or {}
        self.use_none: bool = True if use_none is None else use_none
        self.column_oriented: bool = False if column_oriented is None else column_oriented
        self.use_numpy: bool = use_numpy if use_numpy is not None else False
        self.max_str_len: int = 0 if max_str_len is None else max_str_len
        self.server_tz = server_tz
        self.apply_server_tz = apply_server_tz
        self.external_data = external_data
        self.tz_mode = tz_mode if tz_mode is not None else "naive_utc"
        self._tz_mode_explicit = tz_mode is not None
        if isinstance(query_tz, str):
            try:
                query_tz = tzutil.resolve_zone(query_tz)
            except ZoneInfoNotFoundError as ex:
                raise ProgrammingError(f"query_tz {query_tz} is not recognized; {tzutil.TZDATA_HINT}") from ex
        self.query_tz = query_tz
        if column_tzs is not None:
            resolved_column_tzs: dict[str, str | tzinfo] = {}
            for col_name, col_tz in column_tzs.items():
                if isinstance(col_tz, str):
                    try:
                        resolved_column_tzs[col_name] = tzutil.resolve_zone(col_tz)
                    except ZoneInfoNotFoundError as ex:
                        raise ProgrammingError(f"column_tz {col_tz} is not recognized; {tzutil.TZDATA_HINT}") from ex
                else:
                    resolved_column_tzs[col_name] = col_tz
            column_tzs = resolved_column_tzs
        self.column_tzs = column_tzs
        self.column_tz: str | tzinfo | None = None
        self.response_tz: tzinfo | None = None
        self.block_info = False
        self.protocol_revision = 0
        self._tcp_decode_blocks = False
        # Marks driver-internal metadata queries, which always decode with the Python codec
        self.internal = False
        self.as_pandas = as_pandas
        self.streaming = streaming
        self.show_clickhouse_errors: ShowClickHouseErrors = True
        self._rename_response_column: str | None = rename_response_column
        self.column_renamer = get_rename_method(rename_response_column)
        self._update_query()

    @property
    def tz_mode(self) -> TzMode:
        return self._tz_mode

    @tz_mode.setter
    def tz_mode(self, tz_mode: TzMode) -> None:
        if tz_mode not in _VALID_TZ_MODES:
            raise ProgrammingError(f'tz_mode must be "naive_utc", "aware", or "schema", got "{tz_mode}"')
        self._tz_mode = tz_mode
        self._tz_mode_explicit = True

    @property
    def rename_response_column(self) -> str | None:
        return self._rename_response_column

    @rename_response_column.setter
    def rename_response_column(self, method: str | None):
        self._rename_response_column = method
        self.column_renamer = get_rename_method(method)

    @property
    def is_select(self) -> bool:
        return _matches_outside_quotes(select_re, self.uncommented_query)

    @property
    def has_limit(self) -> bool:
        return _matches_outside_quotes(limit_re, self.uncommented_query)

    @property
    def is_insert(self) -> bool:
        return self._is_insert

    @property
    def is_command(self) -> bool:
        return command_re.search(self.uncommented_query) is not None or bare_row_policy_show_re.search(self.uncommented_query) is not None

    def set_parameters(self, parameters: Sequence | dict[str, Any]):
        self.parameters = parameters
        self._update_query()

    def set_parameter(self, key: str, value: Any):
        if not isinstance(self.parameters, dict):
            self.parameters = {}
        self.parameters[key] = value
        self._update_query()

    def set_response_tz(self, response_tz: tzinfo):
        self.response_tz = response_tz

    def start_column(self, name: str):
        super().start_column(name)
        if self.column_tzs and name in self.column_tzs:
            self.column_tz = self.column_tzs[name]
        else:
            self.column_tz = None

    def active_tz(self, datatype_tz: tzinfo | None):
        if self.tz_mode == "schema":
            return self.column_tz or datatype_tz
        if self.column_tz:
            active_tz = self.column_tz
        elif datatype_tz:
            active_tz = datatype_tz
        elif self.query_tz:
            active_tz = self.query_tz
        elif self.response_tz:
            active_tz = self.response_tz
        elif self.apply_server_tz:
            active_tz = self.server_tz
        else:
            active_tz = tzutil.local_tz
        if tzutil.is_utc_timezone(active_tz) and self.tz_mode == "naive_utc":
            return None
        return active_tz

    def updated_copy(
        self,
        query: str | bytes | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        server_tz: tzinfo | None = None,
        use_none: bool | None = None,
        column_oriented: bool | None = None,
        use_numpy: bool | None = None,
        max_str_len: int | None = None,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        use_extended_dtypes: bool | None = None,
        as_pandas: bool = False,
        streaming: bool = False,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        rename_response_column: str | None = None,
        tz_mode: TzMode | None = None,
    ) -> "QueryContext":
        """
        Creates Query context copy with parameters overridden/updated as appropriate.
        """
        resolved_tz_mode = tz_mode if tz_mode is not None else self.tz_mode
        copy = QueryContext(
            query=query or self.query,
            parameters=(
                dict_copy(self.parameters, parameters if isinstance(parameters, dict) else None)
                if isinstance(self.parameters, dict)
                else (parameters if parameters is not None else self.parameters)
            ),
            settings=dict_copy(self.settings, settings),
            query_formats=dict_copy(self.query_formats, query_formats),
            column_formats=dict_copy(self.column_formats, column_formats),
            encoding=encoding if encoding else self.encoding,
            server_tz=server_tz if server_tz else self.server_tz,
            use_none=self.use_none if use_none is None else use_none,
            column_oriented=self.column_oriented if column_oriented is None else column_oriented,
            use_numpy=self.use_numpy if use_numpy is None else use_numpy,
            max_str_len=self.max_str_len if max_str_len is None else max_str_len,
            query_tz=self.query_tz if query_tz is None else query_tz,
            column_tzs=self.column_tzs if column_tzs is None else column_tzs,
            tz_mode=resolved_tz_mode,
            use_extended_dtypes=self.use_extended_dtypes if use_extended_dtypes is None else use_extended_dtypes,
            as_pandas=as_pandas,
            streaming=streaming,
            apply_server_tz=self.apply_server_tz,
            external_data=self.external_data if external_data is None else external_data,
            transport_settings=self.transport_settings if transport_settings is None else transport_settings,
            rename_response_column=self.rename_response_column if rename_response_column is None else rename_response_column,
        )
        copy._tz_mode_explicit = tz_mode is not None or self._tz_mode_explicit
        copy.internal = self.internal
        return copy

    def _update_query(self):
        query = self.query
        if isinstance(query, str) and not _binding_keeps_query_structure(query, self.parameters):
            query_to_bind = query
            uncommented_template = None
            if _binding_has_binary_values(self.parameters):
                uncommented_template = remove_sql_comments(query)
                # Only a leading-SELECT template is safe to pre-strip. A WITH template can bind
                # into an insert whose inline data must stay untouched.
                if leading_select_re.search(uncommented_template) is not None and _needs_trailing_semicolon_lexer(query):
                    query_to_bind = _strip_trailing_semicolons(query)
            self.final_query, self.bind_params = bind_query(query_to_bind, self.parameters, self.server_tz)
            if isinstance(self.final_query, bytes):
                # Mixed binary and client-side binds cannot be safely classified after binding.
                self.uncommented_query = uncommented_template or remove_sql_comments(query)
                self._is_insert = _query_is_insert(query)
                return

            self.uncommented_query = remove_sql_comments(self.final_query)
            self._is_insert = _query_is_insert(self.final_query)
            if ";" in self.final_query and not self.is_insert:
                if _needs_trailing_semicolon_lexer(self.final_query):
                    self.final_query = _strip_trailing_semicolons(self.final_query)
                else:
                    self.final_query = self.final_query.rstrip(";")
            return

        uncommented_template = remove_sql_comments(query)
        self.uncommented_query = uncommented_template
        is_insert_template = _query_is_insert(query)
        self._is_insert = is_insert_template
        if not is_insert_template and _needs_trailing_semicolon_lexer(query):
            query = _strip_trailing_semicolons(query)
        self.final_query, self.bind_params = bind_query(query, self.parameters, self.server_tz)


class QueryResult(Closable):
    """
    Wrapper class for query return values and metadata
    """

    _interrupt_on_close = False

    def __init__(
        self,
        result_set: Matrix | None = None,
        block_gen: Generator[Matrix, None, None] | None = None,
        column_names: tuple[str, ...] = (),
        column_types: tuple["ClickHouseType", ...] = (),
        column_oriented: bool = False,
        source: Closable | None = None,
        query_id: str | None = None,
        summary: dict[str, Any] | None = None,
    ):
        self._result_rows: Matrix | None = result_set
        self._result_columns: Matrix | None = None
        self._block_gen: Generator[Matrix, None, None] | None = block_gen or empty_gen()
        self._in_context = False
        self._query_id = query_id
        self.column_names = column_names
        self.column_types = column_types
        self.column_oriented = column_oriented
        self.source = source
        self.summary = {} if summary is None else summary

    @property
    def result_set(self) -> Matrix:
        if self.column_oriented:
            return self.result_columns
        return self.result_rows

    @property
    def result_columns(self) -> Matrix:
        if self._result_columns is None:
            # If rows are already materialized and stream is closed, transpose from rows
            # This happens when async client eagerly materializes result_rows
            if self._result_rows is not None and self._block_gen is None:
                if self._result_rows:
                    self._result_columns = list(map(list, zip(*self._result_rows)))
                else:
                    self._result_columns = [[] for _ in range(len(self.column_names))]
            else:
                result: list[list[Any]] = [[] for _ in range(len(self.column_names))]
                with self.column_block_stream as stream:
                    for block in stream:
                        for base, added in zip(result, block):
                            base.extend(added)
                self._result_columns = result
        return self._result_columns

    @property
    def result_rows(self) -> Matrix:
        if self._result_rows is None:
            if self._result_columns is not None:
                self._result_rows = list(zip(*self._result_columns))
            else:
                result = []
                with self.row_block_stream as stream:
                    for block in stream:
                        result.extend(block)
                self._result_rows = result
        return self._result_rows

    @property
    def query_id(self) -> str:
        query_id = self.summary.get("query_id")
        if query_id:
            return query_id
        return self._query_id or ""

    def _column_block_stream(self):
        if self._block_gen is None:
            raise StreamClosedError
        block_stream = self._block_gen
        self._block_gen = None
        return block_stream

    def _row_block_stream(self):
        for block in self._column_block_stream():
            yield list(zip(*block))

    @property
    def column_block_stream(self) -> StreamContext:
        return StreamContext(self, self._column_block_stream())

    @property
    def row_block_stream(self) -> StreamContext:
        return StreamContext(self, self._row_block_stream())

    @property
    def rows_stream(self) -> StreamContext:
        return StreamContext(self, self._row_block_stream(), row_stream=True)

    def named_results(self) -> Generator[dict, None, None]:
        for row in zip(*self.result_set) if self.column_oriented else self.result_set:
            yield dict(zip(self.column_names, row))

    @property
    def row_count(self) -> int:
        if self.column_oriented:
            return 0 if len(self.result_set) == 0 else len(self.result_set[0])
        return len(self.result_set)

    @property
    def first_item(self) -> dict[str, Any] | None:
        if self.row_count == 0:
            return None
        if self.column_oriented:
            return {name: col[0] for name, col in zip(self.column_names, self.result_set)}
        return dict(zip(self.column_names, self.result_set[0]))

    @property
    def first_row(self) -> Sequence[Any] | None:
        if self.row_count == 0:
            return None
        if self.column_oriented:
            return [col[0] for col in self.result_set]
        return self.result_set[0]

    def close(self) -> None:
        if self.source:
            self.source.close()
            self.source = None
        if self._block_gen is not None:
            self._block_gen.close()
            self._block_gen = None

    async def aclose(self) -> None:
        source, self.source = self.source, None
        block_gen, self._block_gen = self._block_gen, None
        try:
            if source:
                await _close_async(source)
        finally:
            if block_gen is not None:
                block_gen.close()


def _matches_outside_quotes(pattern: re.Pattern[str], sql: str) -> bool:
    """
    Return whether the pattern matches outside quoted strings, quoted identifiers and heredocs.  Quoted text
    is not SQL, so a LIMIT or a SELECT in a string literal does not count.  Only the position of a match is
    checked, so the pattern still decides what counts as a keyword.
    :param pattern: Pattern to look for
    :param sql: SQL query without comments
    """
    match = pattern.search(sql)
    if match is None:
        return False
    position = match.start()
    # A region cannot hide a match when nothing before the match can start a region.  This is the usual case
    # for SELECT, so the query does not need to be lexed.
    if _sql_opaque_start_re.search(sql, 0, position + 1) is None:
        return True
    if _c_sqlscan is not None and type(sql) is str:
        matched = _c_sqlscan.matches_outside_quotes(pattern, sql, position)
        if matched is not None:
            return matched
    regions = _sql_opaque_regions(sql)
    region = next(regions, None)
    while match is not None:
        position = match.start()
        while region is not None and region[1] <= position:
            region = next(regions, None)
        if region is None or position < region[0]:
            return True
        match = pattern.search(sql, region[1])
    return False


def remove_sql_comments(sql: str) -> str:
    """
    Remove SQL comments.  This is useful to determine the type of SQL query, such as SELECT or INSERT, but we
    don't fully trust it to correctly ignore weird quoted strings, and other edge cases, so we always pass the
    original SQL to ClickHouse (which uses a full-fledged AST/ token parser)

    The comment forms are the ones of the server lexer: "--", "//", "# " and "#!" line comments, and nested
    "/* */" block comments.  Quoted strings, quoted identifiers and heredocs are kept as they are.  An
    unterminated quote or comment is kept too, together with the text after it.

    A block comment is replaced with a single space because the server lexer treats it as a token separator,
    so "SELECT/*c*/1" is two tokens for the server and has to stay two tokens here.  A line comment ends at
    its newline, which is kept, so it separates the tokens around it on its own.
    :param sql:  SQL query
    :return: SQL Query without SQL comments
    """
    if _c_sqlscan is not None and type(sql) is str:
        uncommented = _c_sqlscan.remove_sql_comments(sql)
        if uncommented is not None:
            return uncommented
    last_marker = max(sql.rfind(marker) for marker in _SQL_COMMENT_MARKERS)
    if last_marker == -1:
        return sql
    parts: list[str] = []
    copied = 0
    for start, end in _sql_opaque_regions(sql):
        if sql[start] in _SQL_COMMENT_START_CHARS:
            parts.append(sql[copied:start])
            if sql.startswith("/*", start):
                parts.append(" ")
            elif sql[end - 1] == "\n":
                parts.append("\n")
            copied = end
        if end > last_marker:
            break
    if not parts:
        return sql
    parts.append(sql[copied:])
    return "".join(parts)


def to_arrow(content: bytes):
    pyarrow = check_arrow()
    reader = pyarrow.ipc.RecordBatchFileReader(content)
    return reader.read_all()


# The server ends every ArrowStream response with this end-of-stream marker, also a response with no rows.
ARROW_STREAM_END = b"\xff\xff\xff\xff\x00\x00\x00\x00"


class ArrowStreamTail:
    """
    File-like wrapper for an ArrowStream response that remembers its last two reads.

    The pyarrow stream reader ends with no error when the input stops after a complete message, so a response that
    is cut at a record batch boundary looks like a complete result. `check_end` tells those apart by looking for the
    end-of-stream marker. pyarrow reads the marker as its own two 4 byte reads, so comparing the last two reads, and not
    just the last 8 bytes, keeps a record batch that happens to end with the same 8 bytes from passing as the marker.
    """

    def __init__(self, source):
        self.source = source
        self.last_reads: tuple[bytes, ...] = ()

    def read(self, size: int = -1) -> bytes:
        data = self.source.read(size)
        if data:
            self.last_reads = (self.last_reads + (data,))[-2:]
        return data

    def check_end(self) -> None:
        """Raise StreamFailureError if the response ended without the end-of-stream marker."""
        if self.last_reads != (ARROW_STREAM_END[:4], ARROW_STREAM_END[4:]):
            raise StreamFailureError("Arrow stream ended unexpectedly: the end-of-stream marker is missing")

    def __getattr__(self, name: str):
        return getattr(self.source, name)


def arrow_stream_batches(source) -> Generator:
    """Yield the record batches of an ArrowStream response and raise if the response was cut short."""
    pyarrow = check_arrow()
    tracked = ArrowStreamTail(source)
    yield from pyarrow.ipc.open_stream(tracked)
    tracked.check_end()


def to_arrow_batches(buffer: IOBase) -> StreamContext:
    return StreamContext(buffer, arrow_stream_batches(buffer))


def arrow_buffer(table, compression: str | None = None) -> tuple[Sequence[str], bytes | BinaryIO]:
    pyarrow = check_arrow()
    write_options = None
    if compression in ("zstd", "lz4"):
        write_options = pyarrow.ipc.IpcWriteOptions(compression=pyarrow.Codec(compression=compression))
    sink = pyarrow.BufferOutputStream()
    with pyarrow.RecordBatchFileWriter(sink, table.schema, options=write_options) as writer:
        writer.write(table)
    return table.schema.names, sink.getvalue()
