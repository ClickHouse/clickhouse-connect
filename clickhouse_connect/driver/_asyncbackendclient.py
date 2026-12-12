"""Shared asynchronous facade driving a pluggable execution backend."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterable, Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import aclosing
from contextvars import copy_context
from datetime import tzinfo
from threading import Lock
from typing import TYPE_CHECKING, Any, BinaryIO, Protocol, TypeVar, cast

from clickhouse_connect import common
from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import options
from clickhouse_connect.driver._backend.contracts import AsyncBackend
from clickhouse_connect.driver._backend.httpcommon import _request_is_read_only, parse_command_body
from clickhouse_connect.driver._backend.models import ClientConfig, QueryRuntime
from clickhouse_connect.driver._backend.operations import CommandOp, Operation, QueryOp, RawQueryOp
from clickhouse_connect.driver._backend.orchestration import init_sequence, insert_context_sequence, run_async
from clickhouse_connect.driver.binding import _bind_query_for_execution, _qualified_table, _query_is_read_only, bind_query
from clickhouse_connect.driver.client import _INTERNAL_QUERY_FORMATS, Client, _apply_arrow_tz_policy
from clickhouse_connect.driver.common import StreamContext, _close_async
from clickhouse_connect.driver.ctypes import RespBuffCls
from clickhouse_connect.driver.exceptions import DataError, Error, NotSupportedError, OperationalError, ProgrammingError
from clickhouse_connect.driver.external import ExternalData
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.options import check_arrow, check_numpy, check_pandas, check_polars
from clickhouse_connect.driver.query import QueryContext, QueryResult, TzMode, TzSource, arrow_buffer
from clickhouse_connect.driver.rustcodec import _RustNativeTransform
from clickhouse_connect.driver.streaming import (
    QueuedStreamSource,
    ReadAheadSource,
    StreamingFileAdapter,
    StreamingInsertSource,
    StreamingResponseSource,
    _watch_stream,
)
from clickhouse_connect.driver.summary import QuerySummary
from clickhouse_connect.driver.transform import Transform
from clickhouse_connect.driver.types import Closable

if TYPE_CHECKING:
    import numpy
    import pandas
    import polars
    import pyarrow
    from typing_extensions import Self

_T = TypeVar("_T")

logger = logging.getLogger("clickhouse_connect.driver.asyncclient")


class _QuerySource(Protocol):
    @property
    def gen(self) -> Iterator[bytes]: ...

    def close(self) -> None: ...


def _serializer_error_takes_precedence(caught: BaseException) -> bool:
    if isinstance(caught, asyncio.CancelledError):
        if not hasattr(asyncio.Task, "cancelling"):
            return False
        task = asyncio.current_task()
        cancelling = getattr(task, "cancelling", None)
        return cancelling is not None and cancelling() == 0
    return isinstance(caught, Exception)


class AsyncBackendClient(Client):
    _backend: AsyncBackend
    _response_read_ahead = True

    def __init__(
        self,
        backend: AsyncBackend,
        transform: Transform,
        *,
        uri: str,
        database: str | None = None,
        query_limit: int = 0,
        query_retries: int = 2,
        settings: dict[str, Any] | None = None,
        client_settings: dict[str, str] | None = None,
        server_host_name: str | None = None,
        tz_source: TzSource | None = None,
        tz_mode: TzMode | None = None,
        show_clickhouse_errors: bool | str | None = None,
        rename_response_column: str | None = None,
    ) -> None:
        self._backend = backend
        self._transform = transform
        self._write_format = "Native"
        self._rename_response_column = rename_response_column
        self._initial_settings = settings
        self._client_settings = client_settings if client_settings is not None else {}
        self._init_lock = asyncio.Lock()
        self._initialized = False
        self._arrow_insert_executor: ThreadPoolExecutor | None = None
        self._arrow_insert_lock = Lock()
        super().__init__(
            database=database,
            query_limit=query_limit,
            uri=uri,
            query_retries=query_retries,
            server_host_name=server_host_name,
            tz_source=tz_source,
            tz_mode=tz_mode,
            show_clickhouse_errors=show_clickhouse_errors,
            autoconnect=False,
        )

    async def _initialize(self) -> None:
        async with self._init_lock:
            if not self._initialized:
                try:
                    await self._initialize_common()
                except BaseException:
                    try:
                        await self._backend.close()
                    except BaseException:
                        logger.warning("Failed to close backend after AsyncClient initialization error", exc_info=True)
                    raise
                self._initialized = True

    async def _initialize_common(self) -> None:
        config = ClientConfig(
            settings=self._initial_settings or {},
            timezone_policy=self._deferred_tz_source,
            probe_http_protocol=self._probe_http_protocol,
            include_setting_types=self._include_setting_types,
        )
        init_result = await run_async(init_sequence(config), self._execute_operation)
        self._apply_init_result(init_result)
        if self._initial_settings:
            for key, value in self._initial_settings.items():
                self.set_client_setting(key, value)

    async def _execute_operation(self, operation: Operation) -> object:
        """Execute an orchestration operation through this client's semantic methods."""
        settings = dict(operation.settings) or None
        if isinstance(operation, CommandOp):
            return await self.command(operation.text, settings=settings, use_database=operation.use_database)
        if isinstance(operation, QueryOp):
            context = self.create_query_context(query=operation.text, settings=settings, query_formats=dict(_INTERNAL_QUERY_FORMATS))
            context.internal = True
            return await self._query_with_context(context)
        if isinstance(operation, RawQueryOp):
            return await self.raw_query(operation.text, settings=settings, fmt=operation.fmt)
        raise TypeError(f"Unsupported operation type: {type(operation).__name__}")

    async def __aenter__(self) -> Self:
        """Async context manager entry."""
        if not self._initialized:
            await self._initialize()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
        """Async context manager exit."""
        await self.close()
        return False

    def _close_arrow_insert_executor(self) -> None:
        with self._arrow_insert_lock:
            executor = self._arrow_insert_executor
            self._arrow_insert_executor = None
        if executor is not None:
            executor.shutdown(wait=False)

    async def close(self) -> None:  # type: ignore[override]
        self._close_arrow_insert_executor()
        await self._backend.close()

    def _force_close(self) -> None:
        self._backend.force_close()
        self._close_arrow_insert_executor()

    async def close_connections(self) -> None:  # type: ignore[override]
        """Disconnect reusable connections."""
        await self._backend.close_connections()

    def set_client_setting(self, key: str, value: Any) -> None:
        str_value = self._validate_setting(key, value, common.get_setting("invalid_setting_action"))
        if str_value is not None:
            self._client_settings[key] = str_value

    def get_client_setting(self, key: str) -> str | None:
        return self._client_settings.get(key)

    def set_access_token(self, access_token: str) -> None:
        raise NotSupportedError("Access tokens are not supported by this backend")

    async def _query_with_context(self, context: QueryContext) -> QueryResult:  # type: ignore[override]
        context.rename_response_column = self._rename_response_column
        if self.protocol_version:
            context.block_info = True
        runtime = QueryRuntime(
            database=self.database,
            protocol_version=self.protocol_version,
            settings=self._validate_settings(context.settings),
            retries=self.query_retries,
            retryable=_query_is_read_only(context.final_query),
        )
        execution = await self._backend.execute_query(context, runtime, self._prep_query(context))
        if execution.columns is not None:
            result = self._columns_only_result(context, execution.columns)
            result.summary = execution.summary
            return result

        streaming_source = cast(_QuerySource, execution.source)
        loop = asyncio.get_running_loop()

        def parse_streaming():
            """Parse response from streaming queue (runs in executor)."""
            # Wrap streaming source with ResponseBuffer. The streaming source provides a
            # .gen property that yields decompressed chunks.
            byte_source = RespBuffCls(streaming_source)
            context.set_response_tz(self._check_tz_change(execution.response_tz_name))
            if not self._response_read_ahead and isinstance(self._transform, _RustNativeTransform):
                result = self._transform.parse_response(byte_source, context, read_ahead=False)
            else:
                result = self._transform.parse_response(byte_source, context)

            # For Pandas/Numpy, we must materialize in the executor because the resulting objects
            # (DataFrame, Array) are fully in-memory structures.
            # For standard queries, we return a lazy QueryResult. Accessing .result_set on the event loop
            # will raise a ProgrammingError (deadlock check), encouraging usage of .rows_stream.
            if not context.streaming:
                if context.as_pandas and hasattr(result, "df_result"):
                    _ = result.df_result
                elif context.use_numpy and hasattr(result, "np_result"):
                    _ = result.np_result
                elif isinstance(result, QueryResult):
                    _ = result.result_set

            return result

        # Run parser in executor (pulls from queue, decompresses & parses)
        try:
            query_result = await loop.run_in_executor(None, parse_streaming)
        except BaseException:
            try:
                await _close_async(streaming_source)
            except asyncio.CancelledError:
                logger.debug("Streaming response cleanup was cancelled after AsyncClient query error", exc_info=True)
            except BaseException:
                logger.warning("Failed to close streaming response after AsyncClient query error", exc_info=True)
            raise
        query_result.summary = execution.summary
        if context.streaming and context.protocol_revision:
            query_result._interrupt_on_close = True

        # Attach streaming_source to query_result.source to ensure it gets closed
        #  when the query result is closed (e.g. by StreamContext.__exit__). The rust codec wraps the
        #  byte source in a ReadAheadSource whose close() stops the read-ahead thread and chains through
        #  to streaming_source, so do not clobber it.
        read_ahead = isinstance(query_result.source, ReadAheadSource)
        if not read_ahead:
            query_result.source = cast(Closable, streaming_source)
        if context.streaming and not read_ahead:
            watch_owner = getattr(streaming_source, "_watch_owner", None)
            if watch_owner is not None:
                watch_owner(query_result)

        return query_result

    async def query(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        column_oriented: bool | None = None,
        use_numpy: bool | None = None,
        max_str_len: int | None = None,
        context: QueryContext | None = None,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> QueryResult:
        """
        Main query method for SELECT, DESCRIBE and other SQL statements that return a result matrix.  For
        parameters, see the create_query_context method
        :return: QueryResult -- data and metadata from response
        """
        if query and query.lower().strip().startswith("select __connect_version__"):
            return QueryResult(
                [[f"ClickHouse Connect v.{common.version()}  ⓒ ClickHouse Inc."]],
                None,  # type: ignore[arg-type]  # QueryContext.generator not yet Optional; widen after #805 merges
                ("connect_version",),
                (get_from_name("String"),),  # type: ignore[arg-type]
            )
        context = self.create_query_context(
            query=query,
            parameters=parameters,
            settings=settings,
            query_formats=query_formats,
            column_formats=column_formats,
            encoding=encoding,
            use_none=use_none,
            column_oriented=column_oriented,
            use_numpy=use_numpy,
            max_str_len=max_str_len,
            query_tz=query_tz,
            column_tzs=column_tzs,
            external_data=external_data,
            transport_settings=transport_settings,
            tz_mode=tz_mode,
            context=context,
            as_pandas=context.as_pandas if context else False,
            streaming=context.streaming if context else False,
        )

        if context.is_command:
            response = await self.command(
                context.query,
                parameters=context.parameters,
                settings=context.settings,
                external_data=context.external_data,
                transport_settings=context.transport_settings,
            )
            if isinstance(response, QuerySummary):
                return response.as_query_result()
            return QueryResult([response] if isinstance(response, list) else [[response]])

        return await self._query_with_context(context)

    async def query_column_block_stream(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        context: QueryContext | None = None,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> StreamContext:
        """
        Async version of query_column_block_stream.
        Returns a StreamContext that yields column-oriented blocks.
        """
        return (await self._context_query(locals(), use_numpy=False, streaming=True)).column_block_stream

    async def query_row_block_stream(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        context: QueryContext | None = None,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> StreamContext:
        """
        Async version of query_row_block_stream.
        Returns a StreamContext that yields row-oriented blocks.
        """
        return (await self._context_query(locals(), use_numpy=False, streaming=True)).row_block_stream

    async def query_rows_stream(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str | dict[str, str]] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        context: QueryContext | None = None,
        query_tz: str | tzinfo | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> StreamContext:
        """
        Async version of query_rows_stream.
        Returns a StreamContext that yields individual rows.
        """
        return (await self._context_query(locals(), use_numpy=False, streaming=True)).rows_stream

    async def query_np(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        max_str_len: int | None = None,
        context: QueryContext | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> numpy.ndarray:
        check_numpy()
        self._add_integration_tag("numpy")
        return (await self._context_query(locals(), use_numpy=True)).np_result

    async def query_np_stream(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        max_str_len: int | None = None,
        context: QueryContext | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> StreamContext:
        check_numpy()
        self._add_integration_tag("numpy")
        return (await self._context_query(locals(), use_numpy=True, streaming=True)).np_stream

    async def query_df(
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        max_str_len: int | None = None,
        use_na_values: bool | None = None,
        query_tz: str | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        context: QueryContext | None = None,
        external_data: ExternalData | None = None,
        use_extended_dtypes: bool | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> pandas.DataFrame:
        check_pandas()
        self._add_integration_tag("pandas")
        return (await self._context_query(locals(), use_numpy=True, as_pandas=True)).df_result

    async def query_df_stream(  # type: ignore[override]
        self,
        query: str | None = None,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        query_formats: dict[str, str] | None = None,
        column_formats: dict[str, str] | None = None,
        encoding: str | None = None,
        use_none: bool | None = None,
        max_str_len: int | None = None,
        use_na_values: bool | None = None,
        query_tz: str | None = None,
        column_tzs: dict[str, str | tzinfo] | None = None,
        context: QueryContext | None = None,
        external_data: ExternalData | None = None,
        use_extended_dtypes: bool | None = None,
        transport_settings: dict[str, str] | None = None,
        tz_mode: TzMode | None = None,
    ) -> StreamContext:
        check_pandas()
        self._add_integration_tag("pandas")
        return (await self._context_query(locals(), use_numpy=True, as_pandas=True, streaming=True)).df_stream

    async def _context_query(self, lcls: dict, **overrides):
        """
        Helper method to create query context and execute query.
        Matches sync client pattern for consistency.
        """
        kwargs = lcls.copy()
        kwargs.pop("self")
        kwargs.update(overrides)
        return await self._query_with_context(self.create_query_context(**kwargs))

    async def command(  # type: ignore[override]
        self,
        cmd,
        parameters: Sequence | dict[str, Any] | None = None,
        data: str | bytes | None = None,
        settings: dict | None = None,
        use_database: bool = True,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> str | int | Sequence[str] | QuerySummary:
        """
        See BaseClient doc_string for this method
        """
        binder = bind_query if data is not None else _bind_query_for_execution
        bound_cmd, bind_params = binder(cmd, parameters, self.server_tz)
        runtime = QueryRuntime(
            database=self.database if use_database else None,
            settings=self._validate_settings(settings or {}),
            retries=self.query_retries,
            retryable=_request_is_read_only(data, {"query": bound_cmd}),
        )
        execution = await self._backend.execute_command(bound_cmd, bind_params, data, external_data, runtime, transport_settings)
        if execution.body:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, parse_command_body, execution.body)
        # A result-producing statement reports its output format even when the result is empty
        if execution.result_format is not None:
            return ""
        return QuerySummary(execution.summary)

    async def ping(self, timeout: float | None = None) -> bool:  # type: ignore[override]
        """
        Validate the connection. Network failures return False (see debug logs).
        :param timeout: Positive total timeout in seconds for the health check. Defaults to 3 seconds when None.
        :raises ProgrammingError: If timeout is zero or negative.
        :return: ClickHouse server is up and reachable
        """
        return await self._backend.ping(timeout)

    async def raw_query(  # type: ignore[override]
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        fmt: str | None = None,
        use_database: bool = True,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> bytes:
        """
        See BaseClient doc_string for this method
        """
        final_query, bind_params, runtime = self._prep_raw_query_runtime(query, parameters, settings, fmt, use_database)
        return await self._backend.execute_raw_query(final_query, bind_params, external_data, runtime, transport_settings)

    async def raw_stream(  # type: ignore[override]
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        fmt: str | None = None,
        use_database: bool = True,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> StreamContext:

        final_query, bind_params, runtime = self._prep_raw_query_runtime(query, parameters, settings, fmt, use_database)
        response = await self._backend.execute_raw_stream(final_query, bind_params, external_data, runtime, transport_settings)
        return self._raw_stream_context(response)

    def _raw_stream_context(self, response: object) -> StreamContext:
        if not isinstance(response, StreamContext):
            raise TypeError("Expected the backend to return a StreamContext")
        return response

    async def insert(  # type: ignore[override]
        self,
        table: str | None = None,
        data: Sequence[Sequence[Any]] | None = None,
        column_names: str | Sequence[str] | None = "*",
        database: str | None = None,
        column_types: Sequence[ClickHouseType] | None = None,
        column_type_names: Sequence[str] | None = None,
        column_oriented: bool = False,
        settings: dict[str, Any] | None = None,
        context: InsertContext | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        """
        Method to insert multiple rows/data matrix of native Python objects.  If context is specified arguments
        other than data are ignored
        :param table: Target table
        :param data: Sequence of sequences of Python data
        :param column_names: Ordered list of column names or '*' if column types should be retrieved from the
            ClickHouse table definition
        :param database: Target database -- will use client default database if not specified.
        :param column_types: ClickHouse column types.  If set then column data does not need to be retrieved from
            the server
        :param column_type_names: ClickHouse column type names.  If set then column data does not need to be
            retrieved from the server
        :param column_oriented: If true the data is already "pivoted" in column form
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param context: Optional reusable insert context to allow repeated inserts into the same table with
            different data batches
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: QuerySummary with summary information, throws exception if insert fails
        """
        if (context is None or context.empty) and data is None:
            raise ProgrammingError("No data specified for insert") from None
        fresh_schema = context is None and column_types is None and column_type_names is None
        if context is None:
            if table is None:
                raise ProgrammingError("No table specified for insert") from None
            context = await self.create_insert_context(
                table,
                column_names,
                database,
                column_types,
                column_type_names,
                column_oriented,
                settings,
                transport_settings=transport_settings,
            )
        if data is not None:
            if not context.empty:
                raise ProgrammingError("Attempting to insert new data with non-empty insert context") from None
            context.data = data
        if not fresh_schema:
            return await self.data_insert(context)
        context._fresh_insert_schema = True
        try:
            return await self.data_insert(context)
        finally:
            context._fresh_insert_schema = False

    async def query_arrow(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> pyarrow.Table:
        """
        Query method using the ClickHouse Arrow format to return a PyArrow table
        :param query: Query statement/format string
        :param parameters: Optional dictionary used to format the query
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param use_strings: Convert ClickHouse String type to Arrow string type (instead of binary)
        :param external_data: ClickHouse "external data" to send with query
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: PyArrow.Table
        """
        check_arrow()
        self._add_integration_tag("arrow")
        settings = self._update_arrow_settings(settings, use_strings)

        final_query, bind_params, runtime = self._prep_raw_query_runtime(query, parameters, settings, "ArrowStream", True)
        loop = asyncio.get_running_loop()
        streaming_source = await self._open_arrow_stream(final_query, bind_params, external_data, runtime, transport_settings)

        def parse_arrow_stream():
            file_adapter = StreamingFileAdapter(streaming_source)
            reader = options.arrow.ipc.open_stream(file_adapter)
            table = reader.read_all()
            return _apply_arrow_tz_policy(table, self.tz_mode)

        try:
            return await loop.run_in_executor(None, parse_arrow_stream)
        finally:
            await streaming_source.aclose()

    async def query_arrow_stream(  # type: ignore[override]
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> StreamContext:
        """
        Query method that returns the results as a stream of Arrow record batches.

        :param query: Query statement/format string
        :param parameters: Optional dictionary used to format the query
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param use_strings: Convert ClickHouse String type to Arrow string type (instead of binary)
        :param external_data: ClickHouse "external data" to send with query
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: StreamContext that yields PyArrow RecordBatch objects asynchronously
        """
        check_arrow()
        self._add_integration_tag("arrow")
        settings = self._update_arrow_settings(settings, use_strings)

        final_query, bind_params, runtime = self._prep_raw_query_runtime(query, parameters, settings, "ArrowStream", True)
        streaming_source = await self._open_arrow_stream(final_query, bind_params, external_data, runtime, transport_settings)
        return self._arrow_batch_stream(streaming_source, lambda batch: _apply_arrow_tz_policy(batch, self.tz_mode))

    def _arrow_batch_stream(self, streaming_source: StreamingResponseSource, converter) -> StreamContext:
        """Parse an Arrow byte stream in an executor, yielding converted record
        batches to the event loop through the queued stream source."""
        queued = QueuedStreamSource(streaming_source)

        def batches():
            file_adapter = StreamingFileAdapter(streaming_source)
            reader = options.arrow.ipc.open_stream(file_adapter)
            for batch in reader:
                yield converter(batch)

        queued.pump(batches)
        stream = StreamContext(queued, queued.items())
        stream._abandon = _watch_stream(stream, queued)
        return stream

    async def query_df_arrow(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        dataframe_library: str = "pandas",
    ) -> pandas.DataFrame | polars.DataFrame:
        """
        Query method using the ClickHouse Arrow format to return a DataFrame
        with PyArrow dtype backend. This provides better performance and memory efficiency
        compared to the standard query_df method, though fewer output formatting options.

        :param query: Query statement/format string
        :param parameters: Optional dictionary used to format the query
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param use_strings: Convert ClickHouse String type to Arrow string type (instead of binary)
        :param external_data: ClickHouse "external data" to send with query
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :param dataframe_library: Library to use for DataFrame creation ("pandas" or "polars")
        :return: DataFrame (pandas or polars based on dataframe_library parameter)
        """
        check_arrow()

        if dataframe_library == "pandas":
            check_pandas()
            self._add_integration_tag("pandas")

            def converter(table: pyarrow.Table) -> pandas.DataFrame:
                table = _apply_arrow_tz_policy(table, self.tz_mode)
                return table.to_pandas(types_mapper=options.pd.ArrowDtype, safe=False)

        elif dataframe_library == "polars":
            check_polars()
            self._add_integration_tag("polars")

            def converter(table: pyarrow.Table) -> polars.DataFrame:  # type: ignore[misc]
                table = _apply_arrow_tz_policy(table, self.tz_mode)
                return options.pl.from_arrow(table)

        else:
            raise ValueError(f"dataframe_library must be 'pandas' or 'polars', got '{dataframe_library}'")

        arrow_table = await self.query_arrow(
            query=query,
            parameters=parameters,
            settings=settings,
            use_strings=use_strings,
            external_data=external_data,
            transport_settings=transport_settings,
        )

        return converter(arrow_table)

    async def query_df_arrow_stream(  # type: ignore[override]
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        dataframe_library: str = "pandas",
    ) -> StreamContext:
        """
        Query method that returns the results as a stream of DataFrames with PyArrow dtype backend.
        Each DataFrame represents a record batch from the ClickHouse response.

        :param query: Query statement/format string
        :param parameters: Optional dictionary used to format the query
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param use_strings: Convert ClickHouse String type to Arrow string type (instead of binary)
        :param external_data: ClickHouse "external data" to send with query
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :param dataframe_library: Library to use for DataFrame creation ("pandas" or "polars")
        :return: StreamContext that yields DataFrames asynchronously (pandas or polars based on dataframe_library parameter)
        """
        check_arrow()
        if dataframe_library == "pandas":
            check_pandas()
            self._add_integration_tag("pandas")

            def converter(table: pyarrow.Table) -> pandas.DataFrame:
                table = _apply_arrow_tz_policy(table, self.tz_mode)
                return table.to_pandas(types_mapper=options.pd.ArrowDtype, safe=False)

        elif dataframe_library == "polars":
            check_polars()
            self._add_integration_tag("polars")

            def converter(table: pyarrow.Table) -> polars.DataFrame:  # type: ignore[misc]
                table = _apply_arrow_tz_policy(table, self.tz_mode)
                return options.pl.from_arrow(table)

        else:
            raise ValueError(f"dataframe_library must be 'pandas' or 'polars', got '{dataframe_library}'")
        settings = self._update_arrow_settings(settings, use_strings)

        final_query, bind_params, runtime = self._prep_raw_query_runtime(query, parameters, settings, "ArrowStream", True)
        streaming_source = await self._open_arrow_stream(final_query, bind_params, external_data, runtime, transport_settings)
        return self._arrow_batch_stream(streaming_source, converter)

    async def _open_arrow_stream(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> StreamingResponseSource:
        raise NotSupportedError("Arrow streaming is not supported by this backend")

    async def _run_arrow_preparation(self, prepare: Callable[[], _T]) -> _T:
        with self._arrow_insert_lock:
            self._check_arrow_insert_ready()
            if self._arrow_insert_executor is None:
                # Stream readers can occupy every default worker while awaiting inserts.
                # One separate worker also bounds concurrent Arrow preparation per client.
                self._arrow_insert_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="clickhouse-arrow-insert")
            executor = self._arrow_insert_executor

            def run() -> _T:
                # Reject work queued before close() without cancelling the caller.
                with self._arrow_insert_lock:
                    if self._arrow_insert_executor is not executor:
                        raise ProgrammingError("Client session is unavailable; the client may have been closed.")
                return prepare()

            future = asyncio.get_running_loop().run_in_executor(executor, copy_context().run, run)
        result = await future
        with self._arrow_insert_lock:
            if self._arrow_insert_executor is not executor:
                raise ProgrammingError("Client session is unavailable; the client may have been closed.")
        return result

    def _check_arrow_insert_ready(self) -> None:
        if not self._initialized:
            raise ProgrammingError("Client is not initialized.")

    async def insert_arrow(  # type: ignore[override]
        self,
        table: str,
        arrow_table,
        database: str | None = None,
        settings: dict | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        """
        Insert a PyArrow table DataFrame into ClickHouse using raw Arrow format
        :param table: ClickHouse table
        :param arrow_table: PyArrow Table object
        :param database: Optional ClickHouse database
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        """
        check_arrow()
        self._add_integration_tag("arrow")
        full_table = _qualified_table(table, database)
        compression = self.write_compression if self.write_compression in ("zstd", "lz4") else None

        def encode_arrow() -> tuple[Sequence[str], bytes | BinaryIO]:
            column_names, insert_block = arrow_buffer(arrow_table, compression)
            if hasattr(insert_block, "to_pybytes"):
                insert_block = insert_block.to_pybytes()
            return column_names, insert_block

        column_names, insert_block = await self._run_arrow_preparation(encode_arrow)
        return await self.raw_insert(full_table, column_names, insert_block, settings, "Arrow", transport_settings=transport_settings)

    async def insert_df_arrow(  # type: ignore[override]
        self,
        table: str,
        df: pandas.DataFrame | polars.DataFrame,
        database: str | None = None,
        settings: dict | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        """
        Insert a pandas DataFrame with PyArrow backend or a polars DataFrame into ClickHouse using Arrow format.
        This method is optimized for DataFrames that already use Arrow format, providing
        better performance than the standard insert_df method.

        Validation is performed and an exception will be raised if this requirement is not met.
        Polars DataFrames are natively Arrow-based and don't require additional validation.

        :param table: ClickHouse table name
        :param df: Pandas DataFrame with PyArrow dtype backend or Polars DataFrame
        :param database: Optional ClickHouse database name
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: QuerySummary with summary information, throws exception if insert fails
        """
        check_arrow()

        if options.pd is not None and isinstance(df, options.pd.DataFrame):
            df_lib = "pandas"
        elif options.pl is not None and isinstance(df, options.pl.DataFrame):
            df_lib = "polars"
        else:
            if options.pd is None and options.pl is None:
                raise ImportError("A DataFrame library (pandas or polars) must be installed to use insert_df_arrow.")
            raise TypeError(f"df must be either a pandas DataFrame or polars DataFrame, got {type(df).__name__}")

        if df_lib == "pandas":
            non_arrow_cols = [col for col, dtype in df.dtypes.items() if not isinstance(dtype, options.pd.ArrowDtype)]
            if non_arrow_cols:
                raise ProgrammingError(
                    f"insert_df_arrow requires all columns to use PyArrow dtypes. Non-Arrow columns found: [{', '.join(non_arrow_cols)}]. "
                )

        def convert_dataframe() -> pyarrow.Table:
            try:
                if df_lib == "pandas":
                    return options.arrow.Table.from_pandas(df, preserve_index=False)
                return df.to_arrow()
            except Exception as e:
                raise DataError(f"Failed to convert {df_lib} DataFrame to Arrow table: {e}") from e

        arrow_table = await self._run_arrow_preparation(convert_dataframe)
        self._add_integration_tag(df_lib)
        return await self.insert_arrow(
            table=table,
            arrow_table=arrow_table,
            database=database,
            settings=settings,
            transport_settings=transport_settings,
        )

    async def create_insert_context(  # type: ignore[override]
        self,
        table: str,
        column_names: str | Sequence[str] | None = None,
        database: str | None = None,
        column_types: Sequence[ClickHouseType] | None = None,
        column_type_names: Sequence[str] | None = None,
        column_oriented: bool = False,
        settings: dict[str, Any] | None = None,
        data: Sequence[Sequence[Any]] | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> InsertContext:
        """
        Builds a reusable insert context to hold state for a duration of an insert
        :param table: Target table
        :param database: Target database.  If not set, uses the client default database
        :param column_names: Optional ordered list of column names.  If not set, all columns ('*') will be assumed
          in the order specified by the table definition
        :param database: Target database -- will use client default database if not specified
        :param column_types: ClickHouse column types.  Optional  Sequence of ClickHouseType objects.  If neither column
           types nor column type names are set, actual column types will be retrieved from the server.
        :param column_type_names: ClickHouse column type names.  Specified column types by name string
        :param column_oriented: If true the data is already "pivoted" in column form
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param data: Initial dataset for insert
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: Reusable insert context
        """
        return await run_async(
            insert_context_sequence(
                table,
                column_names,
                database,
                column_types,
                column_type_names,
                column_oriented,
                settings,
                data,
                transport_settings,
                server_tz=self.server_tz,
            ),
            self._execute_operation,
        )

    def _prepare_insert_context(self, context: InsertContext) -> None:
        context.protocol_revision = 0
        if context.compression is None:
            context.compression = self.write_compression

    async def data_insert(self, context: InsertContext) -> QuerySummary:  # type: ignore[override]
        """
        See BaseClient doc_string for this method.

        Uses true streaming via reverse bridge pattern:
        - Sync producer (serializer) runs in executor, puts blocks in queue
        - Async consumer (network) pulls from queue and yields to the backend
        - Bounded queue provides backpressure to prevent memory bloat
        """
        if context.empty:
            logger.debug("No data included in insert, skipping")
            return QuerySummary()

        self._validate_insert_variant_order(context)
        self._prepare_insert_context(context)
        context.insert_exception = None
        native = bool(context.protocol_revision)
        runtime = QueryRuntime(database=self.database, settings=self._validate_settings(context.settings), retryable=True)

        loop = asyncio.get_running_loop()
        serializer_error: BaseException | None = None

        active_source = StreamingInsertSource(transform=self._transform, context=context, loop=loop, maxsize=10)
        if not native:
            active_source.start_producer()

        async def native_body() -> AsyncGenerator[bytes, None]:
            active_source.start_producer()
            async with aclosing(active_source.async_generator()) as blocks:
                async for block in blocks:
                    yield block

        def record_serializer_error() -> None:
            nonlocal serializer_error
            source_error = active_source.insert_exception
            if serializer_error is None or (source_error is not None and not isinstance(source_error, Exception)):
                serializer_error = source_error

        async def rebuild_body():
            nonlocal active_source
            await active_source.close(timeout=None)
            record_serializer_error()
            # Refusals and producer aborts would fail identically on a rebuilt insert.
            if isinstance(serializer_error, Error) or (serializer_error is not None and not isinstance(serializer_error, Exception)):
                raise serializer_error
            context.current_row = 0
            context.current_block = 0
            active_source = StreamingInsertSource(transform=self._transform, context=context, loop=loop, maxsize=10)
            active_source.start_producer()
            return active_source.async_generator()

        caught: BaseException | None = None
        try:
            try:
                if native:
                    async with aclosing(native_body()) as body:
                        summary = await self._backend.execute_data_insert(context, runtime, body, rebuild_body)
                else:
                    summary = await self._backend.execute_data_insert(context, runtime, active_source.async_generator(), rebuild_body)
            except BaseException as ex:
                caught = ex
                await active_source.close()
        finally:
            try:
                await active_source.close()
            finally:
                record_serializer_error()
                context.data = None
                context.insert_exception = None

        if serializer_error is not None and not isinstance(serializer_error, Exception):
            raise serializer_error from None
        if caught is not None:
            if serializer_error is not None:
                if native:
                    if isinstance(caught, OperationalError) and caught is not serializer_error:
                        raise serializer_error from None
                elif _serializer_error_takes_precedence(caught):
                    raise serializer_error from None
                if isinstance(caught, asyncio.CancelledError):
                    raise caught from serializer_error
            raise caught
        if serializer_error is not None:
            raise serializer_error from None
        return QuerySummary(summary)

    async def insert_df(  # type: ignore[override]
        self,
        table: str | None = None,
        df=None,
        database: str | None = None,
        settings: dict | None = None,
        column_names: Sequence[str] | None = None,
        column_types: Sequence[ClickHouseType] | None = None,
        column_type_names: Sequence[str] | None = None,
        context: InsertContext | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        """
        Insert a pandas DataFrame into ClickHouse.  If context is specified arguments other than df are ignored
        :param table: ClickHouse table
        :param df: two-dimensional pandas dataframe
        :param database: Optional ClickHouse database
        :param settings: Optional dictionary of ClickHouse settings (key/string values)
        :param column_names: An optional list of ClickHouse column names.  If not set, the DataFrame column names
           will be used
        :param column_types: ClickHouse column types.  If set then column data does not need to be retrieved from
            the server
        :param column_type_names: ClickHouse column type names.  If set then column data does not need to be
            retrieved from the server
        :param context: Optional reusable insert context to allow repeated inserts into the same table with
            different data batches
        :param transport_settings: Optional dictionary of transport level settings (HTTP headers, etc.)
        :return: QuerySummary with summary information, throws exception if insert fails
        """
        check_pandas()
        self._add_integration_tag("pandas")
        if context is None:
            if column_names is None:
                column_names = df.columns
            elif len(column_names) != len(df.columns):
                raise ProgrammingError("DataFrame column count does not match insert_columns") from None
        return await self.insert(
            table,
            df,
            column_names,
            database,
            column_types=column_types,
            column_type_names=column_type_names,
            settings=settings,
            transport_settings=transport_settings,
            context=context,
        )

    async def raw_insert(  # type: ignore[override]
        self,
        table: str | None = None,
        column_names: Sequence[str] | None = None,
        insert_block: str | bytes | AsyncIterable[bytes] | BinaryIO | None = None,
        settings: dict | None = None,
        fmt: str | None = None,
        compression: str | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        """
        See BaseClient doc_string for this method
        """
        runtime = QueryRuntime(database=self.database, settings=self._validate_settings(settings or {}), retryable=True)
        summary = await self._backend.execute_raw_insert(
            table, column_names, insert_block, fmt if fmt else self._write_format, compression, runtime, transport_settings
        )
        return QuerySummary(summary)
