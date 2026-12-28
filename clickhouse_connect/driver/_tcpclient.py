"""Synchronous client for the native TCP interface.

Reconnects restore the last successful USE as the fallback database and lose
SQL SET state and temporary tables. close() clears the fallback. A server
error while restoring the fallback also clears it and is raised to the caller.
close() interrupts the active operation. Later calls reconnect, and ping can return True.
close_connections() closes an idle connection. An active connection closes after the operation or stream finishes.
USE placeholders require per-call query parameters.
A first-response query error with wire settings retires the connection.
Client readonly is sent with each query. For other client settings applied by
SET, SQL SET wins until reconnect or a client update to the same setting.
SQL SET statements and SETTINGS clauses that set session_timezone are invisible
to the driver at revision 54460. Pass session_timezone in client or per-call settings.
Client run_query_in_background is unsupported.
A client quota_key setting is sent in the handshake and a change reconnects.
A per-call quota_key setting is unsupported.
Invalid client settings can fail during construction and make ping return
False while the invalid value is pending. Errors have numeric codes only.
Below server 26.7, a parameter name that matches a setting fails and closes
the connection. Rename the parameter or use HTTP.
Database switches use SQL USE. Its SHOW DATABASES access check also applies
when returning to the user's default database.
Command values use client-side TSV rendering. Dynamic and Time values can
have different spelling. DateTime64 fractions always print six digits, so
DateTime64(3) prints .120000. Rendering ignores output_format_* settings.
QBit values print as Python lists and float digits can differ from HTTP.
AggregateFunction values raise NotSupportedError. HTTP returns server text.
Command rejects FORMAT and INTO OUTFILE clauses and drops totals and extremes rows.
Raw, Arrow and file inserts, and external data are unsupported.
"""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Generator, Sequence
from typing import TYPE_CHECKING, Any

from clickhouse_connect import common
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver._backend.tcp_sync import TcpSyncBackend
from clickhouse_connect.driver._backend.tcpcommon import (
    _NETWORK_COMPRESSION_METHOD,
    TCP_TRANSPORT_SETTINGS,
    _unsupported,
    negotiate_tcp_compression,
    tcp_response_method_override,
)
from clickhouse_connect.driver._backend.tcpinsert import check_geometry_insert
from clickhouse_connect.driver._backendclient import SyncBackendClient
from clickhouse_connect.driver.client import _HTTP_RESERVED_SETTING_PREFIXES
from clickhouse_connect.driver.common import ShowClickHouseErrors, StreamContext, coerce_show_clickhouse_errors, format_uri_host
from clickhouse_connect.driver.exceptions import NotSupportedError
from clickhouse_connect.driver.httputil import _create_ssl_context, _normalize_tls_options
from clickhouse_connect.driver.query import QueryContext, QueryResult, TzMode, TzSource
from clickhouse_connect.driver.rustcodec import NativeCodec, _make_native_transform
from clickhouse_connect.driver.summary import QuerySummary

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext
    from clickhouse_connect.driver.types import Matrix

logger = logging.getLogger(__name__)


class TcpClient(SyncBackendClient):
    _backend: TcpSyncBackend
    _probe_http_protocol = False
    _include_setting_types = True
    _reserved_setting_prefixes = _HTTP_RESERVED_SETTING_PREFIXES
    valid_transport_settings = set(TCP_TRANSPORT_SETTINGS)

    def __init__(
        self,
        host: str,
        port: int = 9000,
        username: str = "default",
        password: str = "",
        database: str | None = None,
        settings: dict[str, Any] | None = None,
        *,
        connect_timeout: float = 10,
        send_receive_timeout: float = 300,
        query_limit: int = 0,
        query_retries: int = 2,
        client_name: str | None = None,
        quota_key: str = "",
        compress: bool | str | None = True,
        secure: bool = False,
        verify: bool | int | str | None = True,
        ca_cert: str | None = None,
        client_cert: str | None = None,
        client_cert_key: str | None = None,
        server_host_name: str | None = None,
        tls_mode: str | None = None,
        native_codec: NativeCodec | None = None,
        tz_source: TzSource | None = None,
        tz_mode: TzMode | None = None,
        show_clickhouse_errors: bool | str | None = None,
        rename_response_column: str | None = None,
    ) -> None:
        compression, response_method, explicit_method = negotiate_tcp_compression(compress)
        ssl_context = None
        if secure:
            verify, _ = _normalize_tls_options(verify, tls_mode)
            ssl_context = _create_ssl_context(verify, ca_cert, client_cert, client_cert_key)
        self._backend = TcpSyncBackend(
            host=host,
            port=port,
            username=username,
            password=password,
            connect_timeout=connect_timeout,
            send_receive_timeout=send_receive_timeout,
            client_name=client_name,
            quota_key=quota_key,
            compression=compression,
            ssl_context=ssl_context,
            server_host_name=server_host_name,
        )
        self._rename_response_column = rename_response_column
        self._initial_settings = settings
        self._transform = _make_native_transform("rust" if native_codec is None else native_codec)
        super().__init__(
            database=database,
            query_limit=query_limit,
            uri=f"{'tcps' if secure else 'tcp'}://{format_uri_host(host)}:{port}",
            query_retries=query_retries,
            server_host_name=server_host_name,
            tz_source=tz_source,
            tz_mode=tz_mode,
            show_clickhouse_errors=show_clickhouse_errors,
            autoconnect=False,
        )
        try:
            self.protocol_version = self._backend.connect()
            self._init_common_settings(self.tz_source)
            if method := tcp_response_method_override(self, response_method, logger, explicit=explicit_method):
                self._backend.set_client_setting(_NETWORK_COMPRESSION_METHOD, method, automatic=not explicit_method)
            for key, value in (settings or {}).items():
                self.set_client_setting(key, value)
            # Apply the validated settings before returning the client.
            self._backend.connect()
        except BaseException:
            self._backend.close()
            raise

    def _apply_init_result(self, result: InitializationResult) -> None:
        self._backend._builtin_settings = result.builtin_settings
        super()._apply_init_result(result)
        self._backend._geometry_collection = self._geometry_collection

    def _query_with_context(self, context: QueryContext) -> QueryResult:
        result = super()._query_with_context(context)
        if context.streaming or result.source is None or result._block_gen is None:
            return result
        try:
            blocks = deque(result._block_gen)
        finally:
            result.close()

        def buffered_blocks() -> Generator[Matrix, None, None]:
            while blocks:
                yield blocks.popleft()

        result._block_gen = buffered_blocks()
        return result

    def _prepare_insert_context(self, context: InsertContext) -> None:
        check_geometry_insert(context, geometry_collection=self._geometry_collection)
        context.protocol_revision = self.protocol_version

    def query_arrow(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> pyarrow.Table:
        raise _unsupported("Arrow queries")

    def query_arrow_stream(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> StreamContext:
        raise _unsupported("Arrow streams")

    def query_df_arrow(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        dataframe_library: str = "pandas",
    ) -> pandas.DataFrame | polars.DataFrame:
        raise _unsupported("Arrow queries")

    def query_df_arrow_stream(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
        dataframe_library: str = "pandas",
    ) -> StreamContext:
        raise _unsupported("Arrow streams")

    def insert_arrow(
        self,
        table: str,
        arrow_table: Any,
        database: str | None = None,
        settings: dict | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        raise _unsupported("Arrow inserts")

    def insert_df_arrow(
        self,
        table: str,
        df: pandas.DataFrame | polars.DataFrame,
        database: str | None = None,
        settings: dict | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        raise _unsupported("Arrow inserts")

    @property
    def show_clickhouse_errors(self) -> ShowClickHouseErrors:
        return self._backend.show_clickhouse_errors

    @show_clickhouse_errors.setter
    def show_clickhouse_errors(self, value: ShowClickHouseErrors | str | None) -> None:
        self._backend.show_clickhouse_errors = coerce_show_clickhouse_errors(value)

    def set_client_setting(self, key: str, value: Any) -> None:
        str_value = self._validate_setting(key, value, common.get_setting("invalid_setting_action"))
        if str_value is not None:
            self._backend.set_client_setting(key, str_value)

    def get_client_setting(self, key: str) -> str | None:
        return self._backend.get_client_setting(key)

    def set_access_token(self, access_token: str) -> None:
        raise NotSupportedError("Token authentication is not supported by the TCP interface. Use the HTTP interface.")
