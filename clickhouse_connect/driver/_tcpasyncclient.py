"""Asynchronous client for the native TCP interface."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from clickhouse_connect import common
from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver._backend.tcp_async import TcpAsyncBackend
from clickhouse_connect.driver._backend.tcpcommon import (
    _NETWORK_COMPRESSION_METHOD,
    TCP_TRANSPORT_SETTINGS,
    _unsupported,
    negotiate_tcp_compression,
    tcp_response_method_override,
)
from clickhouse_connect.driver._backend.tcpinsert import check_geometry_insert
from clickhouse_connect.driver.client import _HTTP_RESERVED_SETTING_PREFIXES
from clickhouse_connect.driver.common import ShowClickHouseErrors, StreamContext, coerce_show_clickhouse_errors, format_uri_host
from clickhouse_connect.driver.exceptions import NotSupportedError
from clickhouse_connect.driver.httputil import _create_ssl_context, _normalize_tls_options
from clickhouse_connect.driver.query import TzMode, TzSource
from clickhouse_connect.driver.rustcodec import NativeCodec, _make_native_transform
from clickhouse_connect.driver.summary import QuerySummary

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext

logger = logging.getLogger(__name__)


class TcpAsyncClient(AsyncBackendClient):
    """Native TCP client for use from its owning event loop."""

    _response_read_ahead = False
    _backend: TcpAsyncBackend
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
        compression, self._response_method, self._explicit_response_method = negotiate_tcp_compression(compress)
        ssl_context = None
        if secure:
            verify, _ = _normalize_tls_options(verify, tls_mode)
            ssl_context = _create_ssl_context(verify, ca_cert, client_cert, client_cert_key)
        backend = TcpAsyncBackend(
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
        super().__init__(
            backend,
            _make_native_transform("rust" if native_codec is None else native_codec),
            settings=settings,
            rename_response_column=rename_response_column,
            database=database,
            query_limit=query_limit,
            uri=f"{'tcps' if secure else 'tcp'}://{format_uri_host(host)}:{port}",
            query_retries=query_retries,
            server_host_name=server_host_name,
            tz_source=tz_source,
            tz_mode=tz_mode,
            show_clickhouse_errors=show_clickhouse_errors,
        )

    async def _initialize_common(self) -> None:
        self.protocol_version = await self._backend.connect()
        await super()._initialize_common()
        await self._backend.connect()

    def _apply_init_result(self, result: InitializationResult) -> None:
        self._backend._builtin_settings = result.builtin_settings
        super()._apply_init_result(result)
        self._backend._geometry_collection = self._geometry_collection
        if method := tcp_response_method_override(self, self._response_method, logger, explicit=self._explicit_response_method):
            self._backend.set_client_setting(_NETWORK_COMPRESSION_METHOD, method, automatic=not self._explicit_response_method)

    def _prepare_insert_context(self, context: InsertContext) -> None:
        check_geometry_insert(context, geometry_collection=self._geometry_collection)
        context.protocol_revision = self.protocol_version

    async def query_arrow(
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> pyarrow.Table:
        raise _unsupported("Arrow queries")

    async def query_arrow_stream(  # type: ignore[override]  # AsyncBackendClient overrides synchronous Client.
        self,
        query: str,
        parameters: Sequence | dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        use_strings: bool | None = None,
        external_data: ExternalData | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> StreamContext:
        raise _unsupported("Arrow streams")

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
        raise _unsupported("Arrow queries")

    async def query_df_arrow_stream(  # type: ignore[override]  # AsyncBackendClient overrides synchronous Client.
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

    async def insert_arrow(  # type: ignore[override]  # AsyncBackendClient overrides synchronous Client.
        self,
        table: str,
        arrow_table: Any,
        database: str | None = None,
        settings: dict | None = None,
        transport_settings: dict[str, str] | None = None,
    ) -> QuerySummary:
        raise _unsupported("Arrow inserts")

    async def insert_df_arrow(  # type: ignore[override]  # AsyncBackendClient overrides synchronous Client.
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
