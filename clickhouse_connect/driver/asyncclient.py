"""Asynchronous HTTP client."""

from __future__ import annotations

import asyncio
import logging
import sys
import uuid
from base64 import b64encode
from collections.abc import Awaitable, Callable
from typing import Any, cast

import aiohttp

from clickhouse_connect import common
from clickhouse_connect.driver import httputil
from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient
from clickhouse_connect.driver._backend.http_async import (
    HttpAsyncBackend,
    _force_close_connector,
    _owned_session_connector,
    release_lease,
)
from clickhouse_connect.driver._backend.httpcommon import (
    add_integration_tag,
    apply_http_server_settings,
    auth_failed_ex_code,  # noqa: F401  (compatibility re-export)
    columns_only_re,  # noqa: F401  (compatibility re-export)
    decompress_response,  # noqa: F401  (compatibility re-export)
    ex_header,  # noqa: F401  (compatibility re-export)
    ex_tag_header,
    negotiate_compression,
    pop_cancel_query,
)
from clickhouse_connect.driver._backend.models import QueryRuntime
from clickhouse_connect.driver.binding import use_form_encoding  # noqa: F401  (compatibility re-export)
from clickhouse_connect.driver.client import _HTTP_RESERVED_SETTING_NAMES, _HTTP_RESERVED_SETTING_PREFIXES
from clickhouse_connect.driver.common import (
    ShowClickHouseErrors,
    StreamContext,
    coerce_show_clickhouse_errors,
    dict_copy,  # noqa: F401  (compatibility re-export)
    format_uri_host,
)
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.external import ExternalData
from clickhouse_connect.driver.insert import InsertContext  # noqa: F401  (compatibility re-export)
from clickhouse_connect.driver.query import (
    QueryContext,  # noqa: F401  (compatibility re-export)
    QueryResult,  # noqa: F401  (compatibility re-export)
    TzMode,
    TzSource,
)
from clickhouse_connect.driver.rustcodec import NativeCodec, _make_native_transform
from clickhouse_connect.driver.streaming import (
    StreamingResponseSource,
    _drain_buffered_chunks,
    _run_on_loop,
    _schedule_cancel_query,
    _watch_stream,
    start_streaming_response,
)
from clickhouse_connect.driver.summary import QuerySummary  # noqa: F401  (compatibility re-export)
from clickhouse_connect.driver.transform import NativeTransform
from clickhouse_connect.driver.types import Closable

logger = logging.getLogger(__name__)


class BytesSource:
    """Wrapper to make bytes compatible with ResponseBuffer expectations."""

    def __init__(self, data: bytes):
        self.data = data
        self.gen = self._make_generator()

    def _make_generator(self):
        yield self.data

    def close(self):
        """No-op close method for compatibility."""


class AsyncClient(AsyncBackendClient):
    _backend: HttpAsyncBackend

    valid_transport_settings = {
        "database",
        "buffer_size",
        "session_id",
        "compress",
        "decompress",
        "session_timeout",
        "session_check",
        "query_id",
        "quota_key",
        "wait_end_of_query",
        "client_protocol_version",
        "role",
    }
    optional_transport_settings = {
        "send_progress_in_http_headers",
        "http_headers_progress_interval_ms",
        "enable_http_compression",
    }
    _reserved_setting_names = set(_HTTP_RESERVED_SETTING_NAMES)
    _reserved_setting_prefixes = _HTTP_RESERVED_SETTING_PREFIXES

    def __init__(
        self,
        interface: str,
        host: str,
        port: int,
        username: str | None = None,
        password: str | None = None,
        database: str | None = None,
        access_token: str | None = None,
        token_provider: Callable[[], str | Awaitable[str]] | None = None,
        compress: bool | str = True,
        connect_timeout: float = 10,
        send_receive_timeout: float = 300,
        client_name: str | None = None,
        verify: bool | int | str | None = True,
        ca_cert: str | None = None,
        client_cert: str | None = None,
        client_cert_key: str | None = None,
        http_proxy: str | None = None,
        https_proxy: str | None = None,
        server_host_name: str | None = None,
        tls_mode: str | None = None,
        proxy_path: str = "",
        connector_limit: int = 100,
        connector_limit_per_host: int = 20,
        keepalive_timeout: float = 30.0,
        session_id: str | None = None,
        settings: dict[str, Any] | None = None,
        query_limit: int = 0,
        query_retries: int = 2,
        tz_source: TzSource | None = None,
        tz_mode: TzMode | None = None,
        show_clickhouse_errors: bool | str | None = None,
        autogenerate_session_id: bool | None = None,
        autogenerate_query_id: bool | None = None,
        form_encode_query_params: bool = False,
        rename_response_column: str | None = None,
        headers: dict[str, str] | None = None,
        native_codec: NativeCodec | None = None,
        *,
        dedicated_pool: bool = False,
    ):
        """
        Async HTTP Client using aiohttp. Initialization is handled via _initialize().
        dedicated_pool is accepted for compatibility; each client owns its connector.
        """
        proxy_path = proxy_path.lstrip("/")
        if proxy_path:
            proxy_path = "/" + proxy_path
        self.uri = f"{interface}://{format_uri_host(host)}:{port}{proxy_path}"
        self.url = self.uri
        self.headers = {}

        if interface == "https":
            verify, tls_mode = httputil._normalize_tls_options(verify, tls_mode)

        # The initial token from token_provider is resolved in _initialize()

        # Auth headers follow the sync client: mutual TLS headers are set
        # independently, and a bearer token wins over basic auth.
        if client_cert and (tls_mode is None or tls_mode == "mutual"):
            if not username:
                raise ProgrammingError("username parameter is required for Mutual TLS authentication")
            self.headers["X-ClickHouse-User"] = username
            self.headers["X-ClickHouse-SSL-Certificate-Auth"] = "on"
        if access_token:
            self.headers["Authorization"] = f"Bearer {access_token}"
        elif (not client_cert or tls_mode in ("strict", "proxy")) and username:
            credentials = b64encode(f"{username}:{password}".encode()).decode()
            self.headers["Authorization"] = f"Basic {credentials}"

        self.headers["User-Agent"] = common.build_client_name(client_name, mode="async")
        # Prevent aiohttp from automatically requesting compressed responses
        # We'll manually set Accept-Encoding when compression is desired
        self.headers["Accept-Encoding"] = "identity"
        self._send_receive_timeout = send_receive_timeout

        connect_timeout_val = float(connect_timeout) if connect_timeout is not None else None
        send_receive_timeout_val = float(send_receive_timeout) if send_receive_timeout is not None else None

        self._timeout = aiohttp.ClientTimeout(
            total=None,
            connect=None,
            sock_connect=connect_timeout_val,
            sock_read=send_receive_timeout_val,
        )
        connector_limit_per_host = min(connector_limit_per_host, connector_limit)

        proxy_url = None
        if http_proxy:
            if not http_proxy.startswith("http://") and not http_proxy.startswith("https://"):
                proxy_url = f"http://{http_proxy}"
            else:
                proxy_url = http_proxy
        elif https_proxy:
            if not https_proxy.startswith("http://") and not https_proxy.startswith("https://"):
                proxy_url = f"http://{https_proxy}"
            else:
                proxy_url = https_proxy
        else:
            scheme = "https" if self.url.startswith("https://") else "http"
            env_proxy = httputil.check_env_proxy(scheme, host, port)
            if env_proxy:
                if not env_proxy.startswith("http://") and not env_proxy.startswith("https://"):
                    proxy_url = f"http://{env_proxy}"
                else:
                    proxy_url = env_proxy

        ssl_context = None
        if interface == "https":
            ssl_context = httputil._create_ssl_context(verify, ca_cert, client_cert, client_cert_key)

        connector_kwargs: dict[str, Any] = {
            "limit": connector_limit,
            "limit_per_host": connector_limit_per_host,
            "keepalive_timeout": keepalive_timeout,
            "force_close": False,
            "ssl": ssl_context,
        }
        # enable_cleanup_closed is only needed for Python < 3.12.7 or == 3.13.0
        # The underlying SSL connection leak was fixed in 3.12.7 and 3.13.1+
        # https://github.com/python/cpython/pull/118960
        if sys.version_info < (3, 12, 7) or sys.version_info[:3] == (3, 13, 0):
            connector_kwargs["enable_cleanup_closed"] = True

        transform = _make_native_transform(native_codec)
        client_settings: dict[str, str] = {}
        self._reported_libs: set[str] = set()
        if headers:
            self.headers.update(headers)
        if not isinstance(transform, NativeTransform):
            # The codec is a client-level choice, so the tag is applied at construction rather than per call.
            add_integration_tag(self.headers, self._reported_libs, "clickhouse-connect-core")

        # Store aiohttp-specific params for deferred initialization
        self._compress_param = compress
        self._session_id_param = session_id
        self._autogenerate_session_id_param = autogenerate_session_id

        # The backend owns transport state. The headers and client_settings
        # dicts are shared by reference with this facade, so they are mutated
        # in place, never rebound.
        backend = HttpAsyncBackend(
            url=self.url,
            headers=self.headers,
            client_settings=client_settings,
            timeout=self._timeout,
            connector_kwargs=connector_kwargs,
            ssl_context=ssl_context,
            proxy_url=proxy_url,
            server_host_name=server_host_name,
            token_provider=token_provider,
            autogenerate_query_id=(common.get_setting("autogenerate_query_id") if autogenerate_query_id is None else autogenerate_query_id),
            read_format="Native",
            form_encode_query_params=form_encode_query_params,
        )

        super().__init__(
            backend,
            transform,
            settings=settings,
            client_settings=client_settings,
            rename_response_column=rename_response_column,
            database=database,
            query_limit=query_limit,
            uri=self.uri,
            query_retries=query_retries,
            server_host_name=server_host_name,
            tz_source=tz_source,
            tz_mode=tz_mode,
            show_clickhouse_errors=show_clickhouse_errors,
        )

    @property
    def _session(self) -> aiohttp.ClientSession | None:
        return self._backend.session

    @_session.setter
    def _session(self, value: aiohttp.ClientSession | None) -> None:
        self._backend.session = value

    @property
    def show_clickhouse_errors(self) -> ShowClickHouseErrors:
        return self._backend.show_clickhouse_errors

    @show_clickhouse_errors.setter
    def show_clickhouse_errors(self, value: ShowClickHouseErrors | str | None) -> None:
        self._backend.show_clickhouse_errors = coerce_show_clickhouse_errors(value)

    @property
    def _autogenerate_query_id(self) -> bool:
        return self._backend.autogenerate_query_id

    @_autogenerate_query_id.setter
    def _autogenerate_query_id(self, value: bool) -> None:
        self._backend.autogenerate_query_id = value

    @property
    def _token_provider(self) -> Callable[[], str | Awaitable[str]] | None:
        return self._backend.token_provider

    @property
    def _proxy_url(self) -> str | None:
        return self._backend.proxy_url

    @property
    def form_encode_query_params(self) -> bool:
        return self._backend.form_encode_query_params

    @form_encode_query_params.setter
    def form_encode_query_params(self, value: bool) -> None:
        self._backend.form_encode_query_params = value

    @property
    def _read_format(self) -> str:
        return self._backend.read_format

    @_read_format.setter
    def _read_format(self, value: str) -> None:
        self._backend.read_format = value

    @property
    def compression(self) -> str | None:  # type: ignore[override]
        return self._backend.compression

    @compression.setter
    def compression(self, value: str | None) -> None:
        self._backend.compression = value

    async def _initialize(self) -> None:
        """
        Async equivalent of Client._init_common_settings.
        Fetches server version, timezone, and settings.
        """
        async with self._init_lock:
            if self._initialized:
                self._backend.ensure_session()
                return

            self._backend.ensure_session()
            try:
                if self._token_provider:
                    self.set_access_token(await self._resolve_token())

                await self._initialize_common()

                compression, write_compression = negotiate_compression(self._compress_param)
                if write_compression:
                    self.write_compression = write_compression

                session_id = self._session_id_param
                autogenerate_session_id = self._autogenerate_session_id_param

                if autogenerate_session_id is None:
                    autogenerate_session_id = common.get_setting("autogenerate_session_id")

                if session_id:
                    self.set_client_setting("session_id", session_id)
                elif self.get_client_setting("session_id"):
                    pass
                elif autogenerate_session_id:
                    self.set_client_setting("session_id", str(uuid.uuid4()))

                apply_http_server_settings(self, self._backend, compression, self._send_receive_timeout)

                self._initialized = True
            except BaseException:
                session = self._session
                connector = _owned_session_connector(session) if session is not None else None
                try:
                    if session is not None and not session.closed:
                        await session.close()
                except BaseException:
                    _force_close_connector(connector)
                    logger.warning("Failed to close session after AsyncClient initialization error", exc_info=True)
                finally:
                    if self._session is session:
                        self._session = None
                raise

    async def __aenter__(self) -> AsyncClient:
        """Async context manager entry."""
        return await super().__aenter__()

    def _raw_stream_context(self, result: object) -> StreamContext:
        response = cast(aiohttp.ClientResponse, result)
        loop = asyncio.get_running_loop()
        completed = False

        async def byte_iterator():
            nonlocal completed
            try:
                async for chunk in response.content.iter_any():
                    yield chunk
                completed = True
            except Exception:
                for tail_chunk in _drain_buffered_chunks(response):
                    yield tail_chunk
                raise

        class _RawStreamSource(Closable):
            async def aclose(self) -> None:
                try:
                    if not response.closed:
                        response.close()
                    if not completed:
                        cancel_query = pop_cancel_query(response)
                        if cancel_query is not None:
                            await cancel_query()
                finally:
                    release_lease(response)

            def close(self) -> None:
                def cleanup() -> None:
                    try:
                        if not response.closed:
                            response.close()
                        if not completed:
                            cancel_query = pop_cancel_query(response)
                            if cancel_query is not None and not loop.is_closed():
                                _schedule_cancel_query(loop, cancel_query)
                    finally:
                        release_lease(response)

                if not _run_on_loop(loop, cleanup):
                    cleanup()

        source = _RawStreamSource()
        stream = StreamContext(source, byte_iterator())
        stream._abandon = _watch_stream(stream, source)
        return stream

    async def _open_arrow_stream(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> StreamingResponseSource:
        response = await self._backend.execute_raw_stream(final_query, bind_params, external_data, runtime, transport_settings)
        encoding = response.headers.get("Content-Encoding")
        exception_tag = response.headers.get(ex_tag_header)
        return await start_streaming_response(response, encoding=encoding, exception_tag=exception_tag)

    def _check_arrow_insert_ready(self) -> None:
        if self._session is None:
            raise ProgrammingError(
                "Session not initialized. Use 'async with get_async_client(...)' or call 'await client._initialize()' first."
            )

    async def _resolve_token(self) -> str:
        return await self._backend.resolve_token()

    def set_access_token(self, access_token: str) -> None:
        self._backend.set_access_token(access_token)

    def _add_integration_tag(self, name: str):
        """
        Dynamically adds a product (like pandas or sqlalchemy) to the User-Agent string details section.
        """
        new_ua = add_integration_tag(self.headers, self._reported_libs, name)
        if new_ua and self._session:
            self._session.headers["User-Agent"] = new_ua

    async def _error_handler(self, response: aiohttp.ClientResponse, retried: bool = False):
        await self._backend.error_handler(response, retried)

    async def _raw_request(
        self,
        data,
        params,
        headers=None,
        files=None,
        method="POST",
        stream=False,
        server_wait=True,
        retries: int = 0,
        retry_body: Callable[[], Awaitable[Any]] | None = None,
    ) -> aiohttp.ClientResponse:
        return await self._backend.request(
            data,
            params,
            headers=headers,
            files=files,
            method=method,
            stream=stream,
            server_wait=server_wait,
            retries=retries,
            retry_body=retry_body,
        )
