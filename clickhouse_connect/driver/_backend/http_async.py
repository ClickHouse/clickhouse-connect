"""Asynchronous HTTP transport backend built on aiohttp.

Owns session lifecycle (leases, rotation, drain-on-close), request execution,
retry and auth-refresh policy, ping, and HTTP error handling. During the 1.x
transition the headers and client_settings dicts are shared by reference with
the AsyncClient facade, which must mutate them in place rather than rebinding.
"""

from __future__ import annotations

import asyncio
import gc
import inspect
import io
import json
import logging
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, cast

import aiohttp
from aiohttp.helpers import ceil_timeout

from clickhouse_connect import common
from clickhouse_connect.driver._backend.httpcommon import (
    _classify_request_read_only,
    _read_request_retryable,
    _request_is_read_only,
    auth_failed_ex_code,
    build_http_error,
    build_kill_query,
    columns_only_meta,
    decompress_response,
    ex_header,
    ex_tag_header,
    plan_command_request,
    plan_data_insert_request,
    plan_query_request,
    plan_raw_insert_request,
    plan_raw_query_request,
    pop_cancel_query,
    query_id_header,
    retryable_http_statuses,
    summary_from_headers,
)
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution, QueryRuntime
from clickhouse_connect.driver.common import ShowClickHouseErrors, dict_copy
from clickhouse_connect.driver.exceptions import OperationalError, ProgrammingError
from clickhouse_connect.driver.streaming import start_streaming_response

if TYPE_CHECKING:
    from aiohttp.client_proto import ResponseHandler
    from aiohttp.tracing import Trace

    from clickhouse_connect.driver._backend.contracts import AsyncBackend
    from clickhouse_connect.driver._backend.httpcommon import QueryRequestPlan
    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext
    from clickhouse_connect.driver.query import QueryContext

logger = logging.getLogger(__name__)

_REMOTE_CLOSE_ERRORS = (ConnectionResetError, BrokenPipeError)
_CONNECTION_TIMEOUT_ERROR: type[aiohttp.ServerTimeoutError] | None = getattr(aiohttp, "ConnectionTimeoutError", None)
_SESSION_UNAVAILABLE_ERROR = (
    "Client session is unavailable. Call 'await client._initialize()' before making requests or to reopen a closed client."
)
_SESSION_LOOP_ERROR = (
    "Async client session belongs to a different event loop. Close the client, or dispose its SQLAlchemy engine, in "
    "the owning event loop before transfer when possible. If that loop has already closed, perform cleanup in the "
    "current event loop. Directly reused clients must then call 'await client._initialize()'."
)


def _dispose_late_token_result(future: asyncio.Future[str | Awaitable[str]]) -> None:
    try:
        result = future.result()
    except BaseException:
        return
    if inspect.iscoroutine(result):
        result.close()


def _plan_files(plan: QueryRequestPlan) -> dict[str, Any] | None:
    """Merge a plan's form parts into aiohttp files: file parts first, then
    plain values wrapped as text fields."""
    if plan.form_values is None and plan.form_files is None:
        return None
    if plan.form_values is None:
        return plan.form_files
    files: dict[str, Any] = {}
    if plan.form_files:
        files.update(plan.form_files)
    for key, value in plan.form_values.items():
        files[key] = (None, str(value))
    return files


def _plan_raw_files(plan: QueryRequestPlan) -> dict[str, Any] | None:
    """Merge a raw-query plan's form parts into aiohttp files. Unlike
    _plan_files, the wrapped text parts come first (a bytes query is decoded,
    not str()-coerced), followed by external file parts."""
    if plan.form_values is None:
        return plan.form_files
    files: dict[str, Any] = {}
    for key, value in plan.form_values.items():
        if key == "query":
            files[key] = (None, value if isinstance(value, str) else value.decode())
        else:
            files[key] = (None, str(value))
    if plan.form_files:
        files.update(plan.form_files)
    return files


class SessionLease:
    """An aiohttp.ClientSession with an in-flight request count, so close()
    can wait for outstanding requests to drain before tearing down the session."""

    __slots__ = ("session", "_inflight", "_drained", "_owner_loop")

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self._owner_loop = asyncio.get_running_loop()
        self._inflight = 0
        self._drained = asyncio.Event()
        self._drained.set()

    def acquire(self) -> None:
        self._inflight += 1
        if self._inflight == 1:
            self._drained.clear()

    def release(self) -> None:
        self._inflight -= 1
        if self._inflight == 0:
            self._drained.set()

    async def wait_drained(self) -> None:
        await self._drained.wait()


def _one_shot(fn: Callable[[], None]) -> Callable[[], None]:
    """Returns a wrapper that invokes fn at most once."""
    fired = False

    def call():
        nonlocal fired
        if not fired:
            fired = True
            fn()

    return call


def release_lease(response: aiohttp.ClientResponse | None) -> None:
    if response is None:
        return
    release = getattr(response, "_lease_release", None)
    if release is not None:
        release()


def _owned_session_connector(session: aiohttp.ClientSession) -> aiohttp.BaseConnector | None:
    if not getattr(session, "connector_owner", False):
        return None
    return getattr(session, "connector", None)


def _close_connector_now(connector: aiohttp.BaseConnector | None, _retain: object | None = None) -> None:
    if connector is None or connector.closed:
        return
    close = getattr(connector, "_close", None)
    if close is None:
        logger.warning("aiohttp connector has no synchronous close fallback")
        return
    try:
        close()
    except BaseException:
        logger.warning("Failed to force-close aiohttp connector", exc_info=True)


def _force_close_connector(connector: aiohttp.BaseConnector | None, retain: object | None = None) -> None:
    if connector is None or connector.closed:
        return
    owner_loop = getattr(connector, "_loop", None)
    if owner_loop is not None and owner_loop.is_running():
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is not owner_loop:
            try:
                owner_loop.call_soon_threadsafe(partial(_close_connector_now, connector, retain))
                return
            except RuntimeError:
                pass
    _close_connector_now(connector, retain)


async def _close_session_lease(lease: SessionLease) -> None:
    connector = _owned_session_connector(lease.session)
    try:
        await lease.wait_drained()
        await lease.session.close()
    except BaseException:
        _force_close_connector(connector)
        raise


def _is_async_connection_timeout(error: aiohttp.ClientConnectionError) -> bool:
    if _CONNECTION_TIMEOUT_ERROR is not None:
        return isinstance(error, _CONNECTION_TIMEOUT_ERROR)
    return isinstance(error, aiohttp.ServerTimeoutError) and isinstance(error.__cause__, asyncio.TimeoutError)


def _is_retryable_async_remote_close(error: aiohttp.ClientConnectionError) -> bool:
    if isinstance(error, (aiohttp.ServerTimeoutError, aiohttp.ClientConnectorError, aiohttp.ServerFingerprintMismatch)):
        return False
    if isinstance(error, aiohttp.ServerDisconnectedError):
        return True
    if isinstance(error, _REMOTE_CLOSE_ERRORS):
        return True
    if isinstance(error.__cause__, _REMOTE_CLOSE_ERRORS):
        return True
    return isinstance(error.__context__, _REMOTE_CLOSE_ERRORS)


class _TCPConnector(aiohttp.TCPConnector):
    """Apply the connection deadline after acquiring a pool slot."""

    # This adapter uses aiohttp's private _create_connection and helpers.ceil_timeout hooks.
    async def _create_connection(self, req: aiohttp.ClientRequest, traces: list[Trace], timeout: aiohttp.ClientTimeout) -> ResponseHandler:
        # Include DNS, TLS, and proxy negotiation in the connection budget.
        async with ceil_timeout(timeout.sock_connect, ceil_threshold=timeout.ceil_threshold):
            return await super()._create_connection(req, traces, timeout)


class HttpAsyncBackend:
    capabilities = Capabilities(native_async=True, sessions=True)

    def __init__(
        self,
        *,
        url: str,
        headers: dict[str, str],
        client_settings: dict[str, str],
        timeout: aiohttp.ClientTimeout,
        connector_kwargs: dict[str, Any],
        ssl_context: Any,
        proxy_url: str | None,
        server_host_name: str | None,
        token_provider: Callable[[], str | Awaitable[str]] | None,
        autogenerate_query_id: bool,
        read_format: str = "Native",
        form_encode_query_params: bool = False,
    ):
        self.url = url
        self._base_url = url if "/" in url.split("://", 1)[-1] else f"{url}/"
        self.headers = headers
        self.client_settings = client_settings
        self.timeout = timeout
        self.connector_kwargs = connector_kwargs
        self.ssl_context = ssl_context
        self.proxy_url = proxy_url
        self.server_host_name = server_host_name
        self.token_provider = token_provider
        self._token_lock = threading.Lock()
        self.autogenerate_query_id = autogenerate_query_id
        self.read_format = read_format
        self.form_encode_query_params = form_encode_query_params
        self.show_clickhouse_errors: ShowClickHouseErrors = True
        self.compression: str | None = None
        self.send_comp_setting = False
        self.send_progress: bool | None = None
        self.progress_interval: str | None = None
        self.session_lease: SessionLease | None = None
        self.session_lock = asyncio.Lock()
        self._retired_session_tasks: set[asyncio.Task[None]] = set()
        self._closing_sessions: set[aiohttp.ClientSession] = set()
        self._closing_sessions_lock = threading.Lock()
        self._active_session: str | None = None
        self._last_pool_reset: float | None = None

    @property
    def session(self) -> aiohttp.ClientSession | None:
        lease = self.session_lease
        return lease.session if lease is not None else None

    @session.setter
    def session(self, value: aiohttp.ClientSession | None) -> None:
        self.session_lease = SessionLease(value) if value is not None else None

    def _new_session(self) -> aiohttp.ClientSession:
        connector = _TCPConnector(**self.connector_kwargs)
        return aiohttp.ClientSession(
            connector=connector,
            timeout=self.timeout,
            headers=self.headers,
            trust_env=False,
            auto_decompress=False,
            skip_auto_headers={"Accept-Encoding"},
        )

    def ensure_session(self) -> None:
        lease = self.session_lease
        if lease is None or lease.session.closed:
            self.session = self._new_session()

    async def _close_retired_session(self, lease: SessionLease) -> None:
        try:
            await _close_session_lease(lease)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("Failed to close retired aiohttp session", exc_info=True)

    def _start_session_close(self, lease: SessionLease, *, retired: bool) -> asyncio.Task[None]:
        connector = _owned_session_connector(lease.session)
        started = False

        if connector is not None:
            with self._closing_sessions_lock:
                self._closing_sessions.add(lease.session)

        async def close_session() -> None:
            nonlocal started
            started = True
            if retired:
                await self._close_retired_session(lease)
            else:
                await _close_session_lease(lease)

        try:
            task = asyncio.create_task(close_session())
        except BaseException:
            if connector is not None:
                with self._closing_sessions_lock:
                    self._closing_sessions.discard(lease.session)
            raise

        def force_close_unstarted(done_task: asyncio.Task[None]) -> None:
            if done_task.cancelled() and not started:
                _force_close_connector(connector, lease.session)
            if connector is not None:
                with self._closing_sessions_lock:
                    self._closing_sessions.discard(lease.session)

        task.add_done_callback(force_close_unstarted)
        return task

    def _retire_session(self, lease: SessionLease) -> None:
        task = self._start_session_close(lease, retired=True)
        self._retired_session_tasks.add(task)
        task.add_done_callback(self._retired_session_tasks.discard)

    async def _rotate_connections(self, *, background: bool) -> None:
        async with self.session_lock:
            old_lease = self.session_lease
            if background and old_lease is None:
                return
            self.session_lease = SessionLease(self._new_session())
            if background and old_lease is not None:
                self._retire_session(old_lease)
        if old_lease is not None and not background:
            await self._start_session_close(old_lease, retired=False)

    async def resolve_token(self) -> str:
        # Run sync providers off the event loop; await async providers.
        # The provider may be called concurrently if multiple requests get a 516 at the same time;
        # it must be safe to invoke in parallel (e.g. if it hits an IdP, consider rate limiting).
        provider = cast(Callable[[], str | Awaitable[str]], self.token_provider)
        result: str | Awaitable[str]
        if inspect.iscoroutinefunction(provider):
            result = provider()
        else:
            future = asyncio.get_running_loop().run_in_executor(None, provider)
            try:
                result = await asyncio.shield(future)
            except asyncio.CancelledError:
                future.add_done_callback(_dispose_late_token_result)
                raise
        if inspect.isawaitable(result):
            result = await result
        return result

    def set_access_token(self, access_token: str, *, replacing: str | None = None) -> None:
        with self._token_lock:
            auth_header = self.headers.get("Authorization", "")
            if replacing is not None and auth_header != replacing:
                return
            if auth_header and not auth_header.startswith("Bearer"):
                raise ProgrammingError("Cannot set access token when a different auth type is used")
            self.headers["Authorization"] = f"Bearer {access_token}"
            if self.session:
                self.session.headers["Authorization"] = f"Bearer {access_token}"

    async def error_handler(self, response: aiohttp.ClientResponse, retried: bool = False):
        """
        Handles HTTP errors. Tries to be robust and provide maximum context.
        """
        try:
            full_body = ""
            try:
                raw_body = await response.read()
                encoding = response.headers.get("Content-Encoding")
                loop = asyncio.get_running_loop()

                def decompress_and_decode():
                    decompressed = decompress_response(raw_body, encoding) if encoding else raw_body
                    return decompressed.decode(errors="backslashreplace")

                full_body = await loop.run_in_executor(None, decompress_and_decode)
            except Exception:
                logger.warning("Failed to read error response body", exc_info=True)
        finally:
            response.close()
        raise build_http_error(
            response.status,
            response.headers.get(ex_header),
            full_body,
            self.show_clickhouse_errors,
            self.url,
            retried,
        ) from None

    async def _cancel_session_query(self, query_id: str) -> None:
        """Cancel an in-flight session query via a sessionless KILL QUERY ... SYNC request."""
        lease = self.session_lease
        if lease is None or lease.session.closed:
            return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if lease._owner_loop is not running_loop:
            return
        async with self.session_lock:
            lease = self.session_lease
            if lease is None or lease.session.closed or lease._owner_loop is not running_loop:
                return
            session = lease.session
            lease.acquire()
        try:
            req_headers = dict_copy(self.headers)
            request_kwargs: dict[str, Any] = {
                "method": "POST",
                "url": self._base_url,
                "data": build_kill_query(query_id),
                "headers": req_headers,
                "timeout": aiohttp.ClientTimeout(total=5.0),
            }
            if self.proxy_url:
                request_kwargs["proxy"] = self.proxy_url
            if self.server_host_name:
                req_headers["Host"] = self.server_host_name
                if self.ssl_context is not None:
                    request_kwargs["ssl"] = self.ssl_context
                    request_kwargs["server_hostname"] = self.server_host_name
            response = await session.request(**request_kwargs)
            try:
                await response.read()
            finally:
                response.close()
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
            logger.debug("Failed to cancel query %s", query_id, exc_info=True)
        finally:
            lease.release()

    async def _read_body(self, response: aiohttp.ClientResponse) -> bytes:
        """Read a full response body, reporting a connection lost mid-body as OperationalError like request()."""
        try:
            return await response.read()
        except asyncio.CancelledError:
            if not response.closed:
                response.close()
            cancel_query = pop_cancel_query(response)
            if cancel_query is not None:
                await cancel_query()
            raise
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            if isinstance(e, (asyncio.TimeoutError, aiohttp.ServerTimeoutError)):
                if not response.closed:
                    response.close()
                cancel_query = pop_cancel_query(response)
                if cancel_query is not None:
                    await cancel_query()
            if self.show_clickhouse_errors is True:
                raise OperationalError(f"Network Error: {str(e)}") from e
            logger.warning("Unexpected aiohttp transport error", exc_info=True)
            raise OperationalError("Network Error") from e

    async def execute_query(self, context: QueryContext, runtime: QueryRuntime, prepped_query: str | bytes) -> QueryExecution:
        """Execute a query context, returning either a started streaming byte
        source or the column metadata from a columns-only probe."""
        context.show_clickhouse_errors = self.show_clickhouse_errors
        plan = plan_query_request(
            context,
            runtime,
            form_encode_query_params=self.form_encode_query_params,
            compression=self.compression,
            send_comp_setting=self.send_comp_setting,
            read_format=self.read_format,
            prepped_query=prepped_query,
        )
        files = _plan_files(plan)
        if plan.columns_only:
            response = await self.request(
                plan.body,
                plan.params,
                plan.headers,
                files=files,
                retries=runtime.retries,
                retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.client_settings, files),
            )
            try:
                body = await self._read_body(response)
                encoding = response.headers.get("Content-Encoding")
            except BaseException:
                try:
                    response.close()
                except BaseException:
                    logger.warning("Failed to close columns-only response after read error", exc_info=True)
                raise
            finally:
                release_lease(response)
            loop = asyncio.get_running_loop()

            def decompress_and_parse_json():
                decompressed_body = decompress_response(body, encoding) if encoding else body
                return json.loads(decompressed_body)

            json_result = await loop.run_in_executor(None, decompress_and_parse_json)
            return QueryExecution(columns=columns_only_meta(json_result))
        response = await self.request(
            plan.body,
            plan.params,
            dict_copy(plan.headers, context.transport_settings),
            files=files,
            server_wait=not context.streaming,
            stream=True,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.client_settings, files),
            is_insert=context.is_insert,
        )
        try:
            source = await start_streaming_response(
                response,
                encoding=response.headers.get("Content-Encoding"),
                exception_tag=response.headers.get(ex_tag_header),
            )
        except BaseException:
            try:
                response.close()
            except BaseException:
                logger.warning("Failed to close response after streaming startup error", exc_info=True)
            finally:
                release_lease(response)
            raise
        return QueryExecution(
            source=source,
            summary=summary_from_headers(response.headers),
            response_tz_name=response.headers.get("X-ClickHouse-Timezone"),
        )

    async def execute_data_insert(
        self,
        context: InsertContext,
        runtime: QueryRuntime,
        body: Any,
        retry_body: Callable[[], Awaitable[Any]],
    ) -> dict[str, Any]:
        """Send a built insert payload, returning the response summary."""
        plan = plan_data_insert_request(context, runtime)
        response = await self.request(
            body,
            plan.params,
            headers=plan.headers,
            server_wait=False,
            retry_body=retry_body,
            retryable=runtime.retryable,
            is_insert=True,
        )
        try:
            # close() drops the connection of an unfinished response.
            content = await self._read_body(response)
            logger.debug("Context insert response code: %d, content: %s", response.status, content)
            return summary_from_headers(response.headers)
        finally:
            response.close()
            release_lease(response)

    async def execute_raw_insert(
        self,
        table: str | None,
        column_names: Sequence[str] | None,
        insert_block: Any,
        fmt: str,
        compression: str | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> dict[str, Any]:
        """Send a raw insert payload, returning the response summary."""
        plan = plan_raw_insert_request(table, column_names, insert_block, fmt, compression, runtime, transport_settings)
        response = await self.request(plan.body, plan.params, plan.headers, server_wait=False, retryable=runtime.retryable, is_insert=True)
        try:
            # close() drops the connection of an unfinished response.
            content = await self._read_body(response)
            logger.debug("Raw insert response code: %d, content: %s", response.status, content)
            return summary_from_headers(response.headers)
        finally:
            response.close()
            release_lease(response)

    async def execute_raw_query(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> bytes:
        """Execute an already-bound raw query, returning the decompressed response body."""
        plan = plan_raw_query_request(final_query, bind_params, external_data, runtime, self.form_encode_query_params, transport_settings)
        files = _plan_raw_files(plan)
        response = await self.request(
            plan.body,
            plan.params,
            headers=plan.headers,
            files=files,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.client_settings, files),
        )
        try:
            response_data = await self._read_body(response)
            encoding = response.headers.get("Content-Encoding")
        finally:
            release_lease(response)
        if encoding:
            loop = asyncio.get_running_loop()
            response_data = await loop.run_in_executor(None, decompress_response, response_data, encoding)
        return response_data

    async def execute_raw_stream(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> aiohttp.ClientResponse:
        """Execute an already-bound raw query, returning the streaming response."""
        plan = plan_raw_query_request(final_query, bind_params, external_data, runtime, self.form_encode_query_params, transport_settings)
        files = _plan_raw_files(plan)
        return await self.request(
            plan.body,
            plan.params,
            headers=plan.headers,
            files=files,
            stream=True,
            server_wait=False,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.client_settings, files),
        )

    async def execute_command(
        self,
        bound_cmd: str | bytes,
        bind_params: dict[str, str],
        data: str | bytes | None,
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> CommandExecution:
        """Execute an already-bound command, returning its decompressed body and summary."""
        plan = plan_command_request(bound_cmd, bind_params, data, external_data, runtime, transport_settings)
        response = await self.request(
            plan.payload,
            plan.params,
            plan.headers,
            files=plan.form_files,
            method=plan.method,
            server_wait=False,
            retryable=_read_request_retryable(runtime.retryable, plan.payload, plan.params, self.client_settings, plan.form_files),
        )
        try:
            body = await self._read_body(response)
            encoding = response.headers.get("Content-Encoding")
            summary = summary_from_headers(response.headers)
            result_format = response.headers.get("X-ClickHouse-Format")
        finally:
            release_lease(response)
        if body and encoding:
            loop = asyncio.get_running_loop()
            body = await loop.run_in_executor(None, decompress_response, body, encoding)
        return CommandExecution(body=body, summary=summary, result_format=result_format)

    async def request(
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
        retryable: bool | None = None,
        is_insert: bool = False,
    ) -> aiohttp.ClientResponse:
        lease = self.session_lease
        if lease is None or lease.session.closed:
            raise ProgrammingError(_SESSION_UNAVAILABLE_ERROR)
        if lease._owner_loop is not asyncio.get_running_loop():
            raise ProgrammingError(_SESSION_LOOP_ERROR)

        reset_seconds = common.get_setting("max_connection_age")
        if reset_seconds:
            now = time.time()
            if self._last_pool_reset is None:
                self._last_pool_reset = now
            elif self._last_pool_reset < now - reset_seconds:
                # Stamp before await so concurrent callers don't all queue redundant resets.
                self._last_pool_reset = now
                logger.debug("connection expiration - resetting connection pool")
                await self._rotate_connections(background=True)

        final_params = dict_copy(self.client_settings, params)
        if retryable is None:
            retryable = _request_is_read_only(data, final_params, files)
        if server_wait:
            final_params.setdefault("wait_end_of_query", "1")
        if self.send_progress:
            final_params.setdefault("send_progress_in_http_headers", "1")
        if self.progress_interval:
            final_params.setdefault("http_headers_progress_interval_ms", self.progress_interval)
        if self.autogenerate_query_id and "query_id" not in final_params:
            final_params["query_id"] = str(uuid.uuid4())

        req_headers = dict_copy(self.headers, headers)
        if self.server_host_name:
            req_headers["Host"] = self.server_host_name
        query_session = final_params.get("session_id")
        query_id = final_params.get("query_id")
        attempts = 0
        auth_retried = False
        connection_timeout_retried = False

        while True:
            attempts += 1

            if query_session:
                if query_session == self._active_session:
                    raise ProgrammingError(
                        "Attempt to execute concurrent queries within the same session. "
                        "Please use a separate client instance per concurrent query."
                    )
                self._active_session = query_session

            # Snapshot+acquire under lock so close_connections() can't pass the
            # drain check between our session read and our refcount increment.
            async with self.session_lock:
                lease = self.session_lease
                if lease is None or lease.session.closed:
                    if query_session:
                        self._active_session = None
                    raise ProgrammingError(_SESSION_UNAVAILABLE_ERROR)
                if lease._owner_loop is not asyncio.get_running_loop():
                    if query_session:
                        self._active_session = None
                    raise ProgrammingError(_SESSION_LOOP_ERROR)
                session = lease.session
                lease.acquire()
            lease_released = False
            try:
                # Construct full URL (aiohttp doesn't have base_url)
                url = self._base_url
                request_kwargs = {"method": method, "url": url, "params": final_params, "headers": req_headers}
                if self.server_host_name and self.ssl_context is not None:
                    request_kwargs["ssl"] = self.ssl_context
                    request_kwargs["server_hostname"] = self.server_host_name
                if self.proxy_url:
                    request_kwargs["proxy"] = self.proxy_url
                replayable_form = True
                if files:
                    # IMPORTANT: Must set content_type on text fields to force multipart/form-data encoding
                    # Without content_type, aiohttp uses application/x-www-form-urlencoded
                    form = aiohttp.FormData()
                    for field_name, field_value in files.items():
                        if isinstance(field_value, tuple):
                            if field_value[0] is None:
                                form.add_field(field_name, str(field_value[1]), content_type="text/plain")
                            else:
                                filename = field_value[0]
                                file_data = field_value[1]
                                replayable_form = replayable_form and isinstance(file_data, (str, bytes, bytearray, memoryview))
                                if isinstance(file_data, (bytes, bytearray, memoryview)):
                                    file_data = io.BytesIO(file_data)
                                content_type = field_value[2] if len(field_value) > 2 else None
                                form.add_field(field_name, file_data, filename=filename, content_type=content_type)
                        else:
                            replayable_form = replayable_form and isinstance(field_value, (str, bytes, bytearray, memoryview))
                            form.add_field(field_name, field_value, content_type="text/plain")
                    request_kwargs["data"] = form
                elif isinstance(data, (bytes, bytearray, memoryview)):
                    request_kwargs["data"] = io.BytesIO(data)
                elif isinstance(data, str):
                    request_kwargs["data"] = io.BytesIO(data.encode())
                else:
                    request_kwargs["data"] = data

                response = await session.request(**request_kwargs)
                error_code = response.headers.get(ex_header)
                if 200 <= response.status < 300 and not error_code:
                    # Caller releases lease after consuming the body.
                    response._lease_release = _one_shot(lease.release)  # type: ignore[attr-defined]
                    if query_session and query_id:
                        response._cancel_query = partial(self._cancel_session_query, query_id)  # type: ignore[attr-defined]
                    lease_released = True
                    return response

                refresh_write_token = False
                if error_code == auth_failed_ex_code:
                    read_only = False if is_insert else _classify_request_read_only(data, final_params, files)
                    retryable = retryable and replayable_form and read_only is True
                if response.status in retryable_http_statuses:
                    if retryable and attempts <= retries:
                        logger.debug("Retrying request with status code %s (attempt %s/%s)", response.status, attempts, retries + 1)
                        await asyncio.sleep(0.1 * attempts)
                        response.close()
                        continue
                    await self.error_handler(response, retried=True)
                elif (
                    self.token_provider
                    and error_code == auth_failed_ex_code
                    and query_id_header not in response.headers
                    and not auth_retried
                ):
                    if retryable:
                        response.close()
                        self.set_access_token(await self.resolve_token())
                        req_headers["Authorization"] = self.headers["Authorization"]
                        auth_retried = True
                        logger.debug("Retrying read with refreshed token")
                        continue
                    refresh_write_token = read_only is False and req_headers.get("Authorization") == self.headers.get("Authorization")
                try:
                    await self.error_handler(response)
                except Exception:
                    if refresh_write_token:
                        try:
                            self.set_access_token(await self.resolve_token(), replacing=req_headers.get("Authorization", ""))
                        except Exception:
                            logger.warning("Token refresh failed after a write returned 516")
                    raise

            except aiohttp.ClientConnectionError as e:
                msg = str(e)
                if not session.closed and _is_async_connection_timeout(e):
                    # A redirect may consume the body before a later connection times out.
                    if not connection_timeout_retried and (
                        retry_body is not None or data is None or isinstance(data, (bytes, bytearray, str, dict))
                    ):
                        connection_timeout_retried = True
                        # The one connect retry does not consume the request retry budget.
                        attempts -= 1
                        if retry_body is not None:
                            data = await retry_body()
                        logger.debug("Retrying after connection timeout (attempt 1/2)")
                        await asyncio.sleep(0.1)
                        continue
                elif retryable and not session.closed and _is_retryable_async_remote_close(e):
                    # A remote close can occur after execution. Only replay eligible operations.
                    max_attempts = max(2, retries + 1)
                    if attempts < max_attempts:
                        if retry_body is not None:
                            data = await retry_body()
                            logger.debug("Retrying after connection error with rebuilt body (attempt %s/%s)", attempts, max_attempts)
                            await asyncio.sleep(0.1 * attempts)
                            continue
                        if data is None or isinstance(data, (bytes, bytearray, str, dict)):
                            logger.debug("Retrying after connection error from remote host (attempt %s/%s)", attempts, max_attempts)
                            await asyncio.sleep(0.1 * attempts)
                            continue
                logger.debug("Not retrying aiohttp connection error type=%s", type(e).__name__)
                if query_session and query_id and isinstance(e, aiohttp.ServerTimeoutError) and not _is_async_connection_timeout(e):
                    await self._cancel_session_query(query_id)
                if self.show_clickhouse_errors is True:
                    raise OperationalError(f"Network Error: {msg}") from e
                logger.warning("Unexpected aiohttp connection error", exc_info=True)
                raise OperationalError("Network Error") from e

            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                if query_session and query_id and isinstance(e, (asyncio.TimeoutError, aiohttp.ServerTimeoutError)):
                    await self._cancel_session_query(query_id)
                if self.show_clickhouse_errors is True:
                    raise OperationalError(f"Network Error: {str(e)}") from e
                logger.warning("Unexpected aiohttp transport error", exc_info=True)
                raise OperationalError("Network Error") from e

            except asyncio.CancelledError:
                if query_session and query_id:
                    await self._cancel_session_query(query_id)
                raise

            finally:
                if not lease_released:
                    lease.release()
                if query_session:
                    self._active_session = None

    async def ping(self, timeout: float | None = None) -> bool:
        if timeout is not None and not timeout > 0:
            raise ProgrammingError("ping timeout must be greater than zero")
        lease = self.session_lease
        if lease is None or lease.session.closed:
            return False
        if lease._owner_loop is not asyncio.get_running_loop():
            logger.debug("ping skipped because the async client session belongs to a different event loop")
            return False
        async with self.session_lock:
            lease = self.session_lease
            if lease is None or lease.session.closed:
                return False
            if lease._owner_loop is not asyncio.get_running_loop():
                logger.debug("ping skipped because the async client session belongs to a different event loop")
                return False
            session = lease.session
            lease.acquire()
        try:
            url = f"{self.url.rstrip('/')}/ping"
            request_timeout = aiohttp.ClientTimeout(total=3.0 if timeout is None else timeout)
            get_kwargs: dict[str, Any] = {"timeout": request_timeout}
            if self.proxy_url:
                get_kwargs["proxy"] = self.proxy_url
            if self.server_host_name:
                get_kwargs["headers"] = {"Host": self.server_host_name}
                if self.ssl_context is not None:
                    get_kwargs["ssl"] = self.ssl_context
                    get_kwargs["server_hostname"] = self.server_host_name
            async with session.get(url, **get_kwargs) as response:
                await response.read()
                return 200 <= response.status < 300
        except (aiohttp.ClientError, asyncio.TimeoutError):
            logger.debug("ping failed", exc_info=True)
            return False
        finally:
            lease.release()

    async def close(self) -> None:
        lease = self.session_lease
        if self._retired_session_tasks or (lease is not None and lease._inflight):
            # Finalize streams dropped in reference cycles or, on free-threaded builds, off their owner thread.
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                self.force_close()
                raise
            gc.collect()
        async with self.session_lock:
            old_lease = self.session_lease
            self.session_lease = None
            retired_tasks = tuple(self._retired_session_tasks)
        cleanup_tasks = list(retired_tasks)
        foreground_task = None
        if old_lease is not None:
            foreground_task = self._start_session_close(old_lease, retired=False)
            cleanup_tasks.append(foreground_task)
        if cleanup_tasks:
            await asyncio.gather(*cleanup_tasks, return_exceptions=True)
        if foreground_task is not None:
            # Shared retired tasks may be cancelled by another close caller. Only
            # this caller's foreground cleanup result is authoritative here.
            foreground_task.result()

    def force_close(self) -> None:
        lease = self.session_lease
        self.session_lease = None
        sessions = {lease.session} if lease is not None else set()
        with self._closing_sessions_lock:
            sessions.update(self._closing_sessions)
        for session in sessions:
            _force_close_connector(_owned_session_connector(session), session)

    async def close_connections(self) -> None:
        """Rotate the connection pool: new requests use a fresh session; in-flight
        requests keep using the old session until they complete, then it's closed."""
        await self._rotate_connections(background=False)


if TYPE_CHECKING:

    def _contract_conformance(backend: HttpAsyncBackend) -> AsyncBackend:
        return backend
