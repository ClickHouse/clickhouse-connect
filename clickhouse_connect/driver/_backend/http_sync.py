"""Synchronous HTTP transport backend built on urllib3.

Owns request execution, retry and auth-refresh policy, pool lifecycle, ping,
and HTTP error handling. During the 1.x transition the headers and params
dicts are shared by reference with the HttpClient facade, which must mutate
them in place rather than rebinding.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlencode

from urllib3 import Timeout
from urllib3.exceptions import HTTPError, MaxRetryError, ReadTimeoutError
from urllib3.poolmanager import PoolManager
from urllib3.response import HTTPResponse

from clickhouse_connect.driver._backend.httpcommon import (
    _classify_request_read_only,
    _read_request_retryable,
    _request_is_read_only,
    auth_failed_ex_code,
    build_http_error,
    build_kill_query,
    columns_only_meta,
    ex_header,
    ex_tag_header,
    plan_command_request,
    plan_data_insert_request,
    plan_query_request,
    plan_raw_insert_request,
    plan_raw_query_request,
    query_id_header,
    retryable_http_statuses,
    summary_from_headers,
)
from clickhouse_connect.driver._backend.models import Capabilities, CommandExecution, QueryExecution, QueryRuntime
from clickhouse_connect.driver.common import ShowClickHouseErrors, dict_copy
from clickhouse_connect.driver.exceptions import OperationalError, ProgrammingError
from clickhouse_connect.driver.httputil import ResponseSource, _close_pool_manager, check_conn_expiration, get_response_data

if TYPE_CHECKING:
    from clickhouse_connect.driver._backend.contracts import SyncBackend
    from clickhouse_connect.driver._backend.httpcommon import QueryRequestPlan
    from clickhouse_connect.driver.external import ExternalData
    from clickhouse_connect.driver.insert import InsertContext
    from clickhouse_connect.driver.query import QueryContext

logger = logging.getLogger(__name__)

_REMOTE_CLOSE_ERRORS = (ConnectionResetError, BrokenPipeError)


class _IncompleteResponseError(HTTPError):
    """The connection closed before the response headers completed."""


def _is_sync_read_timeout(ex: BaseException) -> bool:
    if isinstance(ex, (ReadTimeoutError, TimeoutError)):
        return True
    if isinstance(ex, MaxRetryError) and isinstance(ex.reason, (ReadTimeoutError, TimeoutError)):
        return True
    return False


def _plan_fields(plan: QueryRequestPlan) -> dict[str, Any] | None:
    """Merge a plan's form parts into urllib3 fields: plain values first, then files."""
    if plan.form_values is None and plan.form_files is None:
        return None
    fields: dict[str, Any] = {}
    if plan.form_values:
        fields.update(plan.form_values)
    if plan.form_files:
        fields.update(plan.form_files)
    return fields


class HttpSyncBackend:
    capabilities = Capabilities(native_async=False, sessions=True)

    def __init__(
        self,
        *,
        url: str,
        pool_manager: PoolManager,
        owns_pool_manager: bool,
        headers: dict[str, str],
        params: dict[str, str],
        timeout: Timeout,
        server_host_name: str | None,
        token_provider: Callable[[], str] | None,
        autogenerate_query_id: bool,
        http_retries: int = 1,
        read_format: str = "Native",
        form_encode_query_params: bool = False,
    ):
        self.url = url
        # Normalize the valid but empty path to "/". urllib3 does this for direct
        # requests but preserves it in forwarding-proxy absolute-form, which some
        # proxies reject. Leave an explicit proxy_path untouched.
        self._base_url = url if "/" in url.split("://", 1)[-1] else f"{url}/"
        self.http = pool_manager
        self.owns_pool_manager = owns_pool_manager
        self.headers = headers
        self.params = params
        self.timeout = timeout
        self.server_host_name = server_host_name
        self.token_provider = token_provider
        self._token_lock = threading.Lock()
        self.autogenerate_query_id = autogenerate_query_id
        self.http_retries = http_retries
        self.read_format = read_format
        self.form_encode_query_params = form_encode_query_params
        self.show_clickhouse_errors: ShowClickHouseErrors = True
        self.compression: str | None = None
        self.send_comp_setting = False
        self.send_progress: bool | None = None
        self.progress_interval: str | None = None
        self._active_session: str | None = None

    def _cancel_session_query(self, query_id: str) -> None:
        """Cancel an in-flight session query via a sessionless KILL QUERY ... SYNC request."""
        headers = dict_copy(self.headers)
        kwargs: dict[str, Any] = {
            "body": build_kill_query(query_id),
            "headers": headers,
            "timeout": Timeout(connect=3.0, read=5.0),
            "retries": False,
        }
        if self.server_host_name:
            kwargs["assert_same_host"] = False
            headers["Host"] = self.server_host_name
        try:
            response = cast(PoolManager, self.http).request("POST", self._base_url, **kwargs)
            response.close()
        except Exception:
            logger.debug("Failed to cancel query %s", query_id, exc_info=True)

    def _attach_early_close_cancel(self, response: HTTPResponse, query_id: str) -> None:
        orig_close = response.close
        cancelled = False

        def close_with_cancel() -> None:
            nonlocal cancelled
            early = not cancelled and not response.isclosed()
            cancelled = True
            try:
                orig_close()
            finally:
                if early:
                    self._cancel_session_query(query_id)

        response.close = close_with_cancel  # type: ignore[method-assign]

    def set_access_token(self, access_token: str, *, replacing: str | None = None) -> None:
        with self._token_lock:
            auth_header = self.headers.get("Authorization", "")
            if replacing is not None and auth_header != replacing:
                return
            if auth_header and not auth_header.startswith("Bearer"):
                raise ProgrammingError("Cannot set access token when a different auth type is used")
            self.headers["Authorization"] = f"Bearer {access_token}"

    def error_handler(self, response: HTTPResponse, retried: bool = False) -> None:
        """
        Handles HTTP errors. Tries to be robust and provide maximum context.
        """
        try:
            full_body = ""
            try:
                full_body = get_response_data(response).decode(errors="backslashreplace")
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

    def execute_query(self, context: QueryContext, runtime: QueryRuntime, prepped_query: str | bytes) -> QueryExecution:
        """Execute a query context, returning either a streaming byte source or
        the column metadata from a columns-only probe."""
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
        fields = _plan_fields(plan)
        if plan.columns_only:
            response = self.request(
                plan.body if plan.body is not None else b"",
                plan.params,
                plan.headers,
                retries=runtime.retries,
                retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.params, fields),
                fields=fields,
            )
            return QueryExecution(columns=columns_only_meta(json.loads(response.data)))
        response = self.request(
            plan.body if plan.body is not None else b"",
            plan.params,
            dict_copy(plan.headers, context.transport_settings),
            stream=True,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.params, fields),
            fields=fields,
            server_wait=not context.streaming,
            is_insert=context.is_insert,
        )
        return QueryExecution(
            source=ResponseSource(response, exception_tag=response.headers.get(ex_tag_header)),
            summary=summary_from_headers(response.headers),
            response_tz_name=response.headers.get("X-ClickHouse-Timezone"),
        )

    def execute_data_insert(
        self,
        context: InsertContext,
        runtime: QueryRuntime,
        body: Any,
        retry_body: Callable[[], Any],
    ) -> dict[str, Any]:
        """Send a built insert payload, returning the response summary."""
        plan = plan_data_insert_request(context, runtime)

        def error_handler(response: HTTPResponse) -> None:
            # If we actually had a local exception when building the insert, throw that instead
            if context.insert_exception:
                ex = context.insert_exception
                context.insert_exception = None
                raise ex
            self.error_handler(response)

        response = self.request(
            body,
            plan.params,
            plan.headers,
            error_handler=error_handler,
            server_wait=False,
            retry_body=retry_body,
            retryable=runtime.retryable,
            is_insert=True,
        )
        logger.debug("Context insert response code: %d, content: %s", response.status, response.data)
        return summary_from_headers(response.headers)

    def execute_raw_insert(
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
        response = self.request(plan.body, plan.params, plan.headers, server_wait=False, retryable=runtime.retryable, is_insert=True)
        logger.debug("Raw insert response code: %d, content: %s", response.status, response.data)
        return summary_from_headers(response.headers)

    def execute_raw_query(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> bytes:
        """Execute an already-bound raw query, returning the response body."""
        plan = plan_raw_query_request(final_query, bind_params, external_data, runtime, self.form_encode_query_params, transport_settings)
        fields = _plan_fields(plan)
        response = self.request(
            plan.body if plan.body is not None else b"",
            plan.params,
            plan.headers,
            fields=fields,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.params, fields),
        )
        return response.data

    def execute_raw_stream(
        self,
        final_query: str | bytes,
        bind_params: dict[str, str],
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> HTTPResponse:
        """Execute an already-bound raw query, returning the streaming response."""
        plan = plan_raw_query_request(final_query, bind_params, external_data, runtime, self.form_encode_query_params, transport_settings)
        fields = _plan_fields(plan)
        return self.request(
            plan.body if plan.body is not None else b"",
            plan.params,
            plan.headers,
            fields=fields,
            stream=True,
            server_wait=False,
            retries=runtime.retries,
            retryable=_read_request_retryable(runtime.retryable, plan.body, plan.params, self.params, fields),
        )

    def execute_command(
        self,
        bound_cmd: str | bytes,
        bind_params: dict[str, str],
        data: str | bytes | None,
        external_data: ExternalData | None,
        runtime: QueryRuntime,
        transport_settings: dict[str, str] | None,
    ) -> CommandExecution:
        """Execute an already-bound command, returning its body and summary."""
        plan = plan_command_request(bound_cmd, bind_params, data, external_data, runtime, transport_settings)
        response = self.request(
            plan.payload,
            plan.params,
            plan.headers,
            plan.method,
            fields=plan.form_files,
            server_wait=False,
            retryable=_read_request_retryable(runtime.retryable, plan.payload, plan.params, self.params, plan.form_files),
        )
        return CommandExecution(
            body=response.data or b"",
            summary=summary_from_headers(response.headers),
            result_format=response.headers.get("X-ClickHouse-Format"),
        )

    def request(
        self,
        data,
        params: dict[str, str],
        headers: dict[str, Any] | None = None,
        method: str = "POST",
        retries: int = 0,
        stream: bool = False,
        server_wait: bool = True,
        fields: dict[str, tuple] | None = None,
        error_handler: Callable | None = None,
        retry_body: Callable[[], Any] | None = None,
        retryable: bool | None = None,
        is_insert: bool = False,
    ) -> HTTPResponse:
        if isinstance(data, str):
            data = data.encode()
        headers = dict_copy(self.headers, headers)
        attempts = 0
        auth_retried = False
        final_params = dict_copy(self.params)
        if server_wait:
            final_params.setdefault("wait_end_of_query", "1")
        # We can't actually read the progress headers, but we enable them so ClickHouse sends something
        # to keep the connection alive when waiting for long-running queries and (2) to get summary information
        # if not streaming
        if self.send_progress:
            final_params.setdefault("send_progress_in_http_headers", "1")
        if self.progress_interval:
            final_params.setdefault("http_headers_progress_interval_ms", self.progress_interval)
        final_params = dict_copy(final_params, params)
        if retryable is None:
            retryable = _request_is_read_only(data, final_params, fields)

        if self.autogenerate_query_id and "query_id" not in final_params:
            final_params["query_id"] = str(uuid.uuid4())

        url = f"{self._base_url}?{urlencode(final_params)}"
        kwargs: dict[str, Any] = {"headers": headers, "timeout": self.timeout, "retries": self.http_retries, "preload_content": not stream}
        if self.server_host_name:
            kwargs["assert_same_host"] = False
            kwargs["headers"].update({"Host": self.server_host_name})
        if fields:
            kwargs["fields"] = fields
        else:
            kwargs["body"] = data
        check_conn_expiration(cast(PoolManager, self.http))
        query_session = final_params.get("session_id")
        query_id = final_params.get("query_id")
        while True:
            attempts += 1
            if query_session:
                if query_session == self._active_session:
                    raise ProgrammingError(
                        "Attempt to execute concurrent queries within the same session. "
                        + "Please use a separate client instance per thread/process."
                    )
                # There is a race condition here when using multiprocessing -- in that case the server will
                # throw an error instead, but in most cases this more helpful error will be thrown first
                self._active_session = query_session
            try:
                response: HTTPResponse = cast(HTTPResponse, cast(PoolManager, self.http).request(method, url, **kwargs))
                error_code = response.headers.get(ex_header)
                # http.client accepts EOF as the end of headers. ClickHouse sends only progress
                # headers until it finalizes the response headers.
                if (
                    200 <= response.status < 300
                    and not error_code
                    and method.upper() != "HEAD"
                    and all(name.lower() == "x-clickhouse-progress" for name in response.headers)
                ):
                    response.close()
                    response.release_conn()
                    raise _IncompleteResponseError("Connection closed before the HTTP response headers completed")
            except HTTPError as ex:
                # A remote close can occur after execution. Only replay eligible operations.
                max_attempts = max(2, retries + 1)
                remote_close = (
                    isinstance(ex, _IncompleteResponseError)
                    or isinstance(ex.__context__, _REMOTE_CLOSE_ERRORS)
                    or isinstance(ex.__cause__, _REMOTE_CLOSE_ERRORS)
                )
                if retryable and remote_close and attempts < max_attempts:
                    body = kwargs.get("body")
                    if retry_body is not None:
                        kwargs["body"] = retry_body()
                        logger.debug("Retrying remotely closed connection with rebuilt body (attempt %s/%s)", attempts, max_attempts)
                        time.sleep(0.1 * attempts)
                        continue
                    if body is None or isinstance(body, (bytes, bytearray, str)):
                        logger.debug("Retrying remotely closed connection (attempt %s/%s)", attempts, max_attempts)
                        time.sleep(0.1 * attempts)
                        continue
                logger.debug("Non-retryable HTTP transport error type=%s", type(ex).__name__)
                if query_session and query_id and _is_sync_read_timeout(ex):
                    self._cancel_session_query(query_id)
                if self.show_clickhouse_errors is True:
                    logger.warning("Unexpected Http Driver Exception")
                    raise OperationalError(f"Error {ex} executing HTTP request attempt {attempts} ({self.url})") from ex
                logger.warning("Unexpected Http Driver Exception", exc_info=True)
                raise OperationalError("Error executing HTTP request") from ex
            except BaseException as ex:
                if query_session and query_id and not isinstance(ex, Exception):
                    self._cancel_session_query(query_id)
                raise
            finally:
                if query_session:
                    self._active_session = None  # Make sure we always clear this
            if 200 <= response.status < 300 and not error_code:
                if (
                    stream
                    and query_session
                    and query_id
                    and hasattr(response, "isclosed")
                    and callable(getattr(response, "close", None))
                ):
                    self._attach_early_close_cancel(response, query_id)
                return response
            refresh_write_token = None
            if error_code == auth_failed_ex_code:
                read_only = False if is_insert else _classify_request_read_only(data, final_params, fields)
                retryable = retryable and read_only is True
            if response.status in retryable_http_statuses:
                if retryable and attempts <= retries:
                    logger.debug("Retrying requests with status code %d", response.status)
                    time.sleep(0.1 * attempts)
                    response.close()
                    continue
                self.error_handler(response, True)
            elif self.token_provider and error_code == auth_failed_ex_code and query_id_header not in response.headers and not auth_retried:
                if retryable:
                    response.close()
                    self.set_access_token(self.token_provider())
                    headers["Authorization"] = self.headers["Authorization"]
                    auth_retried = True
                    logger.debug("Retrying read with refreshed token")
                    continue
                # A write refreshes the token for the next call but never replays the write, so a committed row is not duplicated.
                if read_only is False and headers.get("Authorization") == self.headers.get("Authorization"):
                    refresh_write_token = self.token_provider
            try:
                if error_handler is not None:
                    error_handler(response)
                else:
                    self.error_handler(response)
            except Exception:
                if refresh_write_token:
                    try:
                        self.set_access_token(refresh_write_token(), replacing=headers.get("Authorization", ""))
                    except Exception:
                        logger.warning("Token refresh failed after a write returned 516")
                raise

    def ping(self, timeout: float | None = None) -> bool:
        try:
            headers = dict_copy(self.headers)
            kwargs: dict[str, Any] = {"headers": headers, "timeout": 3 if timeout is None else timeout, "preload_content": True}
            if self.server_host_name:
                kwargs["assert_same_host"] = False
                headers["Host"] = self.server_host_name
            response = cast(PoolManager, self.http).request("GET", f"{self.url.rstrip('/')}/ping", **kwargs)
            return 200 <= response.status < 300
        except HTTPError:
            logger.debug("ping failed", exc_info=True)
            return False

    def close_connections(self) -> None:
        cast(PoolManager, self.http).clear()

    def close(self) -> None:
        if self.owns_pool_manager:
            _close_pool_manager(cast(PoolManager, self.http))


if TYPE_CHECKING:

    def _contract_conformance(backend: HttpSyncBackend) -> SyncBackend:
        return backend
