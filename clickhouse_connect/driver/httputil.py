import asyncio
import atexit
import http.client
import logging
import os
import socket
import ssl
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Generator
from typing import Any

import certifi
import urllib3
from urllib3.exceptions import HTTPError
from urllib3.poolmanager import PoolManager, ProxyManager
from urllib3.response import HTTPResponse

from clickhouse_connect import common
from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.compression import _lz4_decompressor, _zstd_decompress, _zstd_decompressor, _ZstdError
from clickhouse_connect.driver.exceptions import OperationalError, ProgrammingError

logger = logging.getLogger(__name__)

# We disable this warning.  Verify must be explicitly set to false, so we assume the user knows what they're doing
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Increase this number just to be safe when ClickHouse is returning progress headers
http.client._MAXHEADERS = 10000  # type: ignore[attr-defined]

DEFAULT_KEEP_INTERVAL = 30
DEFAULT_KEEP_COUNT = 3
DEFAULT_KEEP_IDLE = 30

SOCKET_TCP = socket.IPPROTO_TCP

core_socket_options = [
    (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
    (SOCKET_TCP, socket.TCP_NODELAY, 1),
]

logging.getLogger("urllib3").setLevel(logging.WARNING)
_proxy_managers: dict[str, PoolManager] = {}
all_managers: dict[PoolManager, int] = {}
_inherited_managers: list[PoolManager] = []


@atexit.register
def close_managers():
    for manager in all_managers:
        manager.clear()


def _close_pool_manager(manager: PoolManager) -> None:
    try:
        with manager.pools.lock:
            pools = [manager.pools[key] for key in manager.pools.keys()]
            manager.clear()
        for pool in pools:
            pool.close()
    finally:
        all_managers.pop(manager, None)


def resolve_ca_cert(ca_cert: str | None) -> str | None:
    if ca_cert == "certifi":
        return certifi.where()
    return ca_cert


def _normalize_tls_options(verify: bool | str, tls_mode: str | None) -> tuple[bool | str, str | None]:
    if isinstance(verify, str) and verify.lower() == "proxy":
        return True, tls_mode or "proxy"
    return verify, tls_mode


def _validate_client_cert_options(client_cert: str | None, client_cert_key: str | None) -> None:
    if client_cert_key and not client_cert:
        raise ProgrammingError("client_cert is required when client_cert_key is specified")


def _create_ssl_context(
    verify: bool | str,
    ca_cert: str | None,
    client_cert: str | None,
    client_cert_key: str | None,
) -> ssl.SSLContext:
    _validate_client_cert_options(client_cert, client_cert_key)
    context = ssl.create_default_context()
    ssl_verify = verify if isinstance(verify, bool) else coerce_bool(verify)
    if not ssl_verify:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    elif ca_cert:
        context.load_verify_locations(resolve_ca_cert(ca_cert))
    if client_cert:
        context.load_cert_chain(client_cert, client_cert_key)
    return context


def _socket_options(
    keep_interval: int = DEFAULT_KEEP_INTERVAL,
    keep_count: int = DEFAULT_KEEP_COUNT,
    keep_idle: int = DEFAULT_KEEP_IDLE,
) -> list[tuple[int, int, int]]:
    socket_options = core_socket_options.copy()
    if getattr(socket, "TCP_KEEPINTVL", None) is not None:
        socket_options.append((SOCKET_TCP, socket.TCP_KEEPINTVL, keep_interval))
    if getattr(socket, "TCP_KEEPCNT", None) is not None:
        socket_options.append((SOCKET_TCP, socket.TCP_KEEPCNT, keep_count))
    if getattr(socket, "TCP_KEEPIDLE", None) is not None:
        socket_options.append((SOCKET_TCP, socket.TCP_KEEPIDLE, keep_idle))  # type: ignore[attr-defined]
    if sys.platform == "darwin":
        socket_options.append((SOCKET_TCP, getattr(socket, "TCP_KEEPALIVE", 0x10), keep_interval))
    return socket_options


def get_pool_manager_options(
    keep_interval: int = DEFAULT_KEEP_INTERVAL,
    keep_count: int = DEFAULT_KEEP_COUNT,
    keep_idle: int = DEFAULT_KEEP_IDLE,
    ca_cert: str | None = None,
    verify: bool = True,
    client_cert: str | None = None,
    client_cert_key: str | None = None,
    **options,
) -> dict[str, Any]:
    socket_options = _socket_options(keep_interval, keep_count, keep_idle)
    options["maxsize"] = options.get("maxsize", 8)
    options["retries"] = options.get("retries", 1)
    ca_cert = resolve_ca_cert(ca_cert)
    options["cert_reqs"] = "CERT_REQUIRED" if verify else "CERT_NONE"
    if ca_cert:
        options["ca_certs"] = ca_cert
    _validate_client_cert_options(client_cert, client_cert_key)
    if client_cert:
        options["cert_file"] = client_cert
    if client_cert_key:
        options["key_file"] = client_cert_key
    options.setdefault("socket_options", socket_options)
    options["block"] = options.get("block", False)
    return options


def get_pool_manager(
    keep_interval: int = DEFAULT_KEEP_INTERVAL,
    keep_count: int = DEFAULT_KEEP_COUNT,
    keep_idle: int = DEFAULT_KEEP_IDLE,
    ca_cert: str | None = None,
    verify: bool = True,
    client_cert: str | None = None,
    client_cert_key: str | None = None,
    http_proxy: str | None = None,
    https_proxy: str | None = None,
    **options,
):
    options = get_pool_manager_options(
        keep_interval,
        keep_count,
        keep_idle,
        ca_cert,
        verify,
        client_cert,
        client_cert_key,
        **options,
    )
    if http_proxy:
        if https_proxy:
            raise ProgrammingError("Only one of http_proxy or https_proxy should be specified")
        if not http_proxy.startswith("http"):
            http_proxy = f"http://{http_proxy}"
        manager: PoolManager = ProxyManager(http_proxy, **options)
    elif https_proxy:
        if not https_proxy.startswith("http"):
            https_proxy = f"https://{https_proxy}"
        manager = ProxyManager(https_proxy, **options)
    else:
        manager = PoolManager(**options)
    all_managers[manager] = int(time.time())
    return manager


def check_conn_expiration(manager: PoolManager):
    reset_seconds = common.get_setting("max_connection_age")
    if reset_seconds:
        last_reset = all_managers.get(manager, 0)
        now = int(time.time())
        if last_reset < now - reset_seconds:
            logger.debug("connection expiration")
            manager.clear()
            all_managers[manager] = now


def get_proxy_manager(host: str, http_proxy):
    key = f"{host}__{http_proxy}"
    if key in _proxy_managers:
        return _proxy_managers[key]
    proxy_manager = get_pool_manager(http_proxy=http_proxy)
    _proxy_managers[key] = proxy_manager
    return proxy_manager


def get_response_data(response: HTTPResponse) -> bytes:
    encoding = response.headers.get("content-encoding", None)
    if encoding == "zstd":
        try:
            return _zstd_decompress(response.data)
        except _ZstdError:
            pass
    if encoding == "lz4":
        lz4_decom = _lz4_decompressor()
        return lz4_decom.decompress(response.data)
    return response.data


def check_env_proxy(scheme: str, host: str, port: int) -> str | None:
    env_var = f"{scheme}_proxy".lower()
    proxy = os.environ.get(env_var)
    if not proxy:
        proxy = os.environ.get(env_var.upper())
        if not proxy:
            return None
    no_proxy = os.environ.get("no_proxy")
    if not no_proxy:
        no_proxy = os.environ.get("NO_PROXY")
        if not no_proxy:
            return proxy
    if no_proxy == "*":
        return None  # Wildcard no proxy means don't actually proxy anything
    host = host.lower()
    for name in no_proxy.split(","):
        name = name.strip()
        if name:
            name = name.lstrip(".").lower()
            if name in (host, f"{host}:{port}"):
                return None  # Host or host/port matches
            if host.endswith("." + name):
                return None  # Domain matches
    return proxy


_default_pool_manager = get_pool_manager()
_default_pool_pid = os.getpid()
_default_pool_lock = threading.Lock()


def _reset_pool_state_after_fork() -> None:
    global _default_pool_lock, _default_pool_pid
    # Keep inherited managers alive. Deallocating one runs urllib3 pool finalizers that take inherited locks.
    _inherited_managers.extend([_default_pool_manager, *all_managers])
    _default_pool_lock = threading.Lock()
    _default_pool_pid = -1
    _proxy_managers.clear()
    all_managers.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_pool_state_after_fork)


def default_pool_manager() -> PoolManager:
    """Return the process-local shared PoolManager.

    urllib3 pools are not fork-safe, so a child must not reuse the parent's
    manager. Within a process the same manager is reused so closing clients
    does not retain one PoolManager per client.
    """
    global _default_pool_manager, _default_pool_pid
    pid = os.getpid()
    with _default_pool_lock:
        # The child hook forces this mismatch. Keep the PID check for fork paths where the hook is not invoked.
        if pid != _default_pool_pid:
            _default_pool_manager = get_pool_manager()
            _default_pool_pid = pid
        return _default_pool_manager


class ResponseSource:
    def __init__(self, response: HTTPResponse, chunk_size: int = 1024 * 1024, exception_tag: str | None = None):
        self.response = response
        self.exception_tag = exception_tag
        read_lock = threading.RLock()
        close_requested = threading.Event()
        compression = response.headers.get("content-encoding")
        decompress: Callable | None = None
        if compression == "zstd":
            zstd_decom = _zstd_decompressor()

            def zstd_decompress(c: deque) -> tuple[bytes, int]:
                chunk = c.popleft()
                return zstd_decom.decompress(chunk), len(chunk)

            decompress = zstd_decompress
        elif compression == "lz4":
            lz4_decom = _lz4_decompressor()

            def lz_decompress(c: deque) -> tuple[bytes | None, int]:
                read_amt = 0
                data = c.popleft()
                read_amt += len(data)
                if lz4_decom.unused_data:
                    read_amt += len(lz4_decom.unused_data)
                    data = lz4_decom.unused_data + data
                block = lz4_decom.decompress(data)
                if lz4_decom.unused_data:
                    read_amt -= len(lz4_decom.unused_data)
                return block, read_amt

            decompress = lz_decompress

        buffer_size = common.get_setting("http_buffer_size")
        read_gen: Generator[bytes, None, None] | None = response.stream(chunk_size, decompress is None)
        reading = False
        deferred_close = False
        # Reads and cleanup must use the same HTTP parser, including partially consumed chunks.

        def close_response() -> None:
            nonlocal read_gen, deferred_close
            close_requested.set()
            with read_lock:
                # A finalizer on the reader thread must let next() return before draining.
                if reading:
                    deferred_close = True
                    return
                if read_gen is None:
                    return
                drain_gen, read_gen = read_gen, None
                try:
                    for _ in drain_gen:
                        pass
                except (HTTPError, OSError, http.client.HTTPException):
                    # Match urllib3 drain_conn()'s handling of broken responses.
                    pass
                finally:
                    response.close()

        self._close_response = close_response

        def buffered():
            nonlocal reading
            chunks = deque()
            done = False
            current_size = 0
            read_error = None
            while True:
                while not done:
                    chunk = None
                    try:
                        with read_lock:
                            reading = True
                            try:
                                if not close_requested.is_set() and read_gen is not None:
                                    chunk = next(read_gen, None)
                            finally:
                                reading = False
                                if deferred_close:
                                    close_response()
                    except Exception as ex:
                        # Store the exception for re-raising later
                        read_error = ex
                        logger.warning("unexpected failure to read next chunk", exc_info=True)
                    if not chunk:
                        done = True
                        break
                    chunks.append(chunk)
                    current_size += len(chunk)
                    if current_size > buffer_size:
                        break
                if len(chunks) == 0:
                    if read_error:
                        raise OperationalError("Failed to read response data from server") from read_error
                    return
                if decompress:
                    chunk, used = decompress(chunks)
                    current_size -= used
                else:
                    chunk = chunks.popleft()
                    current_size -= len(chunk)
                if chunk:
                    yield chunk

        self.gen = buffered()

    def close(self) -> None:
        self._close_response()

    async def aclose(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            future = loop.run_in_executor(None, self.close)
        except RuntimeError:
            self.close()
            return
        cancelled: asyncio.CancelledError | None = None
        while not future.done():
            try:
                await asyncio.wait((future,))
            except asyncio.CancelledError as ex:
                if cancelled is None:
                    cancelled = ex
        if cancelled is not None:
            try:
                future.result()
            except BaseException as ex:  # noqa: BLE001 - preserve cancellation after cleanup
                raise cancelled from ex
            raise cancelled
        future.result()
