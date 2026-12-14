import asyncio
import os
import random
import re
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from inspect import isawaitable
from subprocess import PIPE, Popen
from typing import Any, NamedTuple

import pytest
import pytest_asyncio
from pytest import fixture

from clickhouse_connect import common, get_async_client
from clickhouse_connect.driver import Client, create_client
from clickhouse_connect.driver._asyncbackendclient import AsyncBackendClient
from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from clickhouse_connect.driver.httpclient import HttpClient
from clickhouse_connect.tools.testing import TableContext
from tests.helpers import PROJECT_ROOT_DIR

TEST_DATABASE_PREFIX = "ch_connect__"
STALE_TEST_DATABASE_AGE_MS = 6 * 60 * 60 * 1000
GENERATED_TEST_FUNCTION = re.compile(rf"{TEST_DATABASE_PREFIX}udf__([0-9]{{13}})__[0-9a-f]{{32}}(?:__.+)?")
GENERATED_TEST_DATABASE = re.compile(rf"{TEST_DATABASE_PREFIX}\d{{6}}__(\d+)")


class TestConfig(NamedTuple):
    host: str
    port: int
    username: str
    password: str
    docker: bool
    test_database: str
    cloud: bool
    compress: str
    insert_quorum: int
    proxy_address: str
    native_codec: str
    interface: str
    __test__ = False

    def __repr__(self) -> str:
        fields = ", ".join(f"{name}={'***' if name == 'password' and value else value!r}" for name, value in self._asdict().items())
        return f"TestConfig({fields})"

    @property
    def tcp_port(self) -> int:
        port = int(os.environ.get("CLICKHOUSE_CONNECT_TEST_TCP_PORT", "0"))
        return port or (9440 if self.cloud else 9000)

    def endpoint(self, interface: str) -> dict[str, Any]:
        if interface not in ("http", "https", "tcp", "tcps"):
            raise ValueError(f"Unsupported test interface: {interface}")
        if interface == "http":
            return {"port": self.port}
        return {"interface": interface, "port": self.tcp_port if interface in ("tcp", "tcps") else self.port}

    def client_options(self, interface: str) -> dict[str, Any]:
        options = self.endpoint(interface)
        if interface in ("tcp", "tcps"):
            options["native_codec"] = self.native_codec
        return options


class TestException(BaseException):
    pass


def type_available(client: Client | AsyncBackendClient, data_type: str) -> None:
    if client.get_client_setting(f"allow_experimental_{data_type}_type") is None:
        return
    setting_def = client.server_settings.get(f"allow_experimental_{data_type}_type", None)
    if setting_def is not None and setting_def.value == "1":
        return
    pytest.skip(f"New {data_type.upper()} type not available in this version: {client.server_version}")


def nullable_tuple_settings(client: Client | AsyncBackendClient) -> dict[str, int]:
    setting = "allow_experimental_nullable_tuple_type"
    if setting not in client.server_settings:
        pytest.skip("Server does not support Nullable(Tuple(...))")
    return {setting: 1}


def supports_multi_point(client: Client | AsyncBackendClient, call: Callable | None = None) -> bool:
    if call is None and isinstance(client, AsyncBackendClient):
        raise TypeError("call is required when checking MultiPoint support with an async client")
    try:
        query = "SELECT toTypeName(defaultValueOfTypeName('MultiPoint'))"
        result = call(client.command, query) if call else client.command(query)
        return result == "MultiPoint"
    except DatabaseError as ex:
        if ex.code != 50:
            raise
        return False


def make_client_config(test_config: TestConfig, **kwargs):
    """Helper to build client config dict from test_config with optional overrides."""
    endpoint = test_config.client_options(kwargs.pop("interface", test_config.interface))
    settings = kwargs.pop("settings", {}).copy()
    if test_config.insert_quorum:
        settings["insert_quorum"] = test_config.insert_quorum
    elif test_config.cloud:
        settings["select_sequential_consistency"] = 1

    return {
        "host": test_config.host,
        **endpoint,
        "username": test_config.username,
        "password": test_config.password,
        "database": test_config.test_database,
        "compress": test_config.compress,
        "settings": settings,
        **kwargs,
    }


@fixture(scope="session", autouse=True, name="test_config")
def test_config_fixture() -> Iterator[TestConfig]:
    common.set_setting("max_connection_age", 15)  # Make sure resetting connections doesn't break stuff
    host = os.environ.get("CLICKHOUSE_CONNECT_TEST_HOST", "localhost")
    docker = host == "localhost" and coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_DOCKER", "False"))
    port = int(os.environ.get("CLICKHOUSE_CONNECT_TEST_PORT", "0"))
    if not port:
        port = 8123
    cloud = coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_CLOUD", "False"))
    username = os.environ.get("CLICKHOUSE_CONNECT_TEST_USER", "default")
    password = os.environ.get("CLICKHOUSE_CONNECT_TEST_PASSWORD", "")
    test_database = os.environ.get(
        "CLICKHOUSE_CONNECT_TEST_DATABASE", f"{TEST_DATABASE_PREFIX}{random.randint(100000, 999999)}__{int(time.time() * 1000)}"
    )
    compress = os.environ.get("CLICKHOUSE_CONNECT_TEST_COMPRESS", "True")
    insert_quorum = int(os.environ.get("CLICKHOUSE_CONNECT_TEST_INSERT_QUORUM", "0"))
    proxy_address = os.environ.get("CLICKHOUSE_CONNECT_TEST_PROXY_ADDR", "")
    # Shared driver fixtures use this codec. DB-API and SQLAlchemy use driver defaults.
    native_codec = os.environ.get("CLICKHOUSE_CONNECT_NATIVE_CODEC", "python")
    interface = os.environ.get("CLICKHOUSE_CONNECT_TEST_INTERFACE", "http")
    if interface not in ("http", "tcp"):
        raise ValueError("CLICKHOUSE_CONNECT_TEST_INTERFACE must be 'http' or 'tcp'")
    yield TestConfig(
        host, port, username, password, docker, test_database, cloud, compress, insert_quorum, proxy_address, native_codec, interface
    )


@fixture(autouse=True)
def skip_unsupported_tests(request: pytest.FixtureRequest, test_config: TestConfig) -> None:
    if test_config.cloud and request.node.get_closest_marker("local_only") is not None:
        pytest.skip("Covered by local tests; no Cloud-specific behavior")
    if test_config.interface == "tcp":
        marker = request.node.get_closest_marker("http_only")
        if marker is not None:
            pytest.skip(marker.args[0])


def pytest_terminal_summary(terminalreporter: pytest.TerminalReporter) -> None:
    """Print the PQ-TLS lines that the TLS tests record. The xdist workers do not show test logs."""
    lines = [
        value
        for reports in terminalreporter.stats.values()
        for report in reports
        if getattr(report, "when", None) == "call"
        for name, value in getattr(report, "user_properties", ())
        if name == "pq_tls"
    ]
    if lines:
        terminalreporter.section("PQ-TLS")
        for line in lines:
            terminalreporter.write_line(line)


@fixture(scope="session", name="test_db")
def test_db_fixture(test_config: TestConfig) -> Iterator[str]:
    yield test_config.test_database or "default"


@fixture(scope="session", name="test_create_client")
def test_create_client_fixture(test_config: TestConfig) -> Callable:
    def f(**kwargs):
        endpoint = test_config.client_options(kwargs.pop("interface", test_config.interface))
        database = kwargs.pop("database", test_config.test_database)
        endpoint.update(kwargs)
        client = create_client(
            host=test_config.host,
            **endpoint,
            user=test_config.username,
            password=test_config.password,
            compress=test_config.compress,
            settings={"allow_suspicious_low_cardinality_types": 1},
            client_name="int_tests/test",
        )
        client.set_client_setting("database_replicated_enforce_synchronous_settings", 1)
        if test_config.insert_quorum:
            client.set_client_setting("insert_quorum", test_config.insert_quorum)
        elif test_config.cloud:
            client.set_client_setting("select_sequential_consistency", 1)
        client.database = database
        return client

    return f


@fixture(scope="session", name="test_table_engine")
def test_table_engine_fixture() -> Iterator[str]:
    yield "MergeTree"


@fixture(scope="module")
def shared_loop():
    """Shared event loop for running async clients in sync test context."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@fixture(params=["sync", "async"])
def client_mode(request):
    return request.param


@fixture
def call(client_mode, shared_loop):
    """Wrapper to call functions in appropriate sync/async context."""
    if client_mode == "sync":
        return lambda fn, *args, **kwargs: fn(*args, **kwargs)

    def invoke(fn, *args, **kwargs):
        async def run():
            result = fn(*args, **kwargs)
            return await result if isawaitable(result) else result

        return shared_loop.run_until_complete(run())

    return invoke


@fixture
def consume_stream(client_mode, call):
    """Fixture to consume a stream in either sync or async mode."""

    def _consume(stream, callback=None):
        if client_mode == "sync":
            with stream:
                for item in stream:
                    if callback:
                        callback(item)
        else:

            async def runner():
                async with stream:
                    async for item in stream:
                        if callback:
                            callback(item)

            call(runner)

    return _consume


@fixture
def client_factory(client_mode, test_config, call):
    """Factory for creating clients with custom configuration in tests."""
    clients = []

    def factory(**kwargs):
        # Readonly users cannot set the writable defaults below, so let those tests opt out.
        apply_test_settings = kwargs.pop("apply_test_settings", True)
        interface = kwargs.pop("interface", None)
        endpoint = test_config.client_options(test_config.interface if interface is None else interface)
        config = {
            "host": test_config.host,
            **endpoint,
            "username": test_config.username,
            "password": test_config.password,
            "database": test_config.test_database,
            "compress": test_config.compress,
            **kwargs,
        }

        if client_mode == "sync":
            client = create_client(**config)
            if apply_test_settings:
                client.set_client_setting("database_replicated_enforce_synchronous_settings", 1)
                if test_config.insert_quorum:
                    client.set_client_setting("insert_quorum", test_config.insert_quorum)
                elif test_config.cloud:
                    client.set_client_setting("select_sequential_consistency", 1)
        else:
            client = call(get_async_client, **config)
            if apply_test_settings:
                call(client.set_client_setting, "database_replicated_enforce_synchronous_settings", "1")
                if test_config.insert_quorum:
                    call(client.set_client_setting, "insert_quorum", str(test_config.insert_quorum))
                elif test_config.cloud:
                    call(client.set_client_setting, "select_sequential_consistency", "1")

        clients.append(client)
        return client

    yield factory

    for client in clients:
        try:
            if client_mode == "sync":
                client.close()
            else:
                call(client.close)
        except Exception:
            pass


@fixture
def param_client(client_mode, test_config, call):
    """Provides client based on client_mode parameter."""
    if client_mode == "sync":
        client = create_client(
            host=test_config.host,
            **test_config.client_options(test_config.interface),
            username=test_config.username,
            password=test_config.password,
            database=test_config.test_database,
            compress=test_config.compress,
            settings={"allow_suspicious_low_cardinality_types": 1},
            client_name="int_tests/param_sync",
        )
        client.set_client_setting("database_replicated_enforce_synchronous_settings", 1)
        if test_config.insert_quorum:
            client.set_client_setting("insert_quorum", test_config.insert_quorum)
        elif test_config.cloud:
            client.set_client_setting("select_sequential_consistency", 1)

        yield client
        client.close()
    else:
        client = call(
            get_async_client,
            host=test_config.host,
            **test_config.client_options(test_config.interface),
            username=test_config.username,
            password=test_config.password,
            database=test_config.test_database,
            compress=test_config.compress,
            settings={"allow_suspicious_low_cardinality_types": 1},
            client_name="int_tests/param_async",
        )

        call(client.set_client_setting, "database_replicated_enforce_synchronous_settings", "1")
        if test_config.insert_quorum:
            call(client.set_client_setting, "insert_quorum", str(test_config.insert_quorum))
        elif test_config.cloud:
            call(client.set_client_setting, "select_sequential_consistency", "1")

        yield client
        call(client.close)


@fixture(scope="session", autouse=True, name="test_client")
def test_client_fixture(test_config: TestConfig, test_create_client: Callable) -> Iterator[Client]:
    if test_config.docker:
        compose_file = f"{PROJECT_ROOT_DIR}/docker-compose.yml"
        run_cmd(["docker", "compose", "-f", compose_file, "down", "-v"])
        sys.stderr.write("Starting docker compose")
        pull_result = run_cmd(["docker", "compose", "-f", compose_file, "pull"])
        if pull_result[0]:
            raise TestException(f"Failed to pull latest docker image(s): {pull_result[2]}")
        up_result = run_cmd(["docker", "compose", "-f", compose_file, "up", "-d"])
        if up_result[0]:
            raise TestException(f"Failed to start docker: {up_result[2]}")
        time.sleep(5)
    tries = 0
    if test_config.docker:
        HttpClient.params = {"SQL_test_setting": "value"}
        HttpClient.valid_transport_settings.add("SQL_test")
    while True:
        tries += 1
        try:
            client = test_create_client(database=None)
            break
        except OperationalError as ex:
            if tries > 10:
                raise TestException("Failed to connect to ClickHouse server after 30 seconds") from ex
            time.sleep(3)
    with client:
        try:
            client.command(f"CREATE DATABASE IF NOT EXISTS {quote_identifier(test_config.test_database)}", use_database=False)
            if test_config.cloud and test_config.interface == "tcp":
                # Every replica that answers must see the database.
                visibility_query = (
                    "SELECT count() > 0 AND min(seen) FROM (SELECT hostName() AS host, max(name = {name:String}) AS seen "
                    "FROM clusterAllReplicas('default', system.databases) GROUP BY host) SETTINGS skip_unavailable_shards = 1"
                )
                wait = 0.5
            else:
                visibility_query = "SELECT count() > 0 FROM system.databases WHERE name = {name:String}"
                wait = 0.1
            for _ in range(30):
                try:
                    if client.query(visibility_query, parameters={"name": test_config.test_database}).first_row[0]:
                        break
                except DatabaseError:
                    pass
                time.sleep(wait)
            else:
                raise TestException(f"Database {test_config.test_database} not visible after waiting")
            client.database = test_config.test_database
            # Only one xdist worker sweeps.
            if os.environ.get("PYTEST_XDIST_WORKER", "gw0") == "gw0":
                drop_stale_test_databases(client, test_config.test_database)
                drop_stale_test_functions(client)
            yield client
        finally:
            if "CLICKHOUSE_CONNECT_TEST_DATABASE" not in os.environ:
                drop_test_database(client, test_config.test_database)

    if test_config.docker:
        down_result = run_cmd(["docker", "compose", "-f", compose_file, "down", "-v"])
        if down_result[0]:
            sys.stderr.write(f"Warning -- failed to cleanly bring down docker compose: {down_result[2]}")
        else:
            sys.stderr.write("Successfully stopped docker compose")


@pytest_asyncio.fixture(scope="function", loop_scope="function", name="test_native_async_client")
async def test_native_async_client_fixture(test_config: TestConfig) -> AsyncIterator[AsyncBackendClient]:
    """Function-scoped async client fixture"""
    async with await get_async_client(
        host=test_config.host,
        **test_config.client_options(test_config.interface),
        username=test_config.username,
        password=test_config.password,
        database=test_config.test_database,
        compress=test_config.compress,
        client_name="int_tests/native_async",
    ) as client:
        client.set_client_setting("database_replicated_enforce_synchronous_settings", "1")
        if test_config.insert_quorum:
            client.set_client_setting("insert_quorum", str(test_config.insert_quorum))
        elif test_config.cloud:
            client.set_client_setting("select_sequential_consistency", "1")

        yield client


@fixture(scope="session", name="table_context")
def table_context_fixture(test_client: Client, test_table_engine: str):
    def context(
        table: str,
        columns: Sequence[str],
        column_types: Sequence[str] | None = None,
        order_by: str | None = None,
        **kwargs,
    ):
        if "engine" not in kwargs:
            kwargs["engine"] = test_table_engine
        return TableContext(
            test_client,
            table=table,
            columns=columns,
            column_types=column_types,
            order_by=order_by,
            **kwargs,
        )

    yield context


def drop_test_database(client: Client, database: str) -> None:
    try:
        client.command(f"DROP DATABASE IF EXISTS {quote_identifier(database)} SYNC", use_database=False)
    except Exception as ex:  # noqa: BLE001
        sys.stderr.write(f"Warning -- failed to drop test database {database}: {ex}\n")


def drop_stale_test_databases(client: Client, keep: str) -> None:
    """Drop generated test databases left behind by sessions that never reached teardown."""
    cutoff_ms = int(time.time() * 1000) - STALE_TEST_DATABASE_AGE_MS
    try:
        names = client.query(
            "SELECT name FROM system.databases WHERE startsWith(name, {prefix:String})",
            parameters={"prefix": TEST_DATABASE_PREFIX},
        ).result_rows
    except Exception as ex:  # noqa: BLE001
        sys.stderr.write(f"Warning -- failed to list stale test databases: {ex}\n")
        return
    for (name,) in names:
        match = GENERATED_TEST_DATABASE.fullmatch(name)
        if match and name != keep and int(match.group(1)) < cutoff_ms:
            drop_test_database(client, name)


def drop_stale_test_functions(client: Client) -> None:
    """Drop generated SQL UDFs left behind by sessions that never reached teardown."""
    cutoff_ms = int(time.time() * 1000) - STALE_TEST_DATABASE_AGE_MS
    try:
        names = client.query(
            "SELECT name FROM system.functions WHERE origin = 'SQLUserDefined' AND startsWith(name, {prefix:String})",
            parameters={"prefix": TEST_DATABASE_PREFIX},
            query_formats={"String": "string"},
        ).result_rows
    except Exception as ex:  # noqa: BLE001
        sys.stderr.write(f"Warning -- failed to list stale test functions: {ex}\n")
        return
    for (name,) in names:
        match = GENERATED_TEST_FUNCTION.fullmatch(name)
        if match and int(match.group(1)) < cutoff_ms:
            try:
                client.command(f"DROP FUNCTION IF EXISTS {quote_identifier(name)}", use_database=False)
            except Exception as ex:  # noqa: BLE001
                sys.stderr.write(f"Warning -- failed to drop stale test function {name}: {ex}\n")


def run_cmd(cmd):
    with Popen(cmd, stdout=PIPE, stderr=PIPE) as popen:
        stdout, stderr = popen.communicate()
        return popen.returncode, stdout, stderr
