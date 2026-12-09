import sys
import sysconfig
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from pytest import fixture
from sqlalchemy import text
from sqlalchemy.engine import URL, create_engine
from sqlalchemy.engine.base import Connection, Engine
from sqlalchemy.exc import DatabaseError

from tests.integration_tests.conftest import TestConfig

# greenlet hides suspended frames from the free-threaded GC before 3.15, so asyncio SQLAlchemy can use freed memory
_GREENLET_FRAMES_HIDDEN_FROM_GC = bool(sysconfig.get_config_var("Py_GIL_DISABLED")) and sys.version_info < (3, 15)
_CLIENT_ONLY_FIXTURES = {"param_client", "client_factory"}


@contextmanager
def skip_if_sql_security_none_denied(mode: str | None) -> Iterator[None]:
    try:
        yield
    except DatabaseError as exc:
        if mode == "NONE" and getattr(exc.orig, "code", None) == 497 and "ALLOW SQL SECURITY NONE" in str(exc.orig):
            pytest.skip("ClickHouse user lacks ALLOW SQL SECURITY NONE")
        raise


def _uses_async_sqlalchemy(item: pytest.Item) -> bool:
    if item.get_closest_marker("asyncio") is not None:
        return True
    callspec = getattr(item, "callspec", None)
    if callspec is None or callspec.params.get("client_mode") != "async":
        return False
    return not _CLIENT_ONLY_FIXTURES.intersection(getattr(item, "fixturenames", ()))


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if not _GREENLET_FRAMES_HIDDEN_FROM_GC:
        return
    here = Path(__file__).parent
    skip = pytest.mark.skip(reason="asyncio SQLAlchemy crashes on free-threaded 3.14, see python/cpython#150766")
    for item in items:
        if item.path.parent == here and _uses_async_sqlalchemy(item):
            item.add_marker(skip)


def _engine_url(test_config: TestConfig, interface: str) -> URL:
    query = {"use_skip_indexes": "0", "query_limit": "2333", "compression": "zstd"}
    if interface == "tcp":
        query["interface"] = "tcp"
        if test_config.cloud:
            query["ca_cert"] = "certifi"
    else:
        query.update(ch_http_max_field_name_size="99999", ca_cert="certifi")
    if test_config.cloud:
        query.update(select_sequential_consistency="1", alter_sync="2")
    if test_config.insert_quorum:
        query["insert_quorum"] = str(test_config.insert_quorum)
    return URL.create(
        "clickhousedb",
        username=test_config.username,
        password=test_config.password,
        host=test_config.host,
        port=test_config.tcp_port if interface == "tcp" else test_config.port,
        database=test_config.test_database,
        query=query,
    )


@fixture(scope="module")
def test_async_url(test_config: TestConfig) -> URL:
    # The async dialect supports HTTP only.
    return _engine_url(test_config, "http").set(drivername="clickhousedb+async")


@fixture(scope="module", name="test_engine")
def test_engine_fixture(test_config: TestConfig) -> Iterator[Engine]:
    test_engine = create_engine(_engine_url(test_config, test_config.interface))
    yield test_engine
    test_engine.dispose()


def verify_tables_ready(conn: Connection, table_checks: dict[str, int], max_retries: int = 30, delay: float = 0.1) -> None:
    """Verify that tables are queryable and have expected row counts.

    This is helpful for cloud envs where there can be a delay between
    table creation/insertion and when the data becomes queryable.
    """
    retry_count = 0
    while retry_count < max_retries:
        try:
            counts = {}
            for table_name, _ in table_checks.items():
                actual_count = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}")).scalar()
                counts[table_name] = actual_count

            if all(counts[table] == expected for table, expected in table_checks.items()):
                return

            retry_count += 1
            if retry_count >= max_retries:
                count_strs = [f"{table}={counts[table]}" for table in table_checks]
                raise RuntimeError(f"Data verification failed after {max_retries} retries: {', '.join(count_strs)}")

            time.sleep(delay)

        except Exception as e:
            retry_count += 1
            if retry_count >= max_retries:
                raise RuntimeError(f"Failed to verify test data after {max_retries} retries.") from e
            time.sleep(delay)
