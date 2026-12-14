import asyncio
import json
import os
import platform
import re
import ssl
import subprocess
import sys
from collections.abc import Callable
from typing import Any

import pytest

from clickhouse_connect import get_async_client
from clickhouse_connect.driver import create_client
from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.exceptions import OperationalError
from tests.helpers import PROJECT_ROOT_DIR
from tests.integration_tests.conftest import make_client_config

# See .docker/clickhouse/single_node_tls for the server configuration
cert_dir = f"{PROJECT_ROOT_DIR}/.docker/clickhouse/single_node_tls/certificates/"
host = "server1.clickhouse.test"

HYBRID_GROUP = "X25519MLKEM768"
# Cloud service hosts are <id>.<region>.<provider>.clickhouse.cloud
CLOUD_HOST = re.compile(r"[^.]+\.(?P<region>[^.]+)\.(?P<provider>[^.]+)\.clickhouse\.cloud")
# The OpenSSL configuration from the ClickHouse docs that requires the hybrid key exchange.
# Python before 3.15 cannot limit the TLS groups of a context, so only a new process can use it.
HYBRID_ONLY_OPENSSL_CONF = f"""openssl_conf = openssl_init
[openssl_init]
ssl_conf = ssl_sect
[ssl_sect]
system_default = system_default_sect
[system_default_sect]
Groups = {HYBRID_GROUP}
MinProtocol = TLSv1.3
"""


def test_basic_tls(client_factory, call):
    if not coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_TLS", "False")):
        pytest.skip("TLS tests not enabled")
    client = client_factory(interface="https", host=host, port=10843, verify=False, database="default")
    assert call(client.command, "SELECT 'insecure'") == "insecure"

    client = client_factory(interface="https", host=host, port=10843, ca_cert=f"{cert_dir}ca.crt", database="default")
    assert call(client.command, "SELECT 'verify_server'") == "verify_server"

    try:
        client_factory(interface="https", host="localhost", port=10843, ca_cert=f"{cert_dir}ca.crt", database="default")
        pytest.fail("Expected TLS exception with a different hostname")
    except OperationalError as ex:
        # For sync (urllib3): ex.__cause__.reason is SSLError
        # For async (aiohttp): ex.__cause__ is ClientConnectorCertificateError
        assert ex.__cause__ is not None
        assert "SSL" in str(ex.__cause__) or "certificate" in str(ex.__cause__).lower()

    try:
        client_factory(interface="https", host="localhost", port=10843, database="default")
        pytest.fail("Expected TLS exception with a self-signed cert")
    except OperationalError as ex:
        assert ex.__cause__ is not None
        assert "SSL" in str(ex.__cause__) or "certificate" in str(ex.__cause__).lower()


def test_mutual_tls(client_factory, call):
    if not coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_TLS", "False")):
        pytest.skip("TLS tests not enabled")
    client = client_factory(
        interface="https",
        username="cert_user",
        host=host,
        port=10843,
        ca_cert=f"{cert_dir}ca.crt",
        client_cert=f"{cert_dir}client.crt",
        client_cert_key=f"{cert_dir}client.key",
        database="default",
    )
    assert call(client.command, "SELECT user()") == "cert_user"


@pytest.mark.skipif(not hasattr(ssl.SSLSocket, "group"), reason="SSLSocket.group() requires Python 3.15 or later")
@pytest.mark.skipif(ssl.OPENSSL_VERSION_INFO < (3, 5), reason="X25519MLKEM768 requires OpenSSL 3.5 or later")
def test_hybrid_tls_key_exchange(client_factory, call, monkeypatch):
    if not coerce_bool(os.environ.get("CLICKHOUSE_CONNECT_TEST_TLS", "False")):
        pytest.skip("TLS tests not enabled")
    tls = []
    for name in ("wrap_socket", "wrap_bio"):
        original = getattr(ssl.SSLContext, name)

        def record(context, *args, _original=original, **kwargs):
            connection = _original(context, *args, **kwargs)
            if connection.server_hostname == host:
                tls.append(connection)
            return connection

        monkeypatch.setattr(ssl.SSLContext, name, record)
    client = client_factory(interface="https", host=host, port=10843, ca_cert=f"{cert_dir}ca.crt", database="default")
    assert call(client.command, "SELECT 1") == 1
    assert {connection.group() for connection in tls} == {"X25519MLKEM768"}


def record_tls(patch: Callable[[Any, str, Any], None], server_hostname: str) -> list:
    """Collect the TLS connections, sync and async, that clients open to server_hostname."""
    connections = []
    for name in ("wrap_socket", "wrap_bio"):
        original = getattr(ssl.SSLContext, name)

        def record(context, *args, _original=original, **kwargs):
            connection = _original(context, *args, **kwargs)
            if connection.server_hostname == server_hostname:
                connections.append(connection)
            return connection

        patch(ssl.SSLContext, name, record)
    return connections


def tls_versions(connections: list) -> list[str]:
    return [connection.version() for connection in connections if connection.version()]


def error_chain(ex: BaseException | None) -> list[str]:
    """Exception names and OpenSSL reasons only. The messages can contain the host name."""
    chain: list[str] = []
    while ex is not None and len(chain) < 10:
        reason = ex.reason if isinstance(ex, ssl.SSLError) else None
        chain.append(f"{type(ex).__name__}:{reason}" if reason else type(ex).__name__)
        ex = ex.__cause__ or ex.__context__
    return chain


def hybrid_only_probe() -> None:
    """Run one query in a process that offers only the hybrid group, and print the TLS versions as JSON."""
    request = json.load(sys.stdin)
    connections = record_tls(setattr, request["config"]["host"])

    async def query_async() -> list[str]:
        async with await get_async_client(**request["config"]) as client:
            await client.command("SELECT 1")
            return tls_versions(connections)

    try:
        if request["mode"] == "sync":
            with create_client(**request["config"]) as client:
                client.command("SELECT 1")
                versions = tls_versions(connections)
        else:
            versions = asyncio.run(query_async())
        print(json.dumps({"versions": versions, "error": []}))
    except Exception as ex:  # noqa: BLE001 - the test reports every error of the connection
        print(json.dumps({"versions": [], "error": error_chain(ex)}))


def test_cloud_tls_key_exchange(test_config, client_factory, call, client_mode, monkeypatch, record_property, tmp_path):
    """The default TLS settings complete a TLS 1.3 handshake with Cloud, hybrid or classical.

    Cloud is rolling out X25519MLKEM768 with X25519 as the fallback, so only CH_EXPECT_HYBRID_KEX=1
    requires the hybrid key exchange. Set it only when the service is known to be hybrid.
    """
    if not test_config.cloud:
        pytest.skip("Requires ClickHouse Cloud")
    strict = coerce_bool(os.environ.get("CH_EXPECT_HYBRID_KEX", "False"))
    connections = record_tls(monkeypatch.setattr, test_config.host)
    # A dedicated pool has the default TLS settings, and its first query opens a new connection.
    client = client_factory(interface="https", dedicated_pool=True)
    assert call(client.command, "SELECT 1") == 1

    # SSLSocket.group() exists only on Python 3.15 and later. Older versions have no API for the negotiated group.
    group_readable = hasattr(ssl.SSLSocket, "group")
    hybrid_support = "yes" if ssl.OPENSSL_VERSION_INFO >= (3, 5) else "no:openssl<3.5"
    stack = f"{' '.join(ssl.OPENSSL_VERSION.split()[:2])} Python {platform.python_version()}"
    cloud = CLOUD_HOST.fullmatch(test_config.host.lower())
    location = f"{cloud['provider']}/{cloud['region']}" if cloud else "unknown"
    handshakes = [
        (connection.version(), connection.group() if group_readable else "unknown") for connection in connections if connection.version()
    ]

    def log(version: str, group: str) -> None:
        record_property(
            "pq_tls",
            f"PQ-TLS protocol=https tls={version} group={group} hybrid_support={hybrid_support} "
            f"stack={stack} cloud={location} strict={int(strict)}",
        )

    for version, group in handshakes:
        log(version, group)
    assert handshakes
    assert {version for version, _ in handshakes} == {"TLSv1.3"}
    if not strict:
        return
    if hybrid_support != "yes":
        pytest.skip(f"CH_EXPECT_HYBRID_KEX needs OpenSSL 3.5 or later, found {stack}")
    if group_readable:
        assert {group for _, group in handshakes} == {HYBRID_GROUP}
        return

    # The group is not readable: a client that offers only the hybrid group must connect.
    openssl_conf = tmp_path / "openssl-pq.cnf"
    openssl_conf.write_text(HYBRID_ONLY_OPENSSL_CONF)
    request = {"mode": client_mode, "config": make_client_config(test_config, interface="https")}
    # stderr is not kept: it can contain the host name.
    probe = subprocess.run(
        [sys.executable, "-c", "from tests.integration_tests.test_tls import hybrid_only_probe; hybrid_only_probe()"],
        input=json.dumps(request),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        cwd=PROJECT_ROOT_DIR,
        env={**os.environ, "OPENSSL_CONF": str(openssl_conf)},
        timeout=120,
        check=False,
    )
    returncode = probe.returncode
    assert returncode == 0, "The hybrid-only client process failed"
    result = json.loads(probe.stdout)
    assert not result["error"], f"A client that offers only {HYBRID_GROUP} did not connect: {' <- '.join(result['error'])}"
    for version in result["versions"]:
        log(version, HYBRID_GROUP)
    assert result["versions"]
    assert set(result["versions"]) == {"TLSv1.3"}
