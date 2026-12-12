import os
import ssl

import pytest

from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.exceptions import OperationalError
from tests.helpers import PROJECT_ROOT_DIR

# See .docker/clickhouse/single_node_tls for the server configuration
cert_dir = f"{PROJECT_ROOT_DIR}/.docker/clickhouse/single_node_tls/certificates/"
host = "server1.clickhouse.test"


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
