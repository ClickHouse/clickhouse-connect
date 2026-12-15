import asyncio
import contextlib
import datetime
import errno
import hashlib
import logging
import os
import platform
import re
import socket
import ssl
import tempfile
import threading
import time
import warnings

import certifi
import pytest

from clickhouse_connect.driver import httputil
from clickhouse_connect.driver.common import coerce_bool
from clickhouse_connect.driver.exceptions import OperationalError
from tests.helpers import PROJECT_ROOT_DIR

# See .docker/clickhouse/single_node_tls for the server configuration
cert_dir = f"{PROJECT_ROOT_DIR}/.docker/clickhouse/single_node_tls/certificates/"
host = "server1.clickhouse.test"

HYBRID_GROUP = "X25519MLKEM768"
# TLS code points of the key exchange groups, versions, message types and extensions
TLS_GROUPS = {
    0x0017: "secp256r1",
    0x0018: "secp384r1",
    0x0019: "secp521r1",
    0x001D: "X25519",
    0x001E: "X448",
    0x11EB: "SecP256r1MLKEM768",
    0x11EC: HYBRID_GROUP,
    0x11ED: "SecP384r1MLKEM1024",
}
TLS_VERSIONS = {0x0301: "TLSv1", 0x0302: "TLSv1.1", 0x0303: "TLSv1.2", 0x0304: "TLSv1.3"}
TLS_ALERT = 21
TLS_HANDSHAKE = 22
TLS_CLIENT_HELLO = 1
TLS_SERVER_HELLO = 2
TLS_CERTIFICATE = 11
TLS_COMPRESSED_CERTIFICATE = 25
TLS_FINISHED = 20
# The alert that a client sends when no CA certificate that it trusts is the root of the certificate chain of the server
TLS_ALERT_UNKNOWN_CA = 48
TLS_SUPPORTED_GROUPS = 10
TLS_SUPPORTED_VERSIONS = 43
TLS_KEY_SHARE = 51
# The random of a HelloRetryRequest (RFC 8446, section 4.1.3), which has the message type of a ServerHello
HELLO_RETRY_REQUEST_RANDOM = hashlib.sha256(b"HelloRetryRequest").digest()
# Cloud service hosts are <id>.<region>.<provider>.clickhouse.cloud. A private endpoint has one more label before the
# provider: vpce (AWS), p (GCP) or privatelink (Azure).
CLOUD_HOST = re.compile(r"[^.]+\.(?P<region>[a-z0-9-]+)\.(?:(?:vpce|p|privatelink)\.)?(?P<provider>[a-z0-9-]+)\.clickhouse\.cloud")
# The first release of each OpenSSL release line (major.minor) that offers X25519MLKEM768 by default. OpenSSL added
# the group in 3.5.0. A line that is not in the table is "yes" when it is later than the latest line in the table,
# and "no" when it is earlier. A backport to an older line is a new entry for that line.
HYBRID_KEX_DEFAULT_SINCE = {(3, 5): (3, 5, 0)}
# The whole version text of an OpenSSL release, for example "OpenSSL 3.5.5 27 Jan 2026", "OpenSSL 3.0.0 7 sep 2021"
# or "OpenSSL 1.1.1k  FIPS 25 Mar 2021". Development and pre-release builds, builds with other text, forks and other
# TLS libraries (LibreSSL, BoringSSL, AWS-LC) do not match.
OPENSSL_RELEASE = re.compile(r"OpenSSL (\d+)\.(\d+)\.(\d+)[a-z]{0,2}(?: +FIPS)? +\d{1,2} [A-Za-z]{3} \d{4}")
# The Cloud test waits this time after its query, so that it also checks a connection that the client starts after
# the query ends (in the background)
LATE_CONNECTION_WAIT_SECONDS = 0.5
# After that wait, a connection that has sent its ClientHello and has no ServerHello yet gets up to this time more, so
# that the test also checks the group that Cloud selects for it. A connection that gets no ServerHello in this time is
# checked by its offer only: a client can end a connection before its handshake, for example after a timeout.
SERVER_HELLO_WAIT_SECONDS = 5
# The timeout of the connection of the local proxy (connect_proxy) to Cloud
PROXY_CONNECT_TIMEOUT_SECONDS = 10
# Client options that select a TLS code path of their own, each with a value that works with Cloud. With each of
# them, the sync client uses a pool of its own in place of the shared pool (for http_proxy, the one that it keeps for
# the host and the proxy). The async client loads the CA file into its TLS context for ca_cert, passes the server
# name with each request and its ping for server_host_name, and makes the TLS connection inside the tunnel of the
# proxy for http_proxy and https_proxy. Not here: verify=False, which would send the Cloud password with no
# certificate check; client_cert, because Cloud has no client certificate for the tests; a proxy URL with https://,
# which needs a TLS proxy; and the native protocol (tcps), which has a Cloud job of its own.
CLOUD_TLS_OPTIONS = ("default", "ca_cert", "server_host_name", "dedicated_pool", "http_proxy", "https_proxy")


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


def server_hello(message: bytes) -> tuple[str, str] | None:
    """The TLS version and the key exchange group of a ServerHello handshake message.

    A HelloRetryRequest has the message type of a ServerHello. With a key_share, it names the group that the server
    selected, and the ServerHello that follows must have the same group (RFC 8446, section 4.2.8). With no key_share
    (only a cookie), the server has selected no group yet: None.
    """
    version, group = int.from_bytes(message[4:6], "big"), None
    # Skip the handshake header, the version, the random, the session ID, the cipher suite and the compression method.
    position = 4 + 2 + 32
    session_id = message[position : position + 1]
    position += 1 + (session_id[0] if session_id else 0) + 2 + 1
    end = min(len(message), position + 2 + int.from_bytes(message[position : position + 2], "big"))
    position += 2
    while position + 4 <= end:
        extension = int.from_bytes(message[position : position + 2], "big")
        length = int.from_bytes(message[position + 2 : position + 4], "big")
        position += 4
        if extension == TLS_SUPPORTED_VERSIONS and length >= 2:
            version = int.from_bytes(message[position : position + 2], "big")
        elif extension == TLS_KEY_SHARE and length >= 2:
            group = int.from_bytes(message[position : position + 2], "big")
        position += length
    if group is None and message[6:38] == HELLO_RETRY_REQUEST_RANDOM:
        return None
    # A TLS 1.2 ServerHello has no key_share
    group_name = "unknown" if group is None else TLS_GROUPS.get(group, f"0x{group:04x}")
    return TLS_VERSIONS.get(version, f"0x{version:04x}"), group_name


def client_hello_groups(message: bytes) -> tuple[str, ...]:
    """The supported_groups of a ClientHello handshake message, in the order of the client."""
    # Skip the handshake header, the version, the random, the session ID, the cipher suites and the compression methods.
    position = 4 + 2 + 32
    for length_size in (1, 2, 1):
        position += length_size + int.from_bytes(message[position : position + length_size], "big")
    end = min(len(message), position + 2 + int.from_bytes(message[position : position + 2], "big"))
    position += 2
    while position + 4 <= end:
        extension = int.from_bytes(message[position : position + 2], "big")
        length = int.from_bytes(message[position + 2 : position + 4], "big")
        position += 4
        if extension == TLS_SUPPORTED_GROUPS:
            codes = message[position + 2 : position + length]
            return tuple(
                TLS_GROUPS.get(code, f"0x{code:04x}")
                for code in (int.from_bytes(codes[i : i + 2], "big") for i in range(0, len(codes) - 1, 2))
            )
        position += length
    return ()


def record_tls(monkeypatch: pytest.MonkeyPatch, *server_hostnames: str) -> tuple[dict, dict]:
    """Record the TLS connections with one of server_hostnames (a host name, or an address that a test dials).

    The first dict maps a connection to the TLS version and the key exchange group of its ServerHello, and the
    second maps it to the offered groups of its ClientHello.

    SSLSocket.group() exists only on Python 3.15 and later, so the version and the group come from the
    ServerHello, and the offered groups from the ClientHello, through the TLS message callback of the context
    (the private debug hook of the ssl module). They are read during the handshake, so a connection that closes
    before the test reads them still counts. A connection with no ServerHello is only in the offers.
    """
    handshakes = {}
    offers = {}
    # The TLS layer can send the host name without its trailing dot
    names = {name.rstrip(".").lower() for name in server_hostnames}

    def on_message(connection, direction, _version, content_type, message_type, data):
        if content_type != TLS_HANDSHAKE or server_name(connection) not in names:
            return
        if direction == "write" and message_type == TLS_CLIENT_HELLO:
            # After a HelloRetryRequest, the second ClientHello offers the same groups
            offers.setdefault(connection, client_hello_groups(data))
        elif direction == "read" and message_type == TLS_SERVER_HELLO:
            # The ServerHello after a HelloRetryRequest replaces the record of the HelloRetryRequest, and a
            # HelloRetryRequest with no group gives no record
            record = server_hello(data)
            if record:
                handshakes[connection] = record

    on_tls_messages(monkeypatch, on_message)
    return handshakes, offers


def on_tls_messages(monkeypatch: pytest.MonkeyPatch, on_message) -> None:
    """Set on_message as the TLS message callback of each context when it wraps a socket or a memory BIO."""
    for name in ("wrap_socket", "wrap_bio"):
        original = getattr(ssl.SSLContext, name)

        def record(context, *args, _original=original, **kwargs):
            context._msg_callback = on_message
            return _original(context, *args, **kwargs)

        monkeypatch.setattr(ssl.SSLContext, name, record)


def record_trust(monkeypatch: pytest.MonkeyPatch, *server_hostnames: str) -> dict:
    """Record what each TLS connection with one of server_hostnames decided about the certificate of the server.

    Maps a connection to a dict: "certificate" is True when the client read the Certificate message of the server
    (also a compressed one), "alerts" are the descriptions of the alerts that the client sent, and "finished" is True
    when the client sent its Finished message. The client decides on the certificate chain when it reads it. It sends
    its Finished only after it accepted the chain, and the alert unknown_ca when no CA certificate that it trusts is
    the root of the chain.
    """
    events = {}
    names = {name.rstrip(".").lower() for name in server_hostnames}

    def on_message(connection, direction, _version, content_type, message_type, _data):
        if server_name(connection) not in names:
            return
        event = events.setdefault(connection, {"certificate": False, "alerts": [], "finished": False})
        if direction == "read" and content_type == TLS_HANDSHAKE and message_type in (TLS_CERTIFICATE, TLS_COMPRESSED_CERTIFICATE):
            event["certificate"] = True
        elif direction == "write" and content_type == TLS_ALERT:
            event["alerts"].append(int(message_type))
        elif direction == "write" and content_type == TLS_HANDSHAKE and message_type == TLS_FINISHED:
            event["finished"] = True

    on_tls_messages(monkeypatch, on_message)
    return events


def wait_for_trust_decisions(events: dict, pause, seconds: float = SERVER_HELLO_WAIT_SECONDS) -> None:
    """Wait up to seconds, with pause(0.05), while a connection of record_trust has sent no alert and no Finished."""
    deadline = time.monotonic() + seconds
    while any(not event["alerts"] and not event["finished"] for event in list(events.values())) and time.monotonic() < deadline:
        pause(0.05)


def ca_refusal_failure(events: dict) -> str | None:
    """Why the client did not refuse the certificate of Cloud with a CA file that has only a new root, or None.

    events are the records of record_trust. No connection may send its Finished, and each connection that read the
    certificate of Cloud must send the alert unknown_ca. A connection that ended before the certificate, for example
    after a network error, made no decision, but at least one connection must read the certificate.
    """
    if any(event["finished"] for event in events.values()):
        return "A TLS connection accepted the certificate of Cloud with a ca_cert file that has only a new root: the client trusts more than its ca_cert file."
    decided = [event for event in events.values() if event["certificate"]]
    if not decided:
        return "No TLS connection to Cloud read the certificate of Cloud."
    for event in decided:
        if TLS_ALERT_UNKNOWN_CA not in event["alerts"]:
            alerts = ", ".join(map(str, event["alerts"])) or "none"
            return f"A TLS connection did not refuse the certificate of Cloud with the alert unknown_ca ({TLS_ALERT_UNKNOWN_CA}). Its alerts: {alerts}."
    return None


def wait_for_server_hellos(handshakes: dict, offers: dict, pause, seconds: float = SERVER_HELLO_WAIT_SECONDS) -> None:
    """Wait up to seconds, with pause(0.05), while a connection of record_tls has a ClientHello and no ServerHello.

    handshakes and offers are the records of record_tls. pause must let the client go on (the event loop of the async
    client runs only while the test waits on it).
    """
    deadline = time.monotonic() + seconds
    while set(offers) - set(handshakes) and time.monotonic() < deadline:
        pause(0.05)


def cloud_location(host: str) -> str:
    """The provider and the region of a Cloud service host name ("aws/us-east-2"), or "unknown"."""
    cloud = CLOUD_HOST.fullmatch(host.rstrip(".").lower())
    return f"{cloud['provider']}/{cloud['region']}" if cloud else "unknown"


def server_name(connection) -> str:
    """The server name of a TLS connection, or its address when the client dials one, without a trailing dot."""
    return (getattr(connection, "server_hostname", None) or "").rstrip(".").lower()


def expected_hybrid_support(version_text: str, version_info: tuple, table: dict = HYBRID_KEX_DEFAULT_SINCE) -> str | None:
    """'yes' or 'no:<reason>': does the TLS library of the ssl module offer X25519MLKEM768 by default, by the table.

    None when OPENSSL_RELEASE or the table cannot place the library. The Cloud test then fails with a message to
    update them: such a library is never "no", because a "no" runtime passes with a classical group.
    """
    match = OPENSSL_RELEASE.fullmatch(version_text)
    if match is None:
        return None
    release = tuple(int(part) for part in match.groups())
    # ssl.OPENSSL_VERSION_INFO keeps the patch release of OpenSSL 3 in another field, but the line is the same
    if tuple(version_info[:2]) != release[:2]:
        return None
    line = release[:2]
    if line in table:
        since = table[line]
        if release >= since:
            return "yes"
    elif line > max(table):
        return "yes"
    else:
        # A line that is earlier than the latest line in the table, and not in it, has no release with the group.
        # The reason names the first release with the group of the next line in the table.
        since = table[min(entry for entry in table if entry > line)]
    return f"no:openssl<{'.'.join(map(str, since))}"


def handshake_failure(hybrid_support: str | None, group: str | None, offered: tuple[str, ...], stack: str, version_text: str) -> str | None:
    """Why one TLS connection of the Cloud test fails, or None when it passes.

    group is the group that Cloud selected, or None when the connection got no ServerHello: then only the offer is
    checked. offered are the groups of the client's ClientHello. The messages show only group names (from
    TLS_GROUPS, or code points), the stack text and the OpenSSL version text.
    """
    offer = ", ".join(offered) or "no groups read"
    if hybrid_support is None:
        return (
            f"OPENSSL_RELEASE and HYBRID_KEX_DEFAULT_SINCE cannot place {version_text!r}: the client offered {offer}, "
            f"Cloud selected {group or 'no group'}. Update them."
        )
    if "X25519" not in offered:
        return f"The client did not offer X25519 with {stack}, it offered {offer}. Check its TLS settings."
    if hybrid_support == "yes":
        if HYBRID_GROUP not in offered:
            return f"The client did not offer {HYBRID_GROUP} with {stack}, it offered {offer}. Check its TLS settings and HYBRID_KEX_DEFAULT_SINCE."
        if group is not None and group != HYBRID_GROUP:
            return f"Cloud selected {group}: the service does not negotiate {HYBRID_GROUP} yet."
        return None
    if HYBRID_GROUP in offered:
        return f"The client offered {HYBRID_GROUP} with {stack}, it offered {offer}. Update HYBRID_KEX_DEFAULT_SINCE."
    if group is not None and group != "X25519":
        return f"Cloud selected {group} with {stack}, expected X25519."
    return None


def connection_failure(handshakes: dict, offers: dict, hybrid_support: str | None, stack: str, version_text: str) -> str | None:
    """The failure of the first TLS connection of the Cloud test that fails, or None when each connection passes.

    handshakes and offers are the records of record_tls. A connection with no ServerHello (one that is still open
    or that the server ended) is checked by its offer.
    """
    for connection in {**offers, **handshakes}:
        group = handshakes[connection][1] if connection in handshakes else None
        failure = handshake_failure(hybrid_support, group, offers.get(connection, ()), stack, version_text)
        if failure:
            return failure
    return None


def ca_file_with_test_root(directory, with_certifi: bool = True) -> str:
    """A CA file in directory with the CA certificates of certifi (with_certifi) and a new root certificate.

    The private key of the new root is not kept, so the root cannot sign a certificate, and no default CA store has
    it. A connection that trusts the new root used the file. With only the new root, no certificate of a server
    has a chain to the file.
    """
    # cryptography comes with the test requirements (pyjwt[crypto])
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "clickhouse-connect test root")])
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    root = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    bundle = b""
    if with_certifi:
        with open(certifi.where(), "rb") as certifi_file:
            bundle = certifi_file.read() + b"\n"
    # A new file with a name of its own: no other process can have written it
    descriptor, path = tempfile.mkstemp(prefix="ca-", suffix=".pem", dir=directory)
    with os.fdopen(descriptor, "wb") as ca_file:
        ca_file.write(bundle + root.public_bytes(serialization.Encoding.PEM))
    return path


def ca_cert_failure(connections, ca_file: str) -> str | None:
    """Why a TLS connection does not trust exactly the CA certificates of ca_file, or None when each one does.

    connections are the connections of record_tls. A client that ignores its ca_cert option uses the default CA
    certificates, and then fails.
    """
    expected = set(ssl.create_default_context(cafile=ca_file).get_ca_certs(binary_form=True))
    for connection in connections:
        if set(connection.context.get_ca_certs(binary_form=True)) != expected:
            return "A TLS connection did not use the CA certificates of the ca_cert option. Check how the client loads them."
    return None


def option_failure(tls_options: str, connections, tunnels: list, shared_pool_size: int, ca_file: str | None, host: str) -> str | None:
    """Why the client did not use its option of CLOUD_TLS_OPTIONS, or None when it did.

    connections are the TLS connections of record_tls, tunnels the tunnels of connect_proxy, and shared_pool_size
    the number of pools in the shared pool of the sync client after the test (0 for the async client). With ca_cert,
    each connection must trust exactly the CA certificates of ca_file; with server_host_name, each connection must
    use host as its server name; with a proxy, each connection must go through a tunnel; and with an option, the
    sync client must not use the shared pool, which has the default TLS settings.
    """
    if tls_options == "ca_cert":
        failure = ca_cert_failure(connections, ca_file) if ca_file else "The ca_cert case has no CA file."
        if failure:
            return failure
    if tls_options == "server_host_name" and any(server_name(connection) != host.rstrip(".").lower() for connection in connections):
        return "A TLS connection did not use the server name of the server_host_name option."
    if tls_options.endswith("_proxy") and len(tunnels) < len(connections):
        return "A TLS connection did not go through the proxy of the option."
    if tls_options != "default" and shared_pool_size:
        return f"The sync client used the shared pool with the option {tls_options}."
    return None


@contextlib.contextmanager
def connect_proxy(target: str):
    """A local HTTP proxy that relays a CONNECT tunnel to target ("host:port") and refuses any other request.

    It yields its URL and the list of its tunnels. The TLS connection inside a tunnel is the one of the client, so the
    test records it as any other connection. While the proxy runs, a TCP connection to the port of target that does
    not come from the proxy is refused, so that a client that connects past the proxy fails. When the block ends, the
    proxy stops: it accepts no more connections and ends its tunnels.
    """
    listener = socket.create_server(("127.0.0.1", 0))
    tunnels: list[str] = []
    sockets = [listener]
    threads: list[threading.Thread] = []
    stopped = threading.Event()
    target_port = int(target.rsplit(":", 1)[1])

    def start(function, *args) -> None:
        thread = threading.Thread(target=function, args=args, name="connect-proxy", daemon=True)
        threads.append(thread)
        thread.start()

    def relay(source: socket.socket, destination: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while data := source.recv(65536):
                destination.sendall(data)
        with contextlib.suppress(OSError):
            destination.shutdown(socket.SHUT_WR)

    def tunnel(connection: socket.socket) -> None:
        # The exceptions of a tunnel are not shown: they can name the host
        with contextlib.suppress(Exception):
            request = b""
            while b"\r\n\r\n" not in request and len(request) < 65536:
                data = connection.recv(4096)
                if not data:
                    return
                request += data
            parts = request.split()
            requested = parts[1].decode("latin-1").lower() if len(parts) > 1 else ""
            if parts[:1] != [b"CONNECT"] or requested != target.lower():
                connection.sendall(b"HTTP/1.1 403 Forbidden\r\n\r\n")
                connection.close()
                return
            host, port = target.rsplit(":", 1)
            try:
                # Shorter than the join at the end of the block, so that no thread of the proxy outlives it
                upstream = socket.create_connection((host, int(port)), timeout=PROXY_CONNECT_TIMEOUT_SECONDS)
                upstream.settimeout(None)
            except OSError:
                connection.sendall(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                connection.close()
                return
            sockets.append(upstream)
            if stopped.is_set():
                # The block ended while the proxy connected
                upstream.close()
                return
            # Counted before the client can start its TLS connection in the tunnel
            tunnels.append(target)
            connection.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
            start(relay, upstream, connection)
            relay(connection, upstream)

    def serve() -> None:
        with contextlib.suppress(OSError):
            while True:
                connection = listener.accept()[0]
                sockets.append(connection)
                start(tunnel, connection)

    originals = {name: socket.socket.__dict__.get(name) for name in ("connect", "connect_ex")}
    original_connect, original_connect_ex = socket.socket.connect, socket.socket.connect_ex

    def refuse_direct(address) -> None:
        if (
            isinstance(address, tuple)
            and len(address) > 1
            and address[1] == target_port
            and threading.current_thread().name != "connect-proxy"
        ):
            raise ConnectionRefusedError(errno.ECONNREFUSED, "A connection past the proxy of the test")

    def connect(sock, address):
        refuse_direct(address)
        return original_connect(sock, address)

    def connect_ex(sock, address):
        refuse_direct(address)
        return original_connect_ex(sock, address)

    start(serve)
    accepting = threads[0]
    socket.socket.connect, socket.socket.connect_ex = connect, connect_ex
    try:
        yield f"http://127.0.0.1:{listener.getsockname()[1]}", tunnels
    finally:
        for name, original in originals.items():
            if original is None:
                delattr(socket.socket, name)
            else:
                setattr(socket.socket, name, original)
        stopped.set()
        # Stop the accept loop first, so that it adds no socket after the list is read. A close alone does not stop a
        # thread that waits on a socket, a shutdown does.
        with contextlib.suppress(OSError):
            listener.shutdown(socket.SHUT_RDWR)
        accepting.join(timeout=2 * PROXY_CONNECT_TIMEOUT_SECONDS)
        for sock in list(sockets):
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            sock.close()
        for thread in list(threads):
            thread.join(timeout=2 * PROXY_CONNECT_TIMEOUT_SECONDS)


def error_chain(ex: BaseException | None) -> list[str]:
    """Exception names and OpenSSL reasons only. The messages can contain the host name."""
    chain: list[str] = []
    while ex is not None and len(chain) < 10:
        # aiohttp's SSL errors subclass ssl.SSLError but have no reason; the reason is on their cause
        reason = getattr(ex, "reason", None) if isinstance(ex, ssl.SSLError) else None
        chain.append(f"{type(ex).__name__}:{reason}" if reason else type(ex).__name__)
        ex = ex.__cause__ or ex.__context__
    return chain


def pause_for(client_mode: str, call):
    """A function that waits for its argument in seconds and lets the client of client_mode go on."""

    def pause(seconds: float) -> None:
        if client_mode == "sync":
            time.sleep(seconds)
        else:
            # The tasks of the async client run only while the loop of the test runs
            call(asyncio.sleep, seconds)

    return pause


@pytest.mark.pq_tls
@pytest.mark.parametrize("tls_options", CLOUD_TLS_OPTIONS)
def test_cloud_tls_key_exchange(request, tls_options, client_mode, client_factory, call, monkeypatch, record_property, tmp_path):
    """The default TLS settings, and each option of CLOUD_TLS_OPTIONS, complete a TLS 1.3 handshake with Cloud,
    with the hybrid X25519MLKEM768 group.

    A Cloud service that selects a classical group fails the test. Each client offer must include the classical
    fallback X25519. The expected hybrid support of the runtime comes from HYBRID_KEX_DEFAULT_SINCE: a runtime
    marked "no" must not offer X25519MLKEM768 and must negotiate X25519, and a runtime that the table cannot place
    fails. The test checks each TLS connection to Cloud until LATE_CONNECTION_WAIT_SECONDS after the query and the
    ping, and waits up to SERVER_HELLO_WAIT_SECONDS more for a ServerHello that has not come yet: the offer of each
    ClientHello, and the TLS version and the group of each ServerHello. It also checks that
    the client used its option (option_failure): with ca_cert, a CA file with the CA certificates of certifi and a
    new root, each connection trusts exactly the CA certificates of the file; with server_host_name, each connection
    sends the name; with a proxy, each connection goes through it; and the sync client does not use the shared pool.
    The Cloud job fails when the test does not pass with a hybrid handshake.
    """
    # The PQ-TLS summary counts the runs of the body, also a second run in the same call
    record_property("pq_tls_run", client_mode)
    # Not an argument of the test: pytest prints the arguments of a failed test, and they must not show the host.
    test_config = request.getfixturevalue("test_config")
    if not test_config.cloud:
        pytest.skip("Requires ClickHouse Cloud")
    ca_file = ca_file_with_test_root(tmp_path) if tls_options == "ca_cert" else None
    # The server_host_name case dials an address of the service, with its name as the server name for the TLS
    # certificate and the Host header, as with a tunnel. The recorder also records the connections to the address,
    # so that a TLS connection that does not send the name fails. The test does not check the Host header.
    address = ""
    if tls_options == "server_host_name":
        address = socket.getaddrinfo(test_config.host, test_config.port, socket.AF_INET, socket.SOCK_STREAM)[0][4][0]
    recorded_handshakes, recorded_offers = record_tls(monkeypatch, test_config.host, *([address] if address else []))
    if client_mode == "sync":
        # A sync client with the defaults uses the shared pool, which keeps the connections of the session client.
        # Close them, so that the client opens a new TLS connection.
        httputil.default_pool_manager().clear()

    pause = pause_for(client_mode, call)
    error = []
    result = pinged = None
    tunnels: list = []
    proxy = None
    shared_pool_size = 0
    # The logs and the error messages of a failed connection can show the host.
    log_threshold = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        proxy_target = f"{test_config.host}:{test_config.port}"
        with connect_proxy(proxy_target) if tls_options.endswith("_proxy") else contextlib.nullcontext((None, tunnels)) as (proxy, tunnels):
            if tls_options == "server_host_name":
                options = {"host": address, "server_host_name": test_config.host}
            else:
                options = {
                    "default": {},
                    "ca_cert": {"ca_cert": ca_file},
                    # The async client has no shared pool and ignores the option: its case checks the defaults
                    "dedicated_pool": {"dedicated_pool": True},
                    "http_proxy": {"http_proxy": proxy},
                    "https_proxy": {"https_proxy": proxy},
                }[tls_options]
            client = client_factory(interface="https", **options)
            result = call(client.command, "SELECT 1")
            # The async client sends the server name of server_host_name with its ping on its own
            pinged = call(client.ping)
            pause(LATE_CONNECTION_WAIT_SECONDS)
            wait_for_server_hellos(recorded_handshakes, recorded_offers, pause)
    except Exception as ex:  # noqa: BLE001
        error = error_chain(ex)
    finally:
        logging.disable(log_threshold)
    if tls_options == "http_proxy" and proxy:
        # The sync client keeps a proxy pool for each host and proxy: close the one of the proxy of this test
        for key in [key for key in httputil._proxy_managers if key.endswith(f"__{proxy}")]:
            httputil._close_pool_manager(httputil._proxy_managers.pop(key))
    if client_mode == "sync":
        # The shared pool has the default TLS settings: with an option, the client must not use it
        shared_pool_size = len(httputil.default_pool_manager().pools)
        # The recorder stays on the new connection: close it, so that later tests do not reuse it
        httputil.default_pool_manager().clear()
    # A copy of each record: a connection of another thread can still add to them. The handshakes first: a
    # connection writes its ClientHello before it reads its ServerHello, so each handshake then has its offer.
    handshakes = dict(recorded_handshakes)
    offers = dict(recorded_offers)

    # The expected support. A client offer that differs fails the test, for example after a backport,
    # so that the table is updated.
    hybrid_support = expected_hybrid_support(ssl.OPENSSL_VERSION, ssl.OPENSSL_VERSION_INFO)
    stack = f"{' '.join(ssl.OPENSSL_VERSION.split()[:2])} Python {platform.python_version()}"
    location = cloud_location(test_config.host)
    for version, group in handshakes.values():
        record_property(
            "pq_tls",
            f"PQ-TLS protocol=https tls={version} group={group} hybrid_support={hybrid_support or 'unknown'} "
            # strict=1: the group check is always on. The other ClickHouse clients log the same fields.
            f"stack={stack} cloud={location} strict=1 client={client_mode} options={tls_options}",
        )
    # Outside of the except block, so the failure does not keep the original exception
    if error:
        pytest.fail(f"The connection or the query failed: {' <- '.join(error)}", pytrace=False)
    # Not an assert: pytest prints both sides of a failed comparison, and the response can contain server text
    if result != 1:
        pytest.fail("SELECT 1 did not return 1", pytrace=False)
    if not pinged:
        pytest.fail("The ping failed", pytrace=False)
    assert handshakes, "No TLS handshake was recorded"
    assert {version for version, _ in handshakes.values()} == {"TLSv1.3"}
    # Each connection on its own, also one with no ServerHello
    failure = connection_failure(handshakes, offers, hybrid_support, stack, ssl.OPENSSL_VERSION)
    # The value of the option on each connection, so that a client that ignores the option fails too
    failure = failure or option_failure(tls_options, {**offers, **handshakes}, tunnels, shared_pool_size, ca_file, test_config.host)
    if failure:
        pytest.fail(failure, pytrace=False)


def test_cloud_tls_ca_cert_refused(request, client_mode, client_factory, call, monkeypatch, tmp_path):
    """With a ca_cert file that has only a new root, the client refuses the certificate of Cloud: each TLS connection
    to Cloud that reads the certificate sends the alert unknown_ca and no Finished, and the query fails.

    The case ca_cert of test_cloud_tls_key_exchange checks the CA certificates that each connection loaded. A client
    that also trusts other CA certificates, for example its defaults or a CA directory, which OpenSSL loads only when
    it needs a certificate, can pass that check. With this file, such a client accepts the certificate of Cloud and
    fails. The test judges by the TLS messages of the client, not by the error of the query.
    """
    test_config = request.getfixturevalue("test_config")
    if not test_config.cloud:
        pytest.skip("Requires ClickHouse Cloud")
    ca_file = ca_file_with_test_root(tmp_path, with_certifi=False)
    recorded = record_trust(monkeypatch, test_config.host)
    if client_mode == "sync":
        # A client that uses the shared pool in place of its own must open a new connection, which the test records
        httputil.default_pool_manager().clear()
    pause = pause_for(client_mode, call)
    query_failed = False
    # The logs, the warnings and the error messages of a failed connection can show the host: a client that does not
    # check the certificate, which this test is for, gets a urllib3 warning with the host.
    log_threshold = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            try:
                client = client_factory(interface="https", ca_cert=ca_file)
                call(client.command, "SELECT 1")
            except Exception:  # noqa: BLE001
                query_failed = True
            pause(LATE_CONNECTION_WAIT_SECONDS)
            wait_for_trust_decisions(recorded, pause)
    finally:
        logging.disable(log_threshold)
    if client_mode == "sync":
        httputil.default_pool_manager().clear()
    failure = ca_refusal_failure(dict(recorded))
    if failure:
        pytest.fail(failure, pytrace=False)
    if not query_failed:
        pytest.fail("The query passed with a ca_cert file that has only a new root.", pytrace=False)
