import contextlib
import socket
import ssl
import threading
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import urlencode, urlsplit

import certifi
import pytest

from clickhouse_connect.driver.models import SettingDef
from tests.integration_tests.conftest import nullable_tuple_settings
from tests.integration_tests.test_http_retries import _RetryHandler, _RetryProxy
from tests.integration_tests.test_tls import (
    HELLO_RETRY_REQUEST_RANDOM,
    HYBRID_GROUP,
    HYBRID_KEX_DEFAULT_SINCE,
    ca_cert_failure,
    ca_file_with_test_root,
    cert_dir,
    connect_proxy,
    connection_failure,
    expected_hybrid_support,
    handshake_failure,
    option_failure,
    record_tls,
    server_hello,
)

TEST_CA = f"{cert_dir}ca.crt"


@pytest.mark.parametrize("value", ["0", "1"])
@pytest.mark.parametrize("readonly", [0, 1])
def test_nullable_tuple_settings_available(value, readonly):
    name = "allow_experimental_nullable_tuple_type"
    client = SimpleNamespace(server_settings={name: SettingDef(name, value, readonly)})

    assert nullable_tuple_settings(client) == {name: 1}


def test_nullable_tuple_settings_unavailable():
    client = SimpleNamespace(server_settings={})

    with pytest.raises(pytest.skip.Exception, match=r"Server does not support Nullable\(Tuple"):
        nullable_tuple_settings(client)


@pytest.mark.parametrize("fault", ["disconnect", "progress_headers", "status_only", 429, 503, 504, None])
def test_retry_proxy_waits_for_query_release_before_fault(monkeypatch, fault):
    proxy = _RetryProxy.__new__(_RetryProxy)
    proxy.upstream = urlsplit("http://localhost:8123")
    proxy.observer = Mock()
    proxy.observer.command.side_effect = [1, 1, 0]
    proxy.statuses = []
    proxy.fault = fault
    query_id = "user_1 + '&"
    handler = SimpleNamespace(
        server=proxy,
        path=f"/?{urlencode({'query_id': query_id})}",
        headers={},
        rfile=BytesIO(),
        wfile=BytesIO(),
        connection=Mock(),
        send_response=Mock(),
        send_header=Mock(),
        end_headers=Mock(),
    )
    upstream = Mock()
    upstream.getresponse.return_value = SimpleNamespace(status=200, read=lambda: b"13\n", getheaders=lambda: [])
    monkeypatch.setattr("tests.integration_tests.test_http_retries.HTTPConnection", Mock(return_value=upstream))
    sleep = Mock()
    monkeypatch.setattr("tests.integration_tests.test_http_retries.time.sleep", sleep)

    def assert_query_released(*_args):
        assert proxy.observer.command.call_count == (3 if fault is not None else 0)

    handler.send_response.side_effect = assert_query_released
    handler.connection.shutdown.side_effect = assert_query_released
    handler.wfile.flush = Mock(side_effect=assert_query_released)
    _RetryHandler.do_POST(handler)

    assert proxy.statuses == [200]
    assert proxy.fault is None
    assert proxy.observer.command.call_count == (3 if fault is not None else 0)
    assert sleep.call_count == (2 if fault is not None else 0)
    for args, kwargs in proxy.observer.command.call_args_list:
        assert args == ("SELECT count() FROM system.processes WHERE query_id = {query_id:String}",)
        assert kwargs == {"parameters": {"query_id": query_id}}


def test_retry_proxy_query_release_timeout(monkeypatch):
    proxy = _RetryProxy.__new__(_RetryProxy)
    proxy.observer = Mock()
    proxy.observer.command.return_value = 1
    monkeypatch.setattr("tests.integration_tests.test_http_retries.time.monotonic", Mock(side_effect=[0, 10]))

    with pytest.raises(AssertionError, match="Query user_1 is still in system.processes after 10 seconds"):
        proxy.wait_for_query("/?query_id=user_1")

    proxy.observer.command.assert_called_once()


@pytest.mark.parametrize(
    "version_text, version_info, expected",
    [
        ("OpenSSL 3.5.10 1 Dec 2026", (3, 5, 0, 10, 0), "yes"),
        ("OpenSSL 3.6.0 1 Oct 2025", (3, 6, 0, 0, 0), "yes"),
        ("OpenSSL 4.0.0 14 Apr 2026", (4, 0, 0, 0, 0), "yes"),
        ("OpenSSL 3.4.3 30 Sep 2025", (3, 4, 0, 3, 0), "no:openssl<3.5.0"),
        ("OpenSSL 3.0.22 25 Aug 2026", (3, 0, 0, 22, 0), "no:openssl<3.5.0"),
        ("OpenSSL 1.1.1w  11 Sep 2023", (1, 1, 1, 23, 15), "no:openssl<3.5.0"),
        ("OpenSSL 1.1.1za  26 Jun 2024", (1, 1, 1, 27, 15), "no:openssl<3.5.0"),
        ("OpenSSL 3.0.0 7 sep 2021", (3, 0, 0, 0, 0), "no:openssl<3.5.0"),
        ("OpenSSL 1.1.1k  FIPS 25 Mar 2021", (1, 1, 1, 11, 15), "no:openssl<3.5.0"),
        ("OpenSSL 1.1.1g FIPS  21 Apr 2020", (1, 1, 1, 7, 15), "no:openssl<3.5.0"),
        # Development and pre-release builds, forks, other TLS libraries, and texts that do not parse
        ("OpenSSL 3.6.0-dev ", (3, 6, 0, 0, 0), None),
        ("OpenSSL 3.5.0-alpha1 20 Feb 2025", (3, 5, 0, 0, 1), None),
        ("OpenSSL 3.1.5+quic 30 Jan 2024", (3, 1, 0, 5, 0), None),
        ("OpenSSL 3.0.22 25 Aug 2026 (vendor build)", (3, 0, 0, 22, 0), None),
        ("OpenSSL 1.1.1 (compatible; BoringSSL)", (1, 1, 1, 0, 15), None),
        ("OpenSSL 1.1.1 (compatible; AWS-LC 1.48.0)", (1, 1, 1, 0, 15), None),
        ("LibreSSL 3.8.2", (2, 0, 0, 0, 0), None),
        ("", (3, 5, 0, 10, 0), None),
        # The version text and the version number do not agree
        ("OpenSSL 3.5.10 1 Dec 2026", (3, 0, 0, 22, 0), None),
    ],
)
def test_expected_hybrid_support(version_text, version_info, expected):
    assert expected_hybrid_support(version_text, version_info) == expected


def test_hybrid_kex_default_since_entries():
    """Each entry gives a release of its own line."""
    assert HYBRID_KEX_DEFAULT_SINCE
    for line, since in HYBRID_KEX_DEFAULT_SINCE.items():
        assert len(line) == 2 and len(since) == 3 and since[:2] == line


@pytest.mark.parametrize(
    "version_text, version_info, expected",
    [
        ("OpenSSL 3.0.29 1 Jan 2027", (3, 0, 0, 29, 0), "no:openssl<3.0.30"),
        ("OpenSSL 3.0.30 1 Feb 2027", (3, 0, 0, 30, 0), "yes"),
        ("OpenSSL 3.2.6 30 Sep 2025", (3, 2, 0, 6, 0), "no:openssl<3.5.0"),
        ("OpenSSL 3.5.0 8 Apr 2025", (3, 5, 0, 0, 0), "yes"),
        ("OpenSSL 1.1.1w  11 Sep 2023", (1, 1, 1, 23, 15), "no:openssl<3.0.30"),
    ],
)
def test_expected_hybrid_support_backport(version_text, version_info, expected):
    """A backport to an older release line is an entry for that line, not a lower threshold for all lines."""
    table = {(3, 0): (3, 0, 30), (3, 5): (3, 5, 0)}
    assert expected_hybrid_support(version_text, version_info, table) == expected


HYBRID_OFFER = (HYBRID_GROUP, "X25519", "secp256r1")
CLASSICAL_OFFER = ("X25519", "secp256r1")


@pytest.mark.parametrize(
    "hybrid_support, group, offered, expected",
    [
        ("yes", HYBRID_GROUP, HYBRID_OFFER, None),
        ("yes", "X25519", HYBRID_OFFER, "Cloud selected X25519: the service does not negotiate X25519MLKEM768 yet."),
        ("yes", "X25519", CLASSICAL_OFFER, "The client did not offer X25519MLKEM768 with "),
        ("yes", HYBRID_GROUP, (HYBRID_GROUP,), "The client did not offer X25519 with "),
        ("yes", HYBRID_GROUP, (), "it offered no groups read."),
        ("no:openssl<3.5.0", "X25519", CLASSICAL_OFFER, None),
        ("no:openssl<3.5.0", "secp256r1", CLASSICAL_OFFER, "Cloud selected secp256r1 with "),
        ("no:openssl<3.5.0", HYBRID_GROUP, HYBRID_OFFER, "The client offered X25519MLKEM768 with "),
        ("no:openssl<3.5.0", "X25519", ("secp256r1",), "The client did not offer X25519 with "),
        # A runtime that the table cannot place fails, also with a classical or an empty offer
        (None, "X25519", CLASSICAL_OFFER, "cannot place 'LibreSSL 3.8.2'"),
        (None, HYBRID_GROUP, HYBRID_OFFER, "cannot place 'LibreSSL 3.8.2'"),
        (None, "X25519", (), "cannot place 'LibreSSL 3.8.2'"),
        # A connection with no ServerHello: only its offer is checked
        ("yes", None, HYBRID_OFFER, None),
        ("yes", None, CLASSICAL_OFFER, "The client did not offer X25519MLKEM768 with "),
        ("yes", None, (HYBRID_GROUP,), "The client did not offer X25519 with "),
        ("no:openssl<3.5.0", None, CLASSICAL_OFFER, None),
        ("no:openssl<3.5.0", None, HYBRID_OFFER, "The client offered X25519MLKEM768 with "),
        ("no:openssl<3.5.0", None, ("secp256r1",), "The client did not offer X25519 with "),
        (None, None, CLASSICAL_OFFER, "Cloud selected no group. Update them."),
    ],
)
def test_handshake_failure(hybrid_support, group, offered, expected):
    failure = handshake_failure(hybrid_support, group, offered, "LibreSSL 3.8.2 Python 3.12", "LibreSSL 3.8.2")
    if expected is None:
        assert failure is None
    else:
        assert failure is not None and expected in failure


@pytest.mark.parametrize(
    "handshakes, offers, expected",
    [
        ({"a": ("TLSv1.3", HYBRID_GROUP)}, {"a": HYBRID_OFFER}, None),
        ({"a": ("TLSv1.3", "X25519")}, {"a": HYBRID_OFFER}, "Cloud selected X25519: "),
        # A connection with no ServerHello: its offer is checked
        ({}, {"a": HYBRID_OFFER}, None),
        ({"a": ("TLSv1.3", HYBRID_GROUP)}, {"a": HYBRID_OFFER, "b": HYBRID_OFFER}, None),
        ({"a": ("TLSv1.3", HYBRID_GROUP)}, {"a": HYBRID_OFFER, "b": CLASSICAL_OFFER}, "The client did not offer X25519MLKEM768 with "),
        ({}, {"b": CLASSICAL_OFFER}, "The client did not offer X25519MLKEM768 with "),
        # A ServerHello with no recorded ClientHello fails on its empty offer
        ({"a": ("TLSv1.3", HYBRID_GROUP)}, {}, "it offered no groups read."),
        ({}, {}, None),
    ],
)
def test_connection_failure(handshakes, offers, expected):
    failure = connection_failure(handshakes, offers, "yes", "OpenSSL 3.5.5 Python 3.12", "OpenSSL 3.5.5 27 Jan 2026")
    if expected is None:
        assert failure is None
    else:
        assert failure is not None and expected in failure


def tls_context(*ca_files: str) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    for ca_file in ca_files:
        context.load_verify_locations(cafile=ca_file)
    return context


@pytest.mark.parametrize(
    "ca_files, expected",
    [
        ([(certifi.where(),)], None),
        ([(certifi.where(),), (certifi.where(),)], None),
        ([], None),
        # No CA certificates, other ones, or more than those of the option
        ([()], "did not use the CA certificates of the ca_cert option"),
        ([(certifi.where(),), (TEST_CA,)], "did not use the CA certificates of the ca_cert option"),
        ([(certifi.where(), TEST_CA)], "did not use the CA certificates of the ca_cert option"),
    ],
)
def test_ca_cert_failure(ca_files, expected):
    connections = [SimpleNamespace(context=tls_context(*files)) for files in ca_files]
    failure = ca_cert_failure(connections, certifi.where())
    if expected is None:
        assert failure is None
    else:
        assert failure is not None and expected in failure


@pytest.mark.parametrize(
    "tls_options, ca_files, tunnels, shared_pool_size, expected",
    [
        ("default", [(certifi.where(),)], [], 1, None),
        ("default", [()], [], 0, None),
        ("ca_cert", [(certifi.where(),)], [], 0, None),
        ("ca_cert", [()], [], 0, "did not use the CA certificates of the ca_cert option"),
        ("ca_cert", [(certifi.where(),)], [], 1, "used the shared pool with the option ca_cert"),
        ("server_host_name", [()], [], 0, None),
        ("server_host_name", [(), "Service.Example.Test."], [], 0, None),
        ("server_host_name", [(), "192.0.2.1"], [], 0, "did not use the server name of the server_host_name option"),
        ("server_host_name", [(), None], [], 0, "did not use the server name of the server_host_name option"),
        ("server_host_name", [()], [], 1, "used the shared pool with the option server_host_name"),
        ("dedicated_pool", [()], [], 0, None),
        ("dedicated_pool", [()], [], 2, "used the shared pool with the option dedicated_pool"),
        ("http_proxy", [(), ()], [b"t", b"t"], 0, None),
        ("https_proxy", [()], [b"t"], 0, None),
        ("https_proxy", [(), ()], [b"t"], 0, "did not go through the proxy of the option"),
        ("http_proxy", [()], [], 0, "did not go through the proxy of the option"),
        ("http_proxy", [()], [b"t"], 1, "used the shared pool with the option http_proxy"),
    ],
)
def test_option_failure(tls_options, ca_files, tunnels, shared_pool_size, expected):
    # A string or None in ca_files is the server name of a connection with no CA certificates
    connections = [
        SimpleNamespace(context=tls_context(), server_hostname=files)
        if not isinstance(files, tuple)
        else SimpleNamespace(context=tls_context(*files), server_hostname="service.example.test")
        for files in ca_files
    ]
    failure = option_failure(tls_options, connections, tunnels, shared_pool_size, certifi.where(), "service.example.test")
    if expected is None:
        assert failure is None
    else:
        assert failure is not None and expected in failure


def test_ca_file_with_test_root(tmp_path):
    """The file has the CA certificates of certifi and one more."""
    loaded = set(tls_context(ca_file_with_test_root(tmp_path)).get_ca_certs(binary_form=True))
    from_certifi = set(tls_context(certifi.where()).get_ca_certs(binary_form=True))
    assert from_certifi < loaded and len(loaded - from_certifi) == 1


def hello_retry_request(*extensions: tuple[int, bytes]) -> bytes:
    """A HelloRetryRequest handshake message with TLS_AES_128_GCM_SHA256 and the given extensions."""
    body = b"".join(code.to_bytes(2, "big") + len(data).to_bytes(2, "big") + data for code, data in extensions)
    message = b"\x03\x03" + HELLO_RETRY_REQUEST_RANDOM + b"\x00" + b"\x13\x01" + b"\x00" + len(body).to_bytes(2, "big") + body
    return b"\x02" + len(message).to_bytes(3, "big") + message


def test_server_hello_hello_retry_request():
    """A HelloRetryRequest with a key_share names the group of the handshake, one with only a cookie no group."""
    supported_versions = (43, b"\x03\x04")
    assert server_hello(hello_retry_request(supported_versions, (51, b"\x00\x17"))) == ("TLSv1.3", "secp256r1")
    assert server_hello(hello_retry_request(supported_versions, (44, b"\x00\x02ab"))) is None


def local_tls_server(server_group: str, maximum_version: ssl.TLSVersion, sent: list) -> ssl.SSLContext:
    """A TLS server context that allows only server_group, and adds each ServerHello message that it sends to sent
    (a HelloRetryRequest has the same message type)."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(f"{cert_dir}server.crt", f"{cert_dir}server.key")
    context.maximum_version = maximum_version
    try:
        context.set_ecdh_curve(server_group)
    except (ValueError, ssl.SSLError):
        # Python 3.10, and a Python with OpenSSL 1.1.1, set the group through an EC key, and X25519 has none
        if server_group != "X25519":
            raise
        pytest.skip("set_ecdh_curve() of this Python cannot select X25519")

    def record_server_hellos(_connection, direction, _version, content_type, message_type, data):
        if direction == "write" and content_type == 22 and message_type == 2:
            sent.append(bytes(data))

    context._msg_callback = record_server_hellos
    return context


def hello_retry_requests(sent: list) -> int:
    """The number of HelloRetryRequest messages in the ServerHello messages of local_tls_server."""
    return sum(message[6:38] == HELLO_RETRY_REQUEST_RANDOM for message in sent)


def skip_other_key_shares(retry: bool, sent: list) -> None:
    """Skip when the default key shares of the client gave another handshake than the case needs.

    The cases expect the key shares of the OpenSSL defaults: X25519 (and X25519MLKEM768 on OpenSSL 3.5), not P-256.
    An OpenSSL configuration with other key shares gives a HelloRetryRequest for another group. The records of the
    recorder stay right, but the case does not test the handshake of its name.
    """
    if (hello_retry_requests(sent) == 1) != retry:
        pytest.skip("The default key shares of this OpenSSL configuration give another handshake")


def test_record_tls_hello_retry_request(monkeypatch):
    """A connection that ends after a HelloRetryRequest has the group that the server asked for, and the
    ServerHello that follows replaces it."""
    sent = []
    # The client offers P-256 with no key share, so the server asks for one
    server_context = local_tls_server("prime256v1", ssl.TLSVersion.TLSv1_3, sent)
    client_in, client_out, server_in, server_out = (ssl.MemoryBIO() for _ in range(4))
    # Before record_tls, so that the server keeps its own message callback
    server = server_context.wrap_bio(server_in, server_out, server_side=True)
    handshakes, offers = record_tls(monkeypatch, "server1.clickhouse.test")
    client = ssl.create_default_context(cafile=TEST_CA).wrap_bio(client_in, client_out, server_hostname="server1.clickhouse.test")
    with pytest.raises(ssl.SSLWantReadError):
        client.do_handshake()
    server_in.write(client_out.read())
    with pytest.raises(ssl.SSLWantReadError):
        server.do_handshake()
    skip_other_key_shares(True, sent)
    # The HelloRetryRequest
    client_in.write(server_out.read())
    with pytest.raises(ssl.SSLWantReadError):
        client.do_handshake()
    assert client.version() is None
    assert list(handshakes.values()) == [("TLSv1.3", "secp256r1")]
    assert [("X25519" in offer, "secp256r1" in offer) for offer in offers.values()] == [(True, True)]
    for _ in range(3):
        server_in.write(client_out.read())
        with contextlib.suppress(ssl.SSLWantReadError):
            server.do_handshake()
        client_in.write(server_out.read())
        with contextlib.suppress(ssl.SSLWantReadError):
            client.do_handshake()
    assert client.version() == "TLSv1.3"
    assert list(handshakes.values()) == [("TLSv1.3", "secp256r1")]


def handshake_in_memory(client, server, client_in, client_out, server_in, server_out) -> None:
    """A fixed number of handshake rounds between two SSLObjects: a handshake that does not end in them is not
    complete afterwards, the rounds do not wait."""
    for _ in range(5):
        with contextlib.suppress(ssl.SSLWantReadError):
            client.do_handshake()
        server_in.write(client_out.read())
        with contextlib.suppress(ssl.SSLWantReadError):
            server.do_handshake()
        client_in.write(server_out.read())


@pytest.mark.parametrize("transport", ["memory", "socket"])
@pytest.mark.parametrize(
    "server_group, maximum_version, expected, retry",
    [
        # A group with a key share in the default offer: one ServerHello
        ("X25519", ssl.TLSVersion.TLSv1_3, ("TLSv1.3", "X25519"), False),
        # A group of the default offer with no key share: a HelloRetryRequest, then the ServerHello
        ("prime256v1", ssl.TLSVersion.TLSv1_3, ("TLSv1.3", "secp256r1"), True),
        # A TLS 1.2 ServerHello has no key_share: the group is in a later message
        ("secp384r1", ssl.TLSVersion.TLSv1_2, ("TLSv1.2", "unknown"), False),
    ],
    ids=["key_share", "hello_retry_request", "tls1.2"],
)
def test_record_tls_completed_handshake(monkeypatch, transport, server_group, maximum_version, expected, retry):
    """The recorder of the Cloud test reads the TLS version and the group of a complete handshake between a client
    with the default settings and a local server that allows only server_group.

    The server can select no other group, its version() is the version that it negotiated, and its own message
    callback keeps the ServerHello messages that it sent, so the test knows whether it sent a HelloRetryRequest. The
    memory transport goes through wrap_bio (the async client), the socket transport through wrap_socket (the sync
    client).
    """
    sent = []
    server_context = local_tls_server(server_group, maximum_version, sent)
    client_context = ssl.create_default_context(cafile=TEST_CA)
    with contextlib.ExitStack() as stack:
        client, server, (handshakes, offers) = local_handshake(
            transport,
            server_context,
            client_context,
            "server1.clickhouse.test",
            stack,
            lambda: record_tls(monkeypatch, "server1.clickhouse.test"),
        )
        assert (client.version(), server.version()) == (expected[0], expected[0])
    assert list(handshakes.values()) == [expected]
    assert list(offers) == list(handshakes)
    assert len(sent) == 1 + hello_retry_requests(sent)
    skip_other_key_shares(retry, sent)


def local_handshake(transport: str, server_context, client_context, server_hostname: str, stack, record):
    """A complete handshake of a client with client_context and server_hostname, and a server with server_context.

    The memory transport goes through wrap_bio, the socket transport through wrap_socket over a socket pair. record()
    runs after the server is wrapped, so that the server keeps its own message callback, and before the client is.
    stack closes the sockets. Returns the client, the server and the result of record(). A handshake that does not end
    is not complete afterwards: the memory rounds do not wait, and the sockets have a timeout.
    """
    if transport == "memory":
        bios = [ssl.MemoryBIO() for _ in range(4)]
        server = server_context.wrap_bio(bios[2], bios[3], server_side=True)
        recorded = record()
        client = client_context.wrap_bio(bios[0], bios[1], server_hostname=server_hostname)
        handshake_in_memory(client, server, *bios)
        return client, server, recorded
    client_socket, server_socket = socket.socketpair()
    for sock in (client_socket, server_socket):
        sock.settimeout(5)
        stack.callback(sock.close)
    server = server_context.wrap_socket(server_socket, server_side=True, do_handshake_on_connect=False)
    stack.callback(server.close)
    recorded = record()
    client = client_context.wrap_socket(client_socket, server_hostname=server_hostname, do_handshake_on_connect=False)
    stack.callback(client.close)
    errors = []

    def accept():
        try:
            server.do_handshake()
        except Exception as ex:  # noqa: BLE001
            errors.append(ex)

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    client.do_handshake()
    thread.join(10)
    assert not thread.is_alive() and not errors
    return client, server, recorded


@pytest.mark.parametrize("transport", ["memory", "socket"])
@pytest.mark.parametrize(
    "server_hostname, recorded",
    [
        # The second name of record_tls: the address that the server_host_name case dials
        ("127.0.0.1", True),
        # The same name with a trailing dot and in capitals
        ("SERVER1.clickhouse.test.", True),
        ("server2.clickhouse.test", False),
    ],
    ids=["address", "name_with_dot", "other_name"],
)
def test_record_tls_server_names(monkeypatch, transport, server_hostname, recorded):
    """The recorder records the TLS connections to each of its names, and no connection to another name."""
    sent = []
    server_context = local_tls_server("prime256v1", ssl.TLSVersion.TLSv1_3, sent)
    client_context = ssl.create_default_context(cafile=TEST_CA)
    # The certificate is for server1.clickhouse.test: the client checks its CA, not its name
    client_context.check_hostname = False
    with contextlib.ExitStack() as stack:
        client, _, (handshakes, offers) = local_handshake(
            transport,
            server_context,
            client_context,
            server_hostname,
            stack,
            lambda: record_tls(monkeypatch, "server1.clickhouse.test", "127.0.0.1"),
        )
        assert client.version() == "TLSv1.3"
    assert sent
    assert (list(handshakes.values()), len(offers)) == (([("TLSv1.3", "secp256r1")], 1) if recorded else ([], 0))


@contextlib.contextmanager
def local_listener():
    """A local TCP listener that accepts connections and does nothing with them. It yields its port."""
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(5)
        yield listener.getsockname()[1]


def proxy_reply(proxy: str, target: str) -> bytes:
    """The reply of the proxy at the URL proxy to a CONNECT request for target, read with a timeout."""
    port = int(proxy.rsplit(":", 1)[1])
    with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
        client.sendall(f"CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n".encode())
        return client.recv(1024)


def test_connect_proxy_tunnel_and_direct_connections():
    """The proxy relays a CONNECT to its target, and while it runs, a connection to the port of the target that
    does not come from the proxy is refused. After the block, such a connection works again."""
    with local_listener() as port:
        target = f"127.0.0.1:{port}"
        with connect_proxy(target) as (proxy, tunnels):
            assert proxy_reply(proxy, target).startswith(b"HTTP/1.1 200 ")
            assert tunnels == [target]
            with pytest.raises(ConnectionRefusedError):
                socket.create_connection(("127.0.0.1", port), timeout=3)
        socket.create_connection(("127.0.0.1", port), timeout=3).close()


def test_connect_proxy_upstream_refused():
    """A CONNECT whose target refuses the connection gets an answer at once, it does not wait for the timeout."""
    with socket.socket() as reserved:
        # A port that is bound and does not listen refuses each connection
        reserved.bind(("127.0.0.1", 0))
        target = f"127.0.0.1:{reserved.getsockname()[1]}"
        with connect_proxy(target) as (proxy, tunnels):
            assert proxy_reply(proxy, target).startswith(b"HTTP/1.1 502 ")
            assert tunnels == []


def test_connect_proxy_stops():
    """After the block, the proxy accepts no connection and none of its threads runs."""
    with local_listener() as port:
        with connect_proxy(f"127.0.0.1:{port}") as (proxy, _):
            assert proxy_reply(proxy, "other.example.test:443").startswith(b"HTTP/1.1 403 ")
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection(("127.0.0.1", int(proxy.rsplit(":", 1)[1])), timeout=3)
    assert not [thread for thread in threading.enumerate() if thread.name == "connect-proxy"]


def test_option_failure_ca_cert_without_file():
    assert option_failure("ca_cert", [], [], 0, None, "service.example.test") == "The ca_cert case has no CA file."
