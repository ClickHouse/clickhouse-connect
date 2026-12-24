import importlib
import io
import sys
from unittest.mock import Mock

import pytest

import clickhouse_connect
from clickhouse_connect.driver import compression, httputil
from clickhouse_connect.driver._backend import httpcommon
from clickhouse_connect.driver.compression import _lz4_frame, _zstd_compress, _zstd_decompress, _zstd_decompressor
from clickhouse_connect.driver.exceptions import ProgrammingError


def test_zstd_round_trip():
    data = b"clickhouse zstd round trip " * 100
    assert _zstd_decompress(_zstd_compress(data)) == data


def test_zstd_incremental_decompression():
    data = b"clickhouse zstd incremental " * 100
    compressed = _zstd_compress(data)
    decompressor = _zstd_decompressor()
    out = b"".join(decompressor.decompress(compressed[i : i + 64]) for i in range(0, len(compressed), 64))
    assert out == data


def test_zstd_unavailable(monkeypatch):
    monkeypatch.setattr(compression, "_zstd", None)
    with pytest.raises(ImportError, match="zstd support is unavailable"):
        compression._zstd_compress(b"data")
    with pytest.raises(ImportError, match="zstd support is unavailable"):
        compression._zstd_decompress(b"data")
    with pytest.raises(ImportError, match="zstd support is unavailable"):
        compression._zstd_decompressor()


def test_lz4_unavailable(monkeypatch):
    monkeypatch.setattr(compression, "_lz4_frame", None)
    with pytest.raises(ImportError, match=r"clickhouse-connect\[lz4\]"):
        compression._lz4_decompressor()
    with pytest.raises(ImportError, match=r"clickhouse-connect\[lz4\]"):
        compression.Lz4Compressor()


def test_explicit_lz4_without_package(monkeypatch):
    monkeypatch.setattr(httpcommon, "available_compression", ["zstd", "gzip", "deflate"])
    with pytest.raises(ProgrammingError, match=r"clickhouse-connect\[lz4\]"):
        clickhouse_connect.get_client(host="localhost", compress="lz4")


def test_lz4_missing_at_import(monkeypatch):
    monkeypatch.setitem(sys.modules, "lz4", None)
    monkeypatch.setitem(sys.modules, "lz4.frame", None)
    reloaded = importlib.reload(compression)
    try:
        assert "lz4" not in reloaded.available_compression
    finally:
        monkeypatch.undo()
        importlib.reload(compression)


@pytest.mark.skipif(_lz4_frame is None, reason="lz4 is not installed")
def test_lz4_full_response_decompression():
    original = b"row_79_value_13\n" * 500
    compressed = compression.Lz4Compressor().compress_block(original)

    assert len(compressed) < len(original)
    assert httpcommon.decompress_response(compressed, "lz4") == original

    response = Mock(headers={"content-encoding": "lz4"}, data=compressed)
    assert httputil.get_response_data(response) == original


@pytest.mark.parametrize(("method", "query"), [("lz4", "SELECT 13"), ("zstd", b"SELECT 13"), ("gzip", "SELECT 13")])
def test_compress_query_body(method, query):
    if method not in compression.available_compression:
        pytest.skip(f"{method} is not installed")
    headers = {"Content-Type": "text/plain"}
    body = httpcommon.compress_query_body(query, headers, method)

    assert body is not None
    assert httpcommon.decompress_response(body, method) == b"SELECT 13"
    assert headers == {"Content-Type": "text/plain", "Content-Encoding": method}


@pytest.mark.parametrize(
    ("query", "headers", "method"),
    [
        ("SELECT 13", {}, None),
        (b"", {}, "zstd"),
        (iter([b"insert block"]), {}, "zstd"),
        (b"compressed by the caller", {"content-encoding": "gzip"}, "zstd"),
    ],
)
def test_query_body_sent_unchanged(query, headers, method):
    expected_headers = dict(headers)
    assert httpcommon.compress_query_body(query, headers, method) is None
    assert headers == expected_headers


def test_compress_form_body():
    fields = {"query": (None, "SELECT 13"), "param_x": "79", "keys": ("keys.tsv", b"13\n", "text/tab-separated-values")}
    headers = {"content-type": "text/plain", "X-Custom": "value_1"}
    body = _zstd_decompress(httpcommon.compress_form_body(fields, headers, "zstd"))

    boundary = headers.pop("Content-Type").removeprefix("multipart/form-data; boundary=")
    assert headers == {"X-Custom": "value_1", "Content-Encoding": "zstd"}
    query, param, keys = body.split(f"--{boundary}".encode())[1:-1]
    assert query == b'\r\nContent-Disposition: form-data; name="query"\r\n\r\nSELECT 13\r\n'
    assert param == b'\r\nContent-Disposition: form-data; name="param_x"\r\n\r\n79\r\n'
    assert b'name="keys"; filename="keys.tsv"\r\nContent-Type: text/tab-separated-values\r\n\r\n13\n\r\n' in keys


@pytest.mark.parametrize(
    ("fields", "headers"),
    [
        ({}, {}),
        ({"keys": ("keys", io.BytesIO(b"13"))}, {}),
        ({"query": "SELECT 13"}, {"content-encoding": "gzip", "Content-Type": "text/plain"}),
    ],
)
def test_form_sent_unchanged(fields, headers):
    expected_headers = dict(headers)
    assert httpcommon.compress_form_body(fields, headers, "zstd") is None
    assert headers == expected_headers


@pytest.mark.parametrize("write_compression", [None, "deflate"])
def test_compress_queries_requires_a_write_compression(write_compression):
    assert httpcommon.negotiate_query_compression(False, write_compression) is None
    with pytest.raises(ProgrammingError, match="compress_queries requires compress"):
        httpcommon.negotiate_query_compression(True, write_compression)
