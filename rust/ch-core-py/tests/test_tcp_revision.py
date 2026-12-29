import os
import sys
from pathlib import Path

from helpers import _ch_core, build_native_block, pytest

_UNIX_ONLY = pytest.mark.skipif(sys.platform == "win32", reason="PipeDecoder is unix-only")
_DECODERS = ["batch", "stream", "block", pytest.param("pipe", marks=_UNIX_ONLY)]


def _decode(surface, data, **kwargs):
    if surface == "batch":
        return [_ch_core.ColBatch.decode_native(data, **kwargs)]
    if surface == "stream":
        decoder = _ch_core.StreamDecoder(**kwargs)
        return list(decoder.feed(data[:13])) + list(decoder.feed(data[13:])) + list(decoder.finish())
    if surface == "block":
        return list(_ch_core.BlockDecoder(data, **kwargs))

    read_fd, write_fd = os.pipe()
    try:
        with os.fdopen(write_fd, "wb") as pipe:
            pipe.write(data)
        return list(_ch_core.PipeDecoder(read_fd, **kwargs))
    finally:
        os.close(read_fd)


@pytest.mark.parametrize("rows", [0, 2])
@pytest.mark.parametrize("surface", _DECODERS)
def test_revision_54460_all_decoders(surface, rows):
    columns = [[13, 79][:rows], ["user_1", "user_2"][:rows]]
    data = _ch_core.encode_native_block(["n", "s"], ["UInt64", "String"], columns, rows, protocol_revision=54460)
    batches = _decode(surface, data, protocol_revision=54460)
    assert len(batches) == 1
    assert batches[0].column_names == ["n", "s"]
    assert batches[0].column_type_names == ["UInt64", "String"]
    assert batches[0].to_python_rows() == [(13, "user_1"), (79, "user_2")][:rows]
    if rows == 0:
        captured = Path(__file__).parent / "fixtures/tcp/tcp_insert_multi_schema_rev54460.bytes"
        assert data == captured.read_bytes()[395:425]


@pytest.mark.parametrize(
    "surface,revision",
    [
        ("batch", 0),
        ("stream", None),
        ("stream", 0),
        ("block", None),
        ("block", 0),
        pytest.param("pipe", None, marks=_UNIX_ONLY),
        pytest.param("pipe", 0, marks=_UNIX_ONLY),
    ],
)
def test_explicit_revision_overrides_legacy_framing(surface, revision):
    kwargs = {} if revision is None else {"protocol_revision": revision}
    data = build_native_block([("n", "UInt64", [13, 79])], block_info=revision is None)
    batches = _decode(surface, data, has_block_info=True, **kwargs)
    assert [batch.to_python_rows() for batch in batches] == [[(13,), (79,)]]


@pytest.mark.parametrize("revision", [54486, 2**32])
@pytest.mark.parametrize("surface", [*_DECODERS, "encoder"])
def test_out_of_range_protocol_revision(surface, revision):
    with pytest.raises(ValueError, match=rf"(?i)unsupported protocol revision {revision}\b"):
        if surface == "encoder":
            _ch_core.encode_native_block(["n"], ["UInt64"], [[13]], 1, protocol_revision=revision)
        else:
            data = build_native_block([("n", "UInt64", [13])])
            _decode(surface, data, protocol_revision=revision)


def test_default_encoding_keeps_revision_zero_bytes_and_prefix():
    columns = [("n", "UInt64", [13, 79]), ("s", "String", ["user_1", "user_2"])]
    expected = build_native_block(columns)
    args = (["n", "s"], ["UInt64", "String"], [[13, 79], ["user_1", "user_2"]], 2)
    assert _ch_core.encode_native_block(*args) == expected
    assert _ch_core.encode_native_block(*args, protocol_revision=0) == expected
    prefix = b"INSERT INTO test FORMAT Native\n"
    assert _ch_core.encode_native_block(*args, prefix=prefix) == prefix + expected


@pytest.mark.parametrize("prefix", [b"", b"INSERT INTO test FORMAT Native\n"])
def test_tcp_encoding_rejects_sql_prefix(prefix):
    with pytest.raises(ValueError, match="prefix"):
        _ch_core.encode_native_block(["n"], ["UInt64"], [[13]], 1, prefix=prefix, protocol_revision=54460)
