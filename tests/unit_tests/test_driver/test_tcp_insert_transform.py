import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver.exceptions import DataError, NotSupportedError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.rustcodec import _RustNativeTransform
from clickhouse_connect.driver.transform import NativeTransform


def _core():
    core = pytest.importorskip("_ch_core")
    if getattr(core, "TCP_API_VERSION", None) != 1:
        pytest.skip("Requires TCP binding API 1")
    return core


def _transform(codec):
    if codec == "rust":
        _core()
        return _RustNativeTransform(strict=True)
    return NativeTransform()


@pytest.mark.parametrize("revision", [54454, 54460])
def test_tcp_native_insert_matches_core(revision):
    core = _core()
    type_names = [
        "UInt64",
        "Nullable(Int32)",
        "Array(Tuple(UInt16, String))",
        "Tuple(String, Nullable(UInt8))",
        "LowCardinality(String)",
        "Map(String, UInt64)",
        "Int256",
        "String",
    ]
    names = [f"col_{i}" for i in range(len(type_names))]
    types = [get_from_name(name) for name in type_names]
    rows = [
        (13, None, [(17, "first")], ("one", 19), "repeat", {"x": 13}, -(1 << 200), "é"),
        (79, -13, [], ("two", None), "other", {}, 1 << 222, ""),
        (17, 79, [(19, "last")], ("", 13), "repeat", {"y": 79}, 0, "last"),
    ]
    expected = [
        core.encode_native_block(names, type_names, list(zip(*block)), len(block), protocol_revision=revision)
        for block in (rows[:2], rows[2:])
    ]
    context = InsertContext("tbl", names, types, rows, block_size=2, compression="gzip")
    context.protocol_revision = revision
    for codec in ("python", "rust"):
        context.data = rows
        chunks = list(_transform(codec).build_insert(context))
        assert context.insert_exception is None
        assert all(isinstance(chunk, bytes) for chunk in chunks)
        assert chunks == expected


def test_tcp_context_omits_every_sql_prefix():
    context = InsertContext("tbl", ["n"], [get_from_name("UInt8")], [(13,), (79,)], block_size=1)
    context.protocol_revision = 54460
    assert [block.prefix for block in context.next_block()] == [b"", b""]


def test_http_native_insert_keeps_legacy_framing():
    context = InsertContext("tbl", ["n"], [get_from_name("UInt8")], [(13,), (79,)], block_size=1)
    header = b"\x01\x01\x01n\x05UInt8"
    assert list(NativeTransform.build_insert(context)) == [
        b"INSERT INTO tbl (`n`) FORMAT Native\n" + header + b"\x0d",
        header + b"\x4f",
    ]
    assert context.insert_exception is None


@pytest.mark.parametrize("revision", [54480, 54492])
def test_python_native_insert_rejects_newer_revision(revision):
    context = InsertContext("tbl", ["n"], [get_from_name("UInt8")], [(13,)])
    context.protocol_revision = revision
    with pytest.raises(NotSupportedError, match=str(revision)):
        NativeTransform.build_insert(context)


@pytest.mark.parametrize("codec", ["python", "rust"])
@pytest.mark.parametrize(("revision", "with_handler"), [(0, False), (54460, False), (54460, True)])
def test_native_insert_serialization_error(codec, revision, with_handler):
    context = InsertContext(
        "tbl",
        ["n"],
        [get_from_name("UInt8")],
        [(13,), (256,)],
        block_size=1,
    )
    context.protocol_revision = revision
    errors = []
    first, *tail = _transform(codec).build_insert(context, errors.append if with_handler else None)
    if with_handler:
        assert context.insert_exception is None
        assert len(errors) == 1
        assert isinstance(errors[0], DataError)
    else:
        assert isinstance(context.insert_exception, DataError)
    if revision:
        assert first == b"\x01\x00\x02\xff\xff\xff\xff\x00\x01\x01\x01n\x05UInt8\x00\x0d"
        assert tail == []
    else:
        assert tail == [b"INTERNAL EXCEPTION WHILE SERIALIZING"]
