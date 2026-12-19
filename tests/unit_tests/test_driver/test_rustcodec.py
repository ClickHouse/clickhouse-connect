import logging
import struct
import sys
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from clickhouse_connect import common
from clickhouse_connect.common import _native_codec_env_default
from clickhouse_connect.datatypes.dynamic import typed_variant
from clickhouse_connect.datatypes.registry import _get_from_server_name, get_from_name
from clickhouse_connect.driver import rustcodec, rustnumpy, tzutil
from clickhouse_connect.driver.exceptions import (
    GENERIC_CLICKHOUSE_ERROR,
    DataError,
    NotSupportedError,
    ProgrammingError,
    StreamClosedError,
    StreamFailureError,
)
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.rustcodec import (
    _make_native_transform,
    _rust_query_ineligible_reason,
    _RustNativeTransform,
    resolve_native_codec,
)
from clickhouse_connect.driver.transform import NativeTransform
from tests.helpers import TAGGED_EXCEPTION_BODY, TAGGED_EXCEPTION_TAG, bytes_source


class FakeSource:
    def __init__(self, chunks, exception_tag=None):
        self.gen = iter(chunks)
        self.exception_tag = exception_tag
        self.closed = False

    def close(self):
        self.closed = True


class _PresentCore:
    """Stand-in for the compiled module with a compatible binding API."""

    __version__ = "0.1.0"
    BINDING_API_VERSION = rustcodec.REQUIRED_BINDING_API_VERSION
    COLUMN_BUFFER_API_VERSION = rustcodec.REQUIRED_COLUMN_BUFFER_API_VERSION
    LEAF_MATERIALIZER_API_VERSION = rustcodec.LEAF_MATERIALIZER_API_VERSION


def eligible_ctx(**kwargs) -> QueryContext:
    """Baseline rust-eligible context (mirrors a real UTC-server client)."""
    return QueryContext(apply_server_tz=True, server_tz=timezone.utc, **kwargs)


def _uint64_ctx(data, block_size=None, query_formats=None, column_formats=None) -> InsertContext:
    return InsertContext(
        "fake_table",
        ["key"],
        [get_from_name("UInt64")],
        data,
        block_size=block_size,
        query_formats=query_formats,
        column_formats=column_formats,
    )


def _json_ctx(data, type_name="JSON") -> InsertContext:
    return InsertContext("fake_table", ["payload"], [get_from_name(type_name)], data)


@pytest.fixture(name="restore_native_codec")
def restore_native_codec_fixture():
    original = common.get_setting("native_codec")
    yield
    common.set_setting("native_codec", original)


@pytest.fixture(name="restore_naive_datetime_insert")
def restore_naive_datetime_insert_fixture():
    original = common.get_setting("naive_datetime_insert")
    yield
    common.set_setting("naive_datetime_insert", original)


@pytest.fixture(name="clean_formats")
def clean_formats_fixture():
    from clickhouse_connect.datatypes.base import ch_read_formats, ch_write_formats

    read_snapshot = dict(ch_read_formats)
    write_snapshot = dict(ch_write_formats)
    yield
    ch_read_formats.clear()
    ch_read_formats.update(read_snapshot)
    ch_write_formats.clear()
    ch_write_formats.update(write_snapshot)


# --- Resolution --------------------------------------------------------------


def test_resolve_native_codec_kwarg_beats_common_setting(monkeypatch, restore_native_codec):
    monkeypatch.setitem(sys.modules, "_ch_core", _PresentCore)
    common.set_setting("native_codec", "rust")
    assert resolve_native_codec("python") == "python"
    assert resolve_native_codec(None) == "rust"


@pytest.mark.parametrize(
    ("env_value", "expected"),
    [("rust", "rust"), (" RUST ", "rust")],
)
def test_native_codec_env_default_valid(monkeypatch, env_value, expected):
    monkeypatch.setenv("CLICKHOUSE_CONNECT_NATIVE_CODEC", env_value)
    assert _native_codec_env_default() == expected


def test_native_codec_env_default_unset(monkeypatch):
    monkeypatch.delenv("CLICKHOUSE_CONNECT_NATIVE_CODEC", raising=False)
    assert _native_codec_env_default() == "python"


def test_native_codec_env_default_invalid_warns(monkeypatch, caplog):
    monkeypatch.setenv("CLICKHOUSE_CONNECT_NATIVE_CODEC", "bogus")
    with caplog.at_level(logging.WARNING):
        assert _native_codec_env_default() == "python"
    assert any("CLICKHOUSE_CONNECT_NATIVE_CODEC" in record.getMessage() for record in caplog.records)


def test_resolve_native_codec_invalid_kwarg():
    with pytest.raises(ProgrammingError):
        resolve_native_codec("bogus")


# --- Availability ------------------------------------------------------------


@pytest.fixture(name="reset_version_log")
def reset_version_log_fixture(monkeypatch):
    monkeypatch.setattr(rustcodec, "_versions_logged", False)


@pytest.mark.parametrize("codec", ["rust", "rust_strict"])
def test_resolve_rust_raises_when_module_missing(monkeypatch, codec):
    monkeypatch.setitem(sys.modules, "_ch_core", None)
    with pytest.raises(NotSupportedError) as excinfo:
        resolve_native_codec(codec)
    message = str(excinfo.value)
    assert "compiled _ch_core extension module" in message
    assert 'pip install "clickhouse-connect[rust]"' in message


class _StaleCore:
    __version__ = "0.0.9"
    BINDING_API_VERSION = rustcodec.REQUIRED_BINDING_API_VERSION - 1


class _NoApiVersionCore:
    __version__ = "0.0.5"


@pytest.mark.parametrize("core", [_StaleCore, _NoApiVersionCore], ids=["api_stale", "api_missing"])
@pytest.mark.parametrize("codec", ["rust", "rust_strict"])
def test_resolve_rust_raises_when_binding_api_too_old(monkeypatch, codec, core):
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    with pytest.raises(NotSupportedError) as excinfo:
        resolve_native_codec(codec)
    message = str(excinfo.value)
    assert f"clickhouse-connect-core version {core.__version__}" in message
    assert "pip install --upgrade clickhouse-connect-core" in message


@pytest.mark.parametrize("buffer_api_version", [1, 2], ids=["required_buffer_api", "newer_buffer_api"])
@pytest.mark.parametrize(
    "api_version",
    [rustcodec.REQUIRED_BINDING_API_VERSION, rustcodec.REQUIRED_BINDING_API_VERSION + 1],
    ids=["required", "newer"],
)
def test_resolve_rust_accepts_compatible_binding_api(monkeypatch, reset_version_log, api_version, buffer_api_version):
    class _Core:
        __version__ = "0.1.0"
        BINDING_API_VERSION = api_version
        COLUMN_BUFFER_API_VERSION = buffer_api_version

    monkeypatch.setitem(sys.modules, "_ch_core", _Core)
    assert resolve_native_codec("rust") == "rust"
    assert resolve_native_codec("rust_strict") == "rust_strict"


@pytest.mark.parametrize("buffer_api_version", [None, 0], ids=["missing", "stale"])
@pytest.mark.parametrize("codec", ["rust", "rust_strict"])
def test_resolve_rust_requires_column_buffer_api(monkeypatch, buffer_api_version, codec):
    class _Core:
        __version__ = "0.2.0"
        BINDING_API_VERSION = rustcodec.REQUIRED_BINDING_API_VERSION

    if buffer_api_version is not None:
        _Core.COLUMN_BUFFER_API_VERSION = buffer_api_version
    monkeypatch.setitem(sys.modules, "_ch_core", _Core)

    with pytest.raises(NotSupportedError, match="requires column buffer API 1 or newer") as excinfo:
        _make_native_transform(codec)
    assert "clickhouse-connect-core version 0.2.0" in str(excinfo.value)
    assert "pip install --upgrade clickhouse-connect-core" in str(excinfo.value)
    assert resolve_native_codec("python") == "python"


def test_built_binding_matches_required_api_version():
    """The compiled extension and the driver ship from one tree, so their
    binding API versions must be bumped together. Enforced wherever the
    extension is built; skipped on pure-Python environments."""
    core = pytest.importorskip("_ch_core")
    assert core.BINDING_API_VERSION == rustcodec.REQUIRED_BINDING_API_VERSION
    assert core.COLUMN_BUFFER_API_VERSION == rustcodec.REQUIRED_COLUMN_BUFFER_API_VERSION
    assert core.DEFAULT_TIMEZONE_API_VERSION == rustcodec.DEFAULT_TIMEZONE_API_VERSION


def test_resolve_rust_logs_versions_once(monkeypatch, caplog, reset_version_log):
    monkeypatch.setitem(sys.modules, "_ch_core", _PresentCore)
    with caplog.at_level(logging.INFO, logger="clickhouse_connect"):
        resolve_native_codec("rust")
        resolve_native_codec("rust_strict")
    records = [r for r in caplog.records if "clickhouse-connect-core" in r.getMessage()]
    assert len(records) == 1
    message = records[0].getMessage()
    assert "native_codec=rust" in message
    assert _PresentCore.__version__ in message
    assert f"binding API {_PresentCore.BINDING_API_VERSION}" in message
    assert f"column buffer API {_PresentCore.COLUMN_BUFFER_API_VERSION}" in message
    assert "default timezone API 0" in message
    assert "Variant wire order API 0" in message
    assert common.version() in message


@pytest.mark.parametrize(("codec", "strict"), [("rust", False), ("rust_strict", True)])
def test__make_native_transform_rust_variants(monkeypatch, codec, strict):
    monkeypatch.setitem(sys.modules, "_ch_core", _PresentCore)
    transform = _make_native_transform(codec)
    assert isinstance(transform, _RustNativeTransform)
    assert transform.strict is strict
    assert transform.threaded_insert is True


def test__make_native_transform_python():
    transform = _make_native_transform("python")
    assert isinstance(transform, NativeTransform)
    assert transform.threaded_insert is False


# --- Eligibility -------------------------------------------------------------


def _ctx_response_tz():
    ctx = eligible_ctx()
    ctx.set_response_tz(ZoneInfo("America/New_York"))
    return ctx


@pytest.mark.parametrize(
    ("builder", "reason"),
    [
        pytest.param(lambda: eligible_ctx(query_formats={"Int*": "string"}), "query_formats", id="query_formats"),
        pytest.param(lambda: eligible_ctx(column_formats={"x": "string"}), "column_formats", id="column_formats"),
        pytest.param(lambda: eligible_ctx(use_none=False), "use_none=False", id="use_none"),
        pytest.param(lambda: eligible_ctx(encoding="latin-1"), "custom encoding", id="encoding"),
        pytest.param(lambda: eligible_ctx(query_tz="America/New_York"), "query_tz", id="query_tz"),
        pytest.param(lambda: eligible_ctx(column_tzs={"x": "America/New_York"}), "column_tzs", id="column_tzs"),
        pytest.param(lambda: eligible_ctx(tz_mode="aware"), "tz_mode", id="tz_mode_aware"),
        pytest.param(lambda: eligible_ctx(tz_mode="schema"), "tz_mode", id="tz_mode_schema"),
        pytest.param(_ctx_response_tz, "server timezone header", id="response_tz"),
    ],
)
def test_rust_query_ineligible(builder, reason):
    assert _rust_query_ineligible_reason(builder()) == reason


@pytest.mark.parametrize(
    "builder",
    [
        pytest.param(eligible_ctx, id="baseline"),
        pytest.param(lambda: eligible_ctx(column_oriented=True), id="column_oriented"),
        pytest.param(lambda: eligible_ctx(streaming=True), id="streaming"),
        pytest.param(lambda: eligible_ctx(rename_response_column="remove_prefix"), id="renamer"),
        pytest.param(lambda: eligible_ctx(use_numpy=True), id="use_numpy"),
        pytest.param(lambda: eligible_ctx(use_numpy=True, as_pandas=True), id="as_pandas"),
    ],
)
def test_rust_query_eligible(monkeypatch, builder):
    monkeypatch.setitem(sys.modules, "_ch_core", _PresentCore)
    assert _rust_query_ineligible_reason(builder()) is None


@pytest.mark.parametrize("as_pandas", [False, True])
def test_rust_query_eligible_without_pyarrow(monkeypatch, as_pandas):
    monkeypatch.setattr("clickhouse_connect.driver.options.arrow", None)
    monkeypatch.setitem(sys.modules, "_ch_core", _PresentCore)
    assert _rust_query_ineligible_reason(eligible_ctx(use_numpy=True, as_pandas=as_pandas)) is None


class _DefaultTimezoneCore(_PresentCore):
    DEFAULT_TIMEZONE_API_VERSION = rustcodec.DEFAULT_TIMEZONE_API_VERSION


def _ambient_ctx(server_tz=None, local_tz=None, monkeypatch=None, **kwargs):
    if local_tz is not None:
        monkeypatch.setattr(tzutil, "local_tz", local_tz)
        return QueryContext(apply_server_tz=False, **kwargs)
    return QueryContext(apply_server_tz=True, server_tz=server_tz, **kwargs)


@pytest.mark.parametrize(
    ("core", "server_tz", "local_tz", "use_numpy", "as_pandas", "reason"),
    [
        pytest.param(
            _PresentCore,
            ZoneInfo("America/New_York"),
            None,
            False,
            False,
            "ambient timezone",
            id="core_without_capability",
        ),
        pytest.param(
            _DefaultTimezoneCore,
            timezone(timedelta(hours=3)),
            None,
            False,
            False,
            "ambient timezone",
            id="fixed_offset_server",
        ),
        pytest.param(_DefaultTimezoneCore, ZoneInfo("America/New_York"), None, False, False, None, id="named_server_zone"),
        pytest.param(_DefaultTimezoneCore, None, ZoneInfo("Europe/Kaliningrad"), False, False, None, id="named_local_zone"),
        pytest.param(
            _DefaultTimezoneCore,
            ZoneInfo("America/New_York"),
            None,
            True,
            False,
            "ambient timezone",
            id="numpy_ambient_zone",
        ),
        pytest.param(
            _DefaultTimezoneCore,
            ZoneInfo("America/New_York"),
            None,
            True,
            True,
            "ambient timezone",
            id="pandas_ambient_zone",
        ),
        pytest.param(_DefaultTimezoneCore, timezone.utc, None, True, True, None, id="utc_server_pandas"),
        pytest.param(_PresentCore, timezone.utc, None, False, False, None, id="utc_server_any_core"),
    ],
)
def test_rust_query_ambient_timezone(monkeypatch, core, server_tz, local_tz, use_numpy, as_pandas, reason):
    monkeypatch.setattr(rustcodec, "_ch_core_module", lambda: core)
    ctx = _ambient_ctx(server_tz, local_tz, monkeypatch, use_numpy=use_numpy, as_pandas=as_pandas)
    assert _rust_query_ineligible_reason(ctx) == reason


def test_rust_query_ineligible_global_read_format(clean_formats):
    from clickhouse_connect.datatypes.format import set_read_format

    set_read_format("IPv4", "string")
    assert _rust_query_ineligible_reason(eligible_ctx()) == "global read format override"


# --- Routing -----------------------------------------------------------------


def test_strict_ineligible_raises_and_closes_source():
    src = FakeSource([])
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx(use_none=False))
    assert src.closed is True


def test_strict_global_read_format_raises_and_closes_source(clean_formats):
    from clickhouse_connect.datatypes.format import set_read_format

    set_read_format("IPv4", "string")
    src = FakeSource([])
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert src.closed is True


def test_non_strict_ineligible_delegates_to_python_and_logs_reason(monkeypatch, caplog):
    sentinel = object()
    monkeypatch.setattr(NativeTransform, "parse_response", staticmethod(lambda source, context: sentinel))
    option_src = FakeSource([])
    with caplog.at_level(logging.INFO, logger="clickhouse_connect"):
        option_result = _RustNativeTransform(strict=False).parse_response(option_src, eligible_ctx(use_none=False))

    assert option_result is sentinel
    assert option_src.closed is False
    fallback_records = [record for record in caplog.records if "fallback to Python for query" in record.getMessage()]
    assert [(record.getMessage(), record.levelno) for record in fallback_records] == [
        ("Native codec fallback to Python for query: use_none=False", logging.INFO),
    ]


# --- Insert build (FakeCore) -------------------------------------------------


def test_build_insert_probe_not_implemented_non_strict(monkeypatch):
    calls = []

    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            calls.append(args)
            raise NotImplementedError("unsupported")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    rust_ctx = _uint64_ctx([(13,), (79,)], block_size=1)
    python_ctx = _uint64_ctx([(13,), (79,)], block_size=1)

    rust_out = b"".join(_RustNativeTransform(strict=False).build_insert(rust_ctx))
    python_out = b"".join(NativeTransform.build_insert(python_ctx))

    assert rust_out == python_out
    assert len(calls) == 1  # only the probe ran
    assert rust_ctx.insert_exception is None


def test_build_insert_legacy_core_variant_order(monkeypatch):
    calls = []

    class FakeCore:
        @staticmethod
        def encode_native_block(names, types, columns, row_count, prefix):
            calls.append(types)
            return b"encoded"

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    modern = _get_from_server_name("Variant(String, UInt8)")
    simple = InsertContext("t", ["v"], [modern], [(13,)])
    assert b"".join(_RustNativeTransform(strict=True).build_insert(simple)) == b"encoded"
    assert calls == [[modern.name], [modern.name]]

    legacy = _get_from_server_name("Variant(Tuple(a UInt8), Tuple(values String))")
    rows = [(typed_variant((13,), "Tuple(a UInt8)"),)]
    context = InsertContext("t", ["v"], [legacy], rows)
    with pytest.raises(NotSupportedError, match="requires a newer clickhouse-connect-core"):
        _RustNativeTransform(strict=True).build_insert(context)
    python_context = InsertContext("t", ["v"], [legacy], rows)
    assert b"".join(_RustNativeTransform().build_insert(context)) == b"".join(NativeTransform.build_insert(python_context))
    assert len(calls) == 2


def test_build_insert_python_fallback_forwards_error_handler(monkeypatch):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise NotImplementedError("unsupported")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    context = _uint64_ctx([("not an integer",)])
    errors = []

    chunks = list(_RustNativeTransform(strict=False).build_insert(context, errors.append))

    assert chunks == [b"INTERNAL EXCEPTION WHILE SERIALIZING"]
    assert context.insert_exception is None
    assert len(errors) == 1


def test_build_insert_probe_not_implemented_strict(monkeypatch):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise NotImplementedError("unsupported")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).build_insert(_uint64_ctx([(13,)]))


@pytest.mark.parametrize("use_error_handler", [False, True])
def test_build_insert_mid_block_failure(monkeypatch, use_error_handler):
    calls = {"n": 0}

    class FakeCore:
        @staticmethod
        def encode_native_block(names, type_names, columns, row_count, prefix):
            calls["n"] += 1
            if row_count == 0:
                return b""
            if calls["n"] == 2:
                return b"rust_block"
            raise ValueError("late")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    ctx = _uint64_ctx([(13,), (79,)], block_size=1)
    errors = []
    error_handler = errors.append if use_error_handler else None

    chunks = list(_RustNativeTransform(strict=False).build_insert(ctx, error_handler))

    assert chunks == [b"rust_block", b"INTERNAL EXCEPTION WHILE SERIALIZING"]
    # Binding ValueErrors surface as DataError with the binding's message.
    recorded = errors[0] if use_error_handler else ctx.insert_exception
    assert isinstance(recorded, DataError)
    assert str(recorded) == "late"
    assert isinstance(recorded.__cause__, ValueError)
    if use_error_handler:
        assert ctx.insert_exception is None
    else:
        assert ctx.insert_exception is recorded


def test_build_insert_global_write_format_strict_raises(monkeypatch, clean_formats):
    from clickhouse_connect.datatypes.format import set_write_format

    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run when a write format override is set")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    set_write_format("IPv4", "string")
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).build_insert(_uint64_ctx([(13,)]))


def test_build_insert_global_write_format_non_strict_falls_back(monkeypatch, clean_formats):
    from clickhouse_connect.datatypes.format import set_write_format

    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run when a write format override is set")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    set_write_format("IPv4", "string")
    rust_ctx = _uint64_ctx([(13,), (79,)], block_size=1)
    python_ctx = _uint64_ctx([(13,), (79,)], block_size=1)

    rust_out = b"".join(_RustNativeTransform(strict=False).build_insert(rust_ctx))
    python_out = b"".join(NativeTransform.build_insert(python_ctx))
    assert rust_out == python_out


@pytest.mark.parametrize(
    "type_name",
    [
        "DateTime",
        "Nullable(DateTime64(6))",
        "Array(DateTime)",
        "Tuple(DateTime64(6), String)",
        "Map(String, DateTime)",
        "Variant(DateTime, String)",
        "Nested(ts DateTime64(6))",
    ],
)
def test_build_insert_naive_datetime_server_strict_raises(monkeypatch, restore_naive_datetime_insert, type_name):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run for server-timezone datetime inserts")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    common.set_setting("naive_datetime_insert", "server")
    context = InsertContext("fake_table", ["value"], [get_from_name(type_name)])

    with pytest.raises(NotSupportedError, match='naive_datetime_insert="server"'):
        _RustNativeTransform(strict=True).build_insert(context)


def test_build_insert_naive_datetime_server_non_strict_falls_back(monkeypatch, restore_naive_datetime_insert):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run for server-timezone datetime inserts")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    common.set_setting("naive_datetime_insert", "server")
    value = datetime(2025, 7, 15, 12, 34, 56, 250306)
    column_names = ["dt", "nested"]
    column_types = [get_from_name("DateTime"), get_from_name("Array(Tuple(DateTime64(6), String))")]
    rows = [(value, [(value, "user_1")])]
    rust_ctx = InsertContext("fake_table", column_names, column_types, rows, server_tz=ZoneInfo("America/Denver"))
    python_ctx = InsertContext("fake_table", column_names, column_types, rows, server_tz=ZoneInfo("America/Denver"))

    rust_out = b"".join(_RustNativeTransform(strict=False).build_insert(rust_ctx))
    python_out = b"".join(NativeTransform.build_insert(python_ctx))

    assert rust_out == python_out


@pytest.mark.parametrize("strict", [False, True])
def test_build_insert_json_uses_rust(monkeypatch, strict):
    calls = []

    class FakeCore:
        @staticmethod
        def encode_native_block(names, type_names, columns, row_count, prefix):
            calls.append(row_count)
            return b"rust_block"

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    rows = [({"id": 13},), ({"name": "user_1"},)]

    chunks = list(_RustNativeTransform(strict=strict).build_insert(_json_ctx(rows)))

    assert chunks == [b"rust_block"]
    assert calls == [0, 2]  # probe then one block


def _qbit_ctx(data, type_name) -> InsertContext:
    return InsertContext("fake_table", ["vec"], [get_from_name(type_name)], data)


@pytest.mark.parametrize("type_name", ["QBit(Float32, 8)", "Array(QBit(Float32, 8))"])
def test_build_insert_probe_fallback_qbit(monkeypatch, type_name):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise NotImplementedError("unsupported")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    vector = [0.5, 1.5, -2.0, 13.0, 79.0, 0.0, -1.25, 3.75]
    value = vector if type_name.startswith("QBit") else [vector]
    rows = [(value,), (value,)]

    rust_out = b"".join(_RustNativeTransform(strict=False).build_insert(_qbit_ctx(rows, type_name)))
    python_out = b"".join(NativeTransform.build_insert(_qbit_ctx(rows, type_name)))
    assert rust_out == python_out

    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).build_insert(_qbit_ctx(rows, type_name))


_USER_FORMATS = [
    pytest.param({"column_formats": {"absent_col": "string"}}, id="column_format"),
    pytest.param({"query_formats": {"IPv4": "string"}}, id="query_format"),
]


@pytest.mark.parametrize("fmt", _USER_FORMATS)
def test_build_insert_user_format_strict_raises(monkeypatch, fmt):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run when a user format is set")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).build_insert(_uint64_ctx([(13,)], **fmt))


@pytest.mark.parametrize("fmt", _USER_FORMATS)
def test_build_insert_user_format_non_strict_falls_back(monkeypatch, fmt):
    class FakeCore:
        @staticmethod
        def encode_native_block(*args):
            raise AssertionError("encoder must not run when a user format is set")

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    rust_out = b"".join(_RustNativeTransform(strict=False).build_insert(_uint64_ctx([(13,), (79,)], block_size=1, **fmt)))
    python_out = b"".join(NativeTransform.build_insert(_uint64_ctx([(13,), (79,)], block_size=1, **fmt)))
    assert rust_out == python_out


def test_build_insert_datetime_dataframe_routes_rust(monkeypatch):
    pd = pytest.importorskip("pandas")
    calls = []

    class FakeCore:
        @staticmethod
        def encode_native_block(names, type_names, columns, row_count, prefix):
            calls.append((names, type_names, columns, row_count, prefix))
            return b"rust_block"

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    df = pd.DataFrame({"ts": pd.to_datetime(["2020-01-01 00:00:13", "2020-01-01 00:01:19"])})
    ctx = InsertContext("fake_table", ["ts"], [get_from_name("DateTime")], df)

    chunks = list(_RustNativeTransform(strict=True).build_insert(ctx))

    # _convert_pandas injects the "int" hint into column_formats, but the compiled dicts stay empty,
    # so rust_strict still serves the insert instead of raising.
    assert ctx.column_formats == {"ts": "int"}
    assert ctx.col_simple_formats == {}
    assert chunks == [b"rust_block"]
    assert len(calls) == 2  # probe + one block


def test_build_insert_success(monkeypatch):
    calls = []

    class FakeCore:
        @staticmethod
        def encode_native_block(names, type_names, columns, row_count, prefix):
            calls.append((names, type_names, columns, row_count, prefix))
            return b"rust_block"

    monkeypatch.setitem(sys.modules, "_ch_core", FakeCore)
    ctx = _uint64_ctx([(13,), (79,)])

    chunks = list(_RustNativeTransform(strict=False).build_insert(ctx))

    assert calls[0][3] == 0  # probe carries row_count 0
    assert chunks == [b"rust_block"]
    assert ctx.insert_exception is None


# --- Decode error taxonomy (fake decoder) ------------------------------------


class _FakeBatch:
    def __init__(self, names, type_names, columns=None, error=None, json_shared_columns=()):
        self.column_names = names
        self.column_type_names = type_names
        self._columns = columns
        self._error = error
        self._json_shared_columns = json_shared_columns

    def to_python_columns(self, typed_numeric=False, tuple_columns=None):
        del typed_numeric
        if self._error is not None:
            raise self._error
        if tuple_columns is None:
            return self._columns
        return [tuple(col) if flag else col for flag, col in zip(tuple_columns, self._columns)]

    def to_python_rows(self):
        return list(zip(*self.to_python_columns()))

    def to_python_columns_with_json_shared(self, typed_numeric=False, tuple_columns=None):
        return self.to_python_columns(typed_numeric, tuple_columns), list(self._json_shared_columns)


def _fake_decoder_core(feed_batches=(), finish_batches=(), feed_error=None):
    class _FakeStreamDecoder:
        created_kwargs: list[dict] = []

        def __init__(self, **kwargs):
            _FakeStreamDecoder.created_kwargs.append(kwargs)
            self._feed = list(feed_batches)
            self._finish = list(finish_batches)

        def feed(self, chunk):
            if feed_error is not None:
                raise feed_error
            out, self._feed = self._feed, []
            return out

        def finish(self):
            return self._finish

    class _FakeCore:
        StreamDecoder = _FakeStreamDecoder
        DEFAULT_TIMEZONE_API_VERSION = rustcodec.DEFAULT_TIMEZONE_API_VERSION

    return _FakeCore


@pytest.mark.parametrize(
    ("error", "exception_tag", "chunk", "expected"),
    [
        (NotImplementedError("Unsupported ClickHouse type 'X'"), None, b"random block bytes", NotSupportedError),
        (ValueError("Malformed payload: bad bytes for column 'x'"), None, b"random block bytes", DataError),
        (
            NotImplementedError("Unsupported ClickHouse type 'X'"),
            None,
            b"prefix Code: 62 DB::Exception boom",
            StreamFailureError,
        ),
        (
            ValueError("Malformed payload: bad bytes for column 'x'"),
            None,
            b"prefix Code: 62 DB::Exception boom",
            StreamFailureError,
        ),
        (
            NotImplementedError("Unsupported ClickHouse type 'X'"),
            "T",
            b"prefix Code: 62 DB::Exception boom",
            NotSupportedError,
        ),
        (
            ValueError("Malformed payload: bad bytes for column 'x'"),
            "T",
            b"prefix Code: 62 DB::Exception boom",
            DataError,
        ),
    ],
    ids=[
        "unsupported_plain",
        "malformed_plain",
        "unsupported_untagged_server_error",
        "malformed_untagged_server_error",
        "unsupported_tagged_no_false_positive",
        "malformed_tagged_no_false_positive",
    ],
)
def test_decode_feed_error_disambiguation(monkeypatch, error, exception_tag, chunk, expected):
    core = _fake_decoder_core(feed_error=error)
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    src = FakeSource([chunk], exception_tag=exception_tag)
    with pytest.raises(expected) as excinfo:
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    if expected is DataError:
        assert str(excinfo.value) == str(error)
    assert src.closed is True


@pytest.mark.parametrize(
    ("decoder_error", "mode"),
    [
        pytest.param(ValueError("Malformed payload"), False, id="decoder_value_error_false"),
        pytest.param(EOFError("Truncated payload"), "scrub", id="decoder_eof_scrub"),
        pytest.param(EOFError("Truncated payload"), True, id="decoder_eof_full"),
    ],
)
def test_decode_untagged_server_error_honors_detail_policy(monkeypatch, decoder_error, mode):
    core = _fake_decoder_core(feed_error=decoder_error)
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    chunk = (
        b"Code: 62. DB::Exception: Value passed to 'throwIf' function is non-zero. "
        b"(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 26.8.1.2041)"
    )
    src = FakeSource([chunk])
    context = eligible_ctx()
    context.show_clickhouse_errors = mode

    with pytest.raises(StreamFailureError) as excinfo:
        _RustNativeTransform(strict=True).parse_response(src, context)

    message = str(excinfo.value)
    assert excinfo.value.code == 62
    if mode is False:
        assert message == GENERIC_CLICKHOUSE_ERROR
        assert excinfo.value.name is None
    elif mode == "scrub":
        assert excinfo.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
        assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in message
        assert "version" not in message.lower()
        assert "http://" not in message
    else:
        assert excinfo.value.name == "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"
        assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in message
        assert "version 26.8.1.2041" in message
    assert src.closed is True


def test_decode_tagged_scanner_honors_hidden_detail_policy(monkeypatch):
    core = _fake_decoder_core(feed_error=AssertionError("decoder must not receive a tagged server exception"))
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    src = FakeSource([TAGGED_EXCEPTION_BODY], exception_tag=TAGGED_EXCEPTION_TAG)
    context = eligible_ctx()
    context.show_clickhouse_errors = False

    with pytest.raises(StreamFailureError, match=f"^{GENERIC_CLICKHOUSE_ERROR}$"):
        _RustNativeTransform(strict=True).parse_response(src, context)

    assert src.closed is True


def test_decode_feed_not_implemented_maps_to_not_supported(monkeypatch):
    core = _fake_decoder_core(feed_error=NotImplementedError("python object exit"))
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    src = FakeSource([b"random block bytes"])
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert src.closed is True


def test_decode_later_block_unsupported_closes_source(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], error=NotImplementedError("python object exit"))
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx(streaming=True))
    with pytest.raises(NotSupportedError), result.column_block_stream as stream:
        list(stream)
    assert src.closed is True


def test_decode_early_abandonment_closes_source(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], columns=[[79]])
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx(streaming=True))
    with result.column_block_stream as stream:
        for _ in stream:
            break
    assert src.closed is True


def test_decode_buffered_unsupported_raises(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], error=NotImplementedError("python object exit"))
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert src.closed is True


def test_decode_buffered_malformed_fill_raises_data_error(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], error=ValueError("Malformed payload: bad cell"))
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    with pytest.raises(DataError, match="Malformed payload: bad cell"):
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert src.closed is True


def test_decode_streaming_malformed_fill_raises_data_error(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], error=ValueError("Malformed payload: bad cell"))
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx(streaming=True))
    with pytest.raises(DataError, match="Malformed payload: bad cell"), result.column_block_stream as stream:
        list(stream)
    assert src.closed is True


def test_decode_buffered_result_is_materialized(monkeypatch):
    batch0 = _FakeBatch(["a"], ["Int32"], columns=[[13]])
    batch1 = _FakeBatch(["a"], ["Int32"], columns=[[79]])
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert src.closed is True
    assert result.result_rows == [(13,), (79,)]
    assert result.result_columns == [[13, 79]]
    with pytest.raises(StreamClosedError):
        _ = result.column_block_stream


def test_decode_buffered_column_oriented(monkeypatch):
    batch0 = _FakeBatch(["a", "b"], ["Int32", "Int32"], columns=[[13], [1]])
    batch1 = _FakeBatch(["a", "b"], ["Int32", "Int32"], columns=[[79], [2]])
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch0, batch1]))
    src = FakeSource([b"chunk"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx(column_oriented=True))
    assert result.result_columns == [[13, 79], [1, 2]]
    assert result.result_rows == [(13, 1), (79, 2)]
    # Repeated access in either order stays stable across the multi-batch buffers.
    assert result.result_columns == [[13, 79], [1, 2]]
    assert result.result_rows == [(13, 1), (79, 2)]


def test_decode_buffered_result_columns_uses_direct_column_exit(monkeypatch):
    class ColumnsOnlyBatch(_FakeBatch):
        def to_python_rows(self):
            raise AssertionError("row exit must not run for first result_columns access")

    batch = ColumnsOnlyBatch(["a", "b"], ["Int32", "Int32"], columns=[[13, 79], [1, 2]])
    monkeypatch.setitem(sys.modules, "_ch_core", _fake_decoder_core(feed_batches=[batch]))

    result = _RustNativeTransform(strict=True).parse_response(FakeSource([b"chunk"]), eligible_ctx())

    assert result.result_columns == [[13, 79], [1, 2]]


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize(
    ("api_version", "binary_type"),
    [(0, bytes), (1, bytes), (1, bytearray), (1, memoryview)],
)
def test_decode_json_shared_columns(monkeypatch, streaming, api_version, binary_type):
    clean = {"array": [{"name": "user_1"}]}
    raw = binary_type(b"\x1e\x01\x02\x0d\x4f")
    first_row = (typed_variant(["user_1"], "Array(String)"),)
    prefix = (typed_variant(["user_2"], "Array(String)"),)
    dirty = (typed_variant([{"shared": raw}], "Array(JSON)"),)
    names = ["clean", "dirty", "label"]
    types = ["JSON", "Tuple(Variant(Array(JSON), Array(String)))", "String"]
    first = _FakeBatch(names, types, [[clean], [first_row], ["user_1"]])
    second = _FakeBatch(names, types, [[clean, clean], [prefix, dirty], ["user_2", "user_3"]], json_shared_columns=[1])
    core = _fake_decoder_core(feed_batches=[first, second])
    if api_version:
        core.JSON_SHARED_COLUMNS_API_VERSION = api_version
    monkeypatch.setitem(sys.modules, "_ch_core", core)

    normalize = rustcodec._normalize_json_shared_column
    walked = []

    def record_walk(ch_type, column, context):
        walked.append((ch_type.name, list(column)))
        return normalize(ch_type, column, context)

    monkeypatch.setattr(rustcodec, "_normalize_json_shared_column", record_walk)
    result = _RustNativeTransform(strict=True).parse_response(FakeSource([b"chunk"]), eligible_ctx(streaming=streaming))
    if streaming:
        with result.column_block_stream as stream:
            blocks = list(stream)
        assert all(isinstance(columns[1], tuple) and isinstance(columns[2], tuple) for columns in blocks)
        rows = [row for columns in blocks for row in zip(*columns)]
    else:
        rows = result.result_rows

    assert rows == [
        (clean, first_row, "user_1"),
        (clean, prefix, "user_2"),
        (clean, (typed_variant([{"shared": [13, 79]}], "Array(JSON)"),), "user_3"),
    ]
    tuple_type = get_from_name(types[1]).name
    if api_version:
        assert walked == [(tuple_type, [prefix, dirty])]
    else:
        json_walks = [entry for entry in walked if entry[0] != "String"]
        assert json_walks == [("JSON", [clean]), (tuple_type, [first_row]), ("JSON", [clean, clean]), (tuple_type, [prefix, dirty])]


@pytest.mark.parametrize(
    ("server_tz", "expected_kwargs"),
    [
        pytest.param(timezone.utc, {"has_block_info": False}, id="utc"),
        pytest.param(
            ZoneInfo("America/New_York"),
            {"has_block_info": False, "default_timezone": "America/New_York"},
            id="named_zone",
        ),
    ],
)
def test_decode_passes_ambient_timezone_to_decoder(monkeypatch, server_tz, expected_kwargs):
    core = _fake_decoder_core()
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    ctx = QueryContext(apply_server_tz=True, server_tz=server_tz)

    _RustNativeTransform(strict=True).parse_response(FakeSource([b"chunk"]), ctx)

    assert core.StreamDecoder.created_kwargs == [expected_kwargs]


# --- Decode against real _ch_core --------------------------------------------


@pytest.fixture(name="ch_core")
def ch_core_fixture():
    return pytest.importorskip("_ch_core")


@pytest.mark.parametrize(
    "leaf,values",
    [
        ("String", ["user_1", "user_2"]),
        ("Nullable(String)", ["user_1", None]),
        ("FixedString(2)", [b"13", b"79"]),
        ("Date", [date(2024, 1, 2), date(2024, 1, 3)]),
        ("DateTime", [datetime(2024, 1, 2, 3, 4, 5), datetime(2024, 1, 2, 3, 4, 6)]),
    ],
)
def test_decode_nested_simple_aggregate_column_blocks_keep_containers(ch_core, leaf, values):
    # A -SimpleState aggregate over a SimpleAggregateFunction column nests the alias.
    one = f"SimpleAggregateFunction(anyLast, {leaf})"
    two = f"SimpleAggregateFunction(anyLast, {one})"
    data = ch_core.encode_native_block(["one", "two"], [one, two], [values, values], len(values), None)
    result = _RustNativeTransform(strict=True).parse_response(FakeSource([data]), eligible_ctx(streaming=True))
    with result.column_block_stream as stream:
        (block,) = list(stream)
    assert isinstance(block[0], tuple)
    assert type(block[1]) is type(block[0])
    assert block[1] == block[0]


@pytest.mark.parametrize(
    "leaf,ticks",
    [
        ("Date", [0, 13]),
        ("Date32", [-25567, 79]),
        ("DateTime", [0, 13]),
        ("DateTime64(9)", [1704164645000000001, 13]),
        ("LowCardinality(Date)", [79, 13, 79]),
        ("LowCardinality(DateTime)", [1704164645, 13, 1704164645]),
        ("LowCardinality(Nullable(DateTime))", [1704164645, None, 13]),
    ],
)
@pytest.mark.parametrize("as_pandas", [False, True])
def test_decode_nested_simple_aggregate_temporal_numpy_matches_python(ch_core, leaf, ticks, as_pandas):
    np = pytest.importorskip("numpy")
    if as_pandas and leaf.startswith("LowCardinality"):
        pytest.skip("pandas dtypes for LowCardinality temporal aliases already differ from the Python codec on main")
    pd = pytest.importorskip("pandas") if as_pandas else None
    declared = f"SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, {leaf}))"
    data = ch_core.encode_native_block(["c0"], [declared], [ticks], len(ticks), None)
    ctx = eligible_ctx(use_numpy=True, as_pandas=as_pandas)
    rust = _RustNativeTransform(strict=True).parse_response(FakeSource([data]), ctx)
    python = NativeTransform.parse_response(bytes_source(data), ctx)
    if as_pandas:
        pd.testing.assert_frame_equal(rust.df_result, python.df_result, check_exact=True)
    else:
        rust_col, python_col = (arr["c0"] if arr.dtype.names else arr[:, 0] for arr in (rust.np_result, python.np_result))
        assert rust_col.dtype == python_col.dtype
        np.testing.assert_array_equal(rust_col, python_col)


def test_decode_basic(ch_core):
    data = ch_core.encode_native_block(["a", "b"], ["Int32", "String"], [[13, 79], ["user_1", "user_2"]], 2, None)
    chunks = [data[i : i + 8] for i in range(0, len(data), 8)]
    src = FakeSource(chunks)

    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())

    assert result.result_rows == [(13, "user_1"), (79, "user_2")]
    assert result.column_names == ("a", "b")
    assert [t.name for t in result.column_types] == ["Int32", "String"]


@pytest.mark.parametrize("server_tz", [ZoneInfo("America/New_York"), ZoneInfo("Asia/Kolkata")])
def test_decode_ambient_timezone_matches_python_codec(ch_core, server_tz):
    names = ["dt", "dt64", "n", "n64", "arr", "utc", "zoned"]
    types = [
        "DateTime",
        "DateTime64(3)",
        "Nullable(DateTime)",
        "Nullable(DateTime64(9))",
        "Array(DateTime)",
        "DateTime('UTC')",
        "DateTime('Europe/Kaliningrad')",
    ]
    secs = [1705322096, 1720000079]  # one winter and one summer instant, so DST offsets differ
    columns = [
        [datetime.fromtimestamp(s, timezone.utc) for s in secs],
        [datetime.fromtimestamp(s + 0.013, timezone.utc) for s in secs],
        [datetime.fromtimestamp(secs[0], timezone.utc), None],
        [datetime.fromtimestamp(secs[0], timezone.utc), None],
        [[datetime.fromtimestamp(s, timezone.utc)] for s in secs],
        [datetime.fromtimestamp(s, timezone.utc) for s in secs],
        [datetime.fromtimestamp(s, timezone.utc) for s in secs],
    ]
    data = ch_core.encode_native_block(names, types, columns, len(secs), None)

    def ctx(**kwargs):
        return QueryContext(apply_server_tz=True, server_tz=server_tz, **kwargs)

    assert _rust_query_ineligible_reason(ctx()) is None
    rust = _RustNativeTransform(strict=True).parse_response(FakeSource([data]), ctx())
    python = NativeTransform.parse_response(bytes_source(data), ctx())

    # repr also compares tzinfo, which aware-datetime equality ignores.
    assert repr(rust.result_rows) == repr(python.result_rows)
    assert repr([list(col) for col in rust.result_columns]) == repr([list(col) for col in python.result_columns])
    assert [row[0].tzinfo for row in rust.result_rows] == [server_tz, server_tz]
    assert [t.name for t in rust.column_types] == [t.name for t in python.column_types] == types

    rust_col = _RustNativeTransform(strict=True).parse_response(FakeSource([data]), ctx(streaming=True))
    python_col = NativeTransform.parse_response(bytes_source(data), ctx(streaming=True))
    with rust_col.column_block_stream as rust_stream, python_col.column_block_stream as python_stream:
        rust_col_blocks = list(rust_stream)
        python_col_blocks = list(python_stream)
    # Python codec containers depend on Cython (pure-Python DateTime readers return lists), so compare values only.
    assert [isinstance(col, tuple) for col in rust_col_blocks[0]] == [True, True, False, False, False, True, True]
    assert repr([[list(col) for col in b] for b in rust_col_blocks]) == repr([[list(col) for col in b] for b in python_col_blocks])

    rust_row = _RustNativeTransform(strict=True).parse_response(FakeSource([data]), ctx(streaming=True))
    python_row = NativeTransform.parse_response(bytes_source(data), ctx(streaming=True))
    with rust_row.row_block_stream as rust_stream, python_row.row_block_stream as python_stream:
        assert repr([list(b) for b in rust_stream]) == repr([list(b) for b in python_stream])


def test_decode_ambient_timezone_numpy_pandas_fallback(ch_core):
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    server_tz = ZoneInfo("America/New_York")
    nano_tick = 1705322096000000013
    data = ch_core.encode_native_block(
        ["arr", "dt"],
        ["Array(DateTime64(9))", "DateTime"],
        [[[nano_tick]], [1705322096]],
        1,
        None,
    )

    def ctx(**kwargs):
        return QueryContext(apply_server_tz=True, server_tz=server_tz, **kwargs)

    for as_pandas in (False, True):
        with pytest.raises(NotSupportedError, match="ambient timezone"):
            _RustNativeTransform(strict=True).parse_response(bytes_source(data), ctx(use_numpy=True, as_pandas=as_pandas))

    rust_np = _RustNativeTransform(strict=False).parse_response(bytes_source(data), ctx(use_numpy=True, as_pandas=False))
    python_np = NativeTransform.parse_response(bytes_source(data), ctx(use_numpy=True, as_pandas=False))
    np.testing.assert_array_equal(rust_np.np_result, python_np.np_result)

    for use_extended_dtypes in (False, True):
        rust_df = _RustNativeTransform(strict=False).parse_response(
            bytes_source(data), ctx(use_numpy=True, as_pandas=True, use_extended_dtypes=use_extended_dtypes)
        )
        python_df = NativeTransform.parse_response(
            bytes_source(data), ctx(use_numpy=True, as_pandas=True, use_extended_dtypes=use_extended_dtypes)
        )
        pd.testing.assert_frame_equal(rust_df.df_result, python_df.df_result)
        cell = rust_df.df_result.iloc[0, 0][0]
        assert isinstance(cell, pd.Timestamp)
        assert cell.nanosecond == 13


def test_decode_empty_stream(ch_core):
    result = _RustNativeTransform(strict=True).parse_response(FakeSource([]), eligible_ctx())
    assert result.result_rows == []


def test_decode_truncated(ch_core):
    data = ch_core.encode_native_block(["a", "b"], ["Int32", "String"], [[13, 79], ["user_1", "user_2"]], 2, None)
    with pytest.raises(StreamFailureError):
        _RustNativeTransform(strict=True).parse_response(FakeSource([data[:-4]]), eligible_ctx())


def test_decode_tagged_exception(ch_core):
    src = FakeSource([TAGGED_EXCEPTION_BODY], exception_tag=TAGGED_EXCEPTION_TAG)
    with pytest.raises(StreamFailureError) as excinfo:
        _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert str(excinfo.value) == "Big bam occurred right while reading the data"


def _varint_str(value: str) -> bytes:
    encoded = value.encode()
    return bytes([len(encoded)]) + encoded


def _dynamic_shared_block(cells: list) -> bytes:
    """V2 Dynamic block whose only child is SharedVariant."""
    body = bytearray(struct.pack("<Q", 2))
    body.append(0)  # zero named child types
    body.extend(struct.pack("<Q", 0))  # discriminator format
    body.extend(b"\x00" * len(cells))  # all rows in SharedVariant
    for cell in cells:
        body.append(len(cell))
        body.extend(cell)
    return b"\x01" + bytes([len(cells)]) + _varint_str("v") + _varint_str("Dynamic") + bytes(body)


def test_decode_malformed_shared_cell_raises_data_error(ch_core):
    # Int32 descriptor with a truncated payload fails the fill, not the prefix parse.
    corrupt = _dynamic_shared_block([b"\x09\x01\x02"])
    with pytest.raises(DataError, match="SharedVariant"):
        _RustNativeTransform(strict=True).parse_response(FakeSource([corrupt]), eligible_ctx())


def test_decode_malformed_shared_cell_streaming_raises_data_error(ch_core):
    # The corrupt cell is in the second block; the first converts eagerly in parse_response.
    valid = _dynamic_shared_block([b"\x15\x01a"])
    corrupt = _dynamic_shared_block([b"\x09\x01\x02"])
    result = _RustNativeTransform(strict=True).parse_response(FakeSource([valid + corrupt]), eligible_ctx(streaming=True))
    with pytest.raises(DataError, match="SharedVariant"), result.column_block_stream as stream:
        list(stream)


def test_decode_malformed_prefix_raises_data_error(ch_core):
    # Dynamic prefix with an unrecognized discriminator format fails at feed time.
    body = struct.pack("<Q", 2) + b"\x00" + struct.pack("<Q", 7) + b"\x00"
    corrupt = b"\x01\x01" + _varint_str("v") + _varint_str("Dynamic") + body
    with pytest.raises(DataError, match="Invalid Dynamic layout"):
        _RustNativeTransform(strict=True).parse_response(FakeSource([corrupt]), eligible_ctx())


def test_decode_unsupported_type_raises_not_supported(ch_core):
    block = b"\x01\x01" + _varint_str("v") + _varint_str("AggregateFunction(avg, UInt64)") + b"\x00" * 8
    with pytest.raises(NotSupportedError):
        _RustNativeTransform(strict=True).parse_response(FakeSource([block]), eligible_ctx())


@pytest.mark.parametrize(
    ("chunk_size", "feed_sizes"),
    [
        ((1 << 20) - 1, [(1 << 20) - 1, 4]),
        (1 << 20, [1 << 20, 4]),
        ((1 << 20) + 1, [1 << 20, 1, 4]),
        (3 * (1 << 20) + 5, [1 << 20, 1 << 20, 1 << 20, 5, 4]),
    ],
)
def test_decode_feeds_large_chunks_in_bounded_slices(monkeypatch, chunk_size, feed_sizes):
    seen = []
    batches = [_FakeBatch(["a"], ["Int32"], columns=[[13]]), _FakeBatch(["a"], ["Int32"], columns=[[79]])]

    class _RecordingDecoder:
        def __init__(self, has_block_info=False):
            del has_block_info

        def feed(self, chunk):
            seen.append(len(chunk))
            return [batches.pop(0)] if batches else []

        def finish(self):
            return []

    class _FakeCore:
        StreamDecoder = _RecordingDecoder

    monkeypatch.setitem(sys.modules, "_ch_core", _FakeCore)
    src = FakeSource([b"\x00" * chunk_size, b"tail"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert result.result_rows == [(13,), (79,)]
    assert seen == feed_sizes
    assert src.closed is True


def test_decode_releases_large_chunk_view_before_next_chunk(monkeypatch):
    large_chunk = bytearray((1 << 20) + 1)

    class _ResizingDecoder:
        def __init__(self, has_block_info=False):
            del has_block_info

        def feed(self, chunk):
            if chunk == b"tail":
                large_chunk.clear()
                return [_FakeBatch(["a"], ["Int32"], columns=[[13]])]
            return []

        def finish(self):
            return []

    class _FakeCore:
        StreamDecoder = _ResizingDecoder

    monkeypatch.setitem(sys.modules, "_ch_core", _FakeCore)
    src = FakeSource([large_chunk, b"tail"])
    result = _RustNativeTransform(strict=True).parse_response(src, eligible_ctx())
    assert result.result_rows == [(13,)]
    assert not large_chunk
    assert src.closed is True


@pytest.mark.parametrize("capability", [None, 0, 1])
def test_optional_leaf_materializer_capability(monkeypatch, capability):
    class PublishedCore:
        __version__ = "0.2.3"
        BINDING_API_VERSION = 3
        COLUMN_BUFFER_API_VERSION = 1

    if capability is not None:
        PublishedCore.LEAF_MATERIALIZER_API_VERSION = capability
    monkeypatch.setitem(sys.modules, "_ch_core", PublishedCore)
    assert resolve_native_codec("rust") == "rust"
    assert resolve_native_codec("rust_strict") == "rust_strict"
    assert _rust_query_ineligible_reason(eligible_ctx()) is None
    reason = _rust_query_ineligible_reason(eligible_ctx(use_numpy=True))
    assert reason == (None if capability == 1 else "NumPy/pandas leaf materialization capability")


@pytest.mark.parametrize("strict", [False, True])
def test_missing_leaf_capability_routes_numpy_queries(monkeypatch, strict):
    monkeypatch.setitem(sys.modules, "_ch_core", object())
    sentinel = object()
    monkeypatch.setattr(NativeTransform, "parse_response", staticmethod(lambda *_: sentinel))
    source = FakeSource([])
    context = eligible_ctx(use_numpy=True)
    transform = _RustNativeTransform(strict=strict)
    if strict:
        with pytest.raises(NotSupportedError, match="leaf materialization capability") as raised:
            transform.parse_response(source, context)
        assert "pip install --upgrade clickhouse-connect-core" in str(raised.value)
        assert source.closed
    else:
        assert transform.parse_response(source, context) is sentinel
        assert not source.closed


@pytest.mark.parametrize("later_block", [False, True])
@pytest.mark.parametrize("prefix", ["", "Malformed payload: ", "internal error: "])
def test_numpy_conversion_value_error(monkeypatch, later_block, prefix):
    batches = [_FakeBatch(["a"], ["Int32"], columns=[[13]]) for _ in range(2)]
    core = _fake_decoder_core(feed_batches=batches)
    core.LEAF_MATERIALIZER_API_VERSION = 1
    monkeypatch.setitem(sys.modules, "_ch_core", core)
    error = ValueError(f"{prefix}conversion rejected this value")
    calls = 0

    def convert(*_args):
        nonlocal calls
        calls += 1
        if calls == (2 if later_block else 1):
            raise error
        return [[13]]

    monkeypatch.setattr(rustcodec, "_build_converters", lambda *_: [])
    monkeypatch.setattr(rustcodec, "_convert_block", convert)
    source = FakeSource([b"chunk"])
    with pytest.raises(DataError if prefix else ValueError) as raised:
        result = _RustNativeTransform(strict=True).parse_response(source, eligible_ctx(use_numpy=True))
        with result.np_stream as stream:
            list(stream)
    if prefix:
        assert raised.value.__cause__ is error
    else:
        assert raised.value is error
    assert source.closed


def test_numpy_leaf_materializer_wrong_length(monkeypatch):
    core = pytest.importorskip("_ch_core")
    pytest.importorskip("numpy")
    block = core.encode_native_block(["a"], ["Array(Int32)"], [[[13]]], 1, None)
    monkeypatch.setattr(rustnumpy, "_make_leaf_materializer", lambda _context: lambda *_args: [])
    with pytest.raises(DataError, match=r"Malformed payload: leaf_materializer returned the wrong number of values") as raised:
        _RustNativeTransform(strict=True).parse_response(bytes_source(block), eligible_ctx(use_numpy=True))
    assert isinstance(raised.value.__cause__, ValueError)


def test_numpy_binding_date_out_of_range():
    core = pytest.importorskip("_ch_core")
    pytest.importorskip("numpy")
    block = core.encode_native_block(["d"], ["LowCardinality(Date32)"], [[2_000_000_000]], 1, None)
    with pytest.raises(DataError) as raised:
        _RustNativeTransform(strict=True).parse_response(bytes_source(block), eligible_ctx(use_numpy=True))
    assert isinstance(raised.value.__cause__, ValueError)
    assert str(raised.value) == str(raised.value.__cause__)
