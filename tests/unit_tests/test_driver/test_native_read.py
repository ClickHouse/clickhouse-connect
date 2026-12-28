import decimal
import struct
from datetime import date, datetime, timezone
from ipaddress import IPv4Address
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID

import numpy as np
import pytest
from clickhouse_connect.driverc.buffer import ResponseBuffer as CResponseBuffer

from clickhouse_connect.datatypes import registry
from clickhouse_connect.datatypes.base import ch_read_formats, type_map
from clickhouse_connect.datatypes.dynamic import TypedVariant, typed_variant
from clickhouse_connect.datatypes.format import set_read_format
from clickhouse_connect.driver import ctypes
from clickhouse_connect.driver._backend.models import ServerInfo
from clickhouse_connect.driver._backend.orchestration import InitializationResult
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.buffer import ResponseBuffer as PyResponseBuffer
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import DataError, InternalError, NotSupportedError
from clickhouse_connect.driver.httpclient import HttpClient
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.query import QueryContext, QueryResult
from clickhouse_connect.driver.summary import QuerySummary
from clickhouse_connect.driver.transform import NativeTransform
from tests.helpers import bytes_source, native_insert_block
from tests.unit_tests.test_driver.binary import NESTED_BINARY

UINT16_NULLS = """
    0104 0969 6e74 5f76 616c 7565 104e 756c
    6c61 626c 6528 5549 6e74 3136 2901 0001
    0000 0014 0000 0028 00
"""

LOW_CARDINALITY = """
    0102 026c 6316 4c6f 7743 6172 6469 6e61
    6c69 7479 2853 7472 696e 6729 0100 0000
    0000 0000 0006 0000 0000 0000 0300 0000
    0000 0000 0004 4344 4d41 0347 534d 0200
    0000 0000 0000 0102 0101 026c 6316 4c6f
    7743 6172 6469 6e61 6c69 7479 2853 7472
    696e 6729 0100 0000 0000 0000 0006 0000
    0000 0000 0200 0000 0000 0000 0004 554d
    5453 0100 0000 0000 0000 01
 """

LOW_CARD_ARRAY = """
    0102 066c 6162 656c 731d 4172 7261 7928
    4c6f 7743 6172 6469 6e61 6c69 7479 2853
    7472 696e 6729 2901 0000 0000 0000 0000
    0000 0000 0000 0000 0000 0000 0000 00
"""

SIMPLE_MAP = """
    0101 066e 6e5f 6d61 7013 4d61 7028 5374
    7269 6e67 2c20 5374 7269 6e67 2902 0000
    0000 0000 0004 6b65 7931 046b 6579 3206
    7661 6c75 6531 0676 616c 7565 32
"""

LOW_CARD_MAP = """
    0102 086d 6170 5f6e 756c 6c2b 4d61 7028
    4c6f 7743 6172 6469 6e61 6c69 7479 2853
    7472 696e 6729 2c20 4e75 6c6c 6162 6c65
    2855 5549 4429 2901 0000 0000 0000 0002
    0000 0000 0000 0004 0000 0000 0000 0000
    0600 0000 0000 0003 0000 0000 0000 0000
    0469 676f 7206 6765 6f72 6765 0400 0000
    0000 0000 0102 0102 0100 0000 0000 0000
    0000 0000 0000 0000 0000 0000 235f 7dc5
    799f 431d a9e1 93ca ccff c652 235f 7dc5
    799f 437f a9e1 93ca ccff 0052 235f 7dc5
    799f 431d a9e1 93ca ccff c652
"""


parse_response = NativeTransform().parse_response


def check_result(result, expected, row_num=0, col_num=0):
    result_set = result.result_set
    row = result_set[row_num]
    value = row[col_num]
    assert value == expected


def test_uint16_nulls():
    result = parse_response(bytes_source(UINT16_NULLS))
    assert result.result_set == [(None,), (20,), (None,), (40,)]


def test_date32_native_read():
    dates = [date(2400, 2, 29), date(1, 1, 1), date(1600, 3, 1), date(9999, 12, 31), date(1500, 2, 28), date(1970, 1, 1)]
    days = [value.toordinal() - date(1970, 1, 1).toordinal() for value in dates]
    payload = struct.pack(f"<{len(days)}i", *days)
    date_type = registry.get_from_name("Date32")
    for chunk_size in (1, 7, 256):
        source = bytes_source(payload, chunk_size, cls=ctypes.RespBuffCls)
        assert list(ctypes.data_conv.read_date32_col(source, len(days))) == dates, chunk_size
    header = bytes((1, len(days), 1)) + b"d\x06Date32"
    source = bytes_source(header + payload, chunk_size=7, cls=ctypes.RespBuffCls)
    assert parse_response(source).result_rows == [(value,) for value in dates]
    source = bytes_source(payload, cls=ctypes.RespBuffCls)
    assert list(date_type.read_column(source, len(days), QueryContext(query_formats={"Date32": "int"}))) == days
    source = bytes_source(payload, cls=ctypes.RespBuffCls)
    result = date_type.read_column(source, len(days), QueryContext(use_numpy=True))
    assert result.dtype == "datetime64[D]"
    assert result.astype("int64").tolist() == days

    source = bytes_source(b"\x01\x00\x01d\x06Date32", cls=ctypes.RespBuffCls)
    assert parse_response(source).result_rows == []

    shapes = [
        ("Date32", dates),
        ("Nullable(Date32)", [None, *dates]),
        ("Array(Date32)", [dates, []]),
        ("Tuple(Date32)", [(value,) for value in dates]),
        ("Array(Tuple(Nullable(Date32)))", [[(None,), *((value,) for value in dates)], []]),
        ("LowCardinality(Date32)", [*dates, dates[0]]),
        ("LowCardinality(Nullable(Date32))", [None, *dates, None]),
    ]
    for type_name, values in shapes:
        data = native_insert_block([(value,) for value in values], ["d"], [registry.get_from_name(type_name)])
        source = bytes_source(bytes(data), cls=ctypes.RespBuffCls)
        assert parse_response(source).result_rows == [(value,) for value in values], type_name
    # NULL uses a zero date payload, decoded before the null map is applied.
    days = date(1600, 1, 1).toordinal() - date(1970, 1, 1).toordinal()
    source = bytes_source(b"\x01\x00" + struct.pack("<2i", 0, days), cls=ctypes.RespBuffCls)
    nullable = registry.get_from_name("Nullable(Date32)")
    assert list(nullable.read_column(source, 2, QueryContext())) == [None, date(1600, 1, 1)]

    for day in (-719163, 2932897, -(2**31), 2**31 - 1, -719528):
        payload = struct.pack("<i", day)
        source = bytes_source(payload, cls=ctypes.RespBuffCls)
        with pytest.raises(ValueError):
            ctypes.data_conv.read_date32_col(source, 1)
        source = bytes_source(payload, cls=ctypes.RespBuffCls)
        assert list(date_type.read_column(source, 1, QueryContext(query_formats={"Date32": "int"}))) == [day]
    # Year zero is valid on the server, but cannot be represented by datetime.date.
    payload = struct.pack("<i", -719528)
    source = bytes_source(b"\x01\x01\x01d\x06Date32" + payload, cls=ctypes.RespBuffCls)
    with pytest.raises(ValueError):
        _ = parse_response(source).result_rows


def test_low_cardinality():
    result = parse_response(bytes_source(LOW_CARDINALITY))
    assert result.result_set == [("CDMA",), ("GSM",), ("UMTS",)]


def test_low_card_array():
    result = parse_response(bytes_source(LOW_CARD_ARRAY))
    assert result.first_row == ([],), ([],)


def test_map():
    result = parse_response(bytes_source(SIMPLE_MAP))
    check_result(result, {"key1": "value1", "key2": "value2"})
    result = parse_response(bytes_source(LOW_CARD_MAP))
    check_result(result, {"george": UUID("1d439f79-c57d-5f23-52c6-ffccca93e1a9"), "igor": None})


def test_ip():
    ips = ["192.168.5.3", "202.44.8.25", "0.0.2.2"]
    ipv4_type = registry.get_from_name("IPv4")
    dest = bytearray()
    ipv4_type.write_column(ips, dest, InsertContext("", [], []))
    python = ipv4_type.read_column_data(bytes_source(bytes(dest)), 3, QueryContext(), None)
    assert tuple(python) == tuple(IPv4Address(ip) for ip in ips)


def test_point():
    points = ((3.22, 3.22), (5.22, 5.22), (4.22, 4.22))
    point_type = registry.get_from_name("Point")
    dest = bytearray()
    point_type.write_column(points, dest, InsertContext("", [], []))
    python = point_type.read_column_data(bytes_source(bytes(dest)), 3, QueryContext(), [None, None])
    assert tuple(python) == tuple(point for point in points)


@pytest.mark.parametrize(
    ("type_name", "values"),
    [
        (
            "MultiPoint",
            [[(13.0, 23.0), (14.0, 24.0)], [], [(15.0, 25.0)]],
        ),
        (
            "Array(MultiPoint)",
            [[[(13.0, 23.0)], []], [], [[(14.0, 24.0), (15.0, 25.0)]]],
        ),
        (
            "Tuple(MultiPoint, UInt8)",
            [([(13.0, 23.0)], 7), ([], 13), ([(14.0, 24.0)], 79)],
        ),
        (
            "Array(Tuple(MultiPoint, UInt8))",
            [[([(13.0, 23.0)], 7)], [], [([], 13), ([(14.0, 24.0)], 79)]],
        ),
        (
            "Map(String, MultiPoint)",
            [
                {"first": [(13.0, 23.0)]},
                {},
                {"second": [(14.0, 24.0), (15.0, 25.0)]},
            ],
        ),
    ],
)
def test_multi_point_native_container_matrix(type_name, values):
    ch_type = registry.get_from_name(type_name)
    dest = bytearray()
    ch_type.write_column(values, dest, InsertContext("", [], []))

    source = bytes_source(bytes(dest))
    assert list(ch_type.read_column(source, len(values), QueryContext())) == values


def test_multi_point_registry_case_behavior():
    assert registry.get_from_name("MultiPoint").name == "MultiPoint"
    for spelling in ("multipoint", "MULTIPOINT"):
        with pytest.raises(InternalError, match="Unrecognized ClickHouse type base"):
            registry.get_from_name(spelling)


def test_geometry():
    tagged = [
        typed_variant([(13.0, 23.0), (14.0, 24.0)], "LineString"),
        typed_variant([[(31.0, 41.0), (32.0, 42.0)]], "MultiLineString"),
        typed_variant([[[(51.0, 61.0)]]], "MultiPolygon"),
        typed_variant((71.0, 81.0), "Point"),
        typed_variant([[(91.0, 101.0), (92.0, 102.0)]], "Polygon"),
        typed_variant([(111.0, 121.0)], "Ring"),
        typed_variant([(131.0, 141.0), (132.0, 142.0)], "MultiPoint"),
        None,
    ]
    expected = [value.value if value is not None else None for value in tagged]
    expected_body = b"".join(
        [
            struct.pack("<Q", 0),
            bytes([0, 1, 2, 3, 4, 5, 6, 255]),
            struct.pack("<Q2d2d", 2, 13.0, 14.0, 23.0, 24.0),
            struct.pack("<QQ2d2d", 1, 2, 31.0, 32.0, 41.0, 42.0),
            struct.pack("<QQQdd", 1, 1, 1, 51.0, 61.0),
            struct.pack("<dd", 71.0, 81.0),
            struct.pack("<QQ2d2d", 1, 2, 91.0, 92.0, 101.0, 102.0),
            struct.pack("<Qdd", 1, 111.0, 121.0),
            struct.pack("<Q2d2d", 2, 131.0, 132.0, 141.0, 142.0),
        ]
    )
    geometry_type = registry.get_from_name("Geometry")
    dest = bytearray()
    geometry_type.write_column(tagged, dest, InsertContext("", [], []))
    assert bytes(dest) == expected_body

    assert geometry_type.name == "Geometry"
    assert geometry_type.python_type is None
    assert geometry_type.valid_formats == ("typed", "native")
    assert registry.get_from_name("GEOMETRY").name == "Geometry"
    assert geometry_type.read_column(bytes_source(expected_body), len(tagged), QueryContext()) == expected
    assert geometry_type.read_column(bytes_source(expected_body), len(tagged), QueryContext(query_formats={"Variant": "typed"})) == expected
    assert geometry_type.read_column(bytes_source(expected_body), len(tagged), QueryContext(query_formats={"Geometry": "typed"})) == tagged


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_geometry_unknown_discriminator_is_data_error(buffer_cls):
    geometry_type = registry.get_from_name("Geometry")
    source = bytes_source(struct.pack("<Q", 0) + b"\x07", cls=buffer_cls)
    ctx = QueryContext()
    ctx.start_column("geometry_value")

    with pytest.raises(
        DataError,
        match=(
            r"Column 'geometry_value' has Variant discriminator 7, but the type definition has 7 alternatives\. "
            r"The server sent an unknown type member or the Native stream is corrupt\."
        ),
    ):
        geometry_type.read_column(source, 1, ctx)


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_geometry_ch_27_1_prefix_and_collection(buffer_cls):
    point_body = b"".join(
        [
            struct.pack("<QQ", 0, 0),
            bytes([3]),
            struct.pack("<dd", 13.0, 79.0),
        ]
    )
    geometry_type = registry.get_from_name("Geometry")
    assert len(geometry_type._alternative_names) == 7
    assert "GeometryCollection" not in type_map
    assert "_GeometryCollection" not in type_map
    assert "_GeometryCollectionVariant" not in type_map

    ctx_27_1 = QueryContext()
    ctx_27_1._has_geometry_collection = True
    assert geometry_type.read_column(bytes_source(point_body, cls=buffer_cls), 1, ctx_27_1) == [(13.0, 79.0)]

    # Discriminator 7 is GeometryCollection: Array(Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon))
    # Inner Variant order: 0=LineString, 1=MultiLineString, 2=MultiPoint, 3=MultiPolygon, 4=Point, 5=Polygon
    collection_body = b"".join(
        [
            struct.pack("<QQ", 0, 0),  # outer Geometry prefix + inner GeometryCollection Variant prefix
            bytes([3, 7, 7, 255]),  # Point, mixed GeometryCollection, empty GeometryCollection, NULL
            struct.pack("<dd", 13.0, 79.0),  # outer Point
            struct.pack("<QQ", 3, 3),  # Array offsets: 3 elements, then 0 elements
            bytes([4, 0, 255]),  # inner discriminators: Point, LineString, NULL
            struct.pack("<Q2d2d", 2, 17.0, 18.0, 27.0, 28.0),  # inner LineString (disc 0)
            struct.pack("<dd", 31.0, 41.0),  # inner Point (disc 4)
        ]
    )
    expected = [(13.0, 79.0), [(31.0, 41.0), [(17.0, 27.0), (18.0, 28.0)], None], [], None]
    assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, ctx_27_1) == expected

    # Variant format settings must not affect Geometry or GeometryCollection contents.
    variant_typed_ctx = QueryContext(query_formats={"Variant": "typed"})
    variant_typed_ctx._has_geometry_collection = True
    assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, variant_typed_ctx) == expected

    variant_col_typed_ctx = QueryContext(column_formats={"g": {"Variant": "typed"}})
    variant_col_typed_ctx.start_column("g")
    variant_col_typed_ctx._has_geometry_collection = True
    assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, variant_col_typed_ctx) == expected

    expected_typed = [
        typed_variant((13.0, 79.0), "Point"),
        TypedVariant(
            [
                typed_variant((31.0, 41.0), "Point"),
                typed_variant([(17.0, 27.0), (18.0, 28.0)], "LineString"),
                None,
            ],
            "GeometryCollection",
        ),
        TypedVariant([], "GeometryCollection"),
        None,
    ]
    typed_ctx = QueryContext(query_formats={"Geometry": "typed"})
    typed_ctx._has_geometry_collection = True
    assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, typed_ctx) == expected_typed

    geom_col_typed_ctx = QueryContext(column_formats={"g": {"Geometry": "typed"}})
    geom_col_typed_ctx.start_column("g")
    geom_col_typed_ctx._has_geometry_collection = True
    assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, geom_col_typed_ctx) == expected_typed

    # Global read formats must also stay isolated under the Geometry key.
    read_snapshot = dict(ch_read_formats)
    try:
        set_read_format("Variant", "typed")
        assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, ctx_27_1) == expected
        set_read_format("Geometry", "typed")
        assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, ctx_27_1) == expected_typed
        native_override_ctx = QueryContext(query_formats={"Geometry": "native"})
        native_override_ctx._has_geometry_collection = True
        assert geometry_type.read_column(bytes_source(collection_body, cls=buffer_cls), 4, native_override_ctx) == expected
    finally:
        ch_read_formats.clear()
        ch_read_formats.update(read_snapshot)

    # Write with 27.1 emits the 16-byte prefix (outer + inner Variant) for Point.
    insert_ctx_27_1 = InsertContext("", [], [])
    insert_ctx_27_1._has_geometry_collection = True
    dest_27_1 = bytearray()
    geometry_type.write_column([typed_variant((13.0, 79.0), "Point")], dest_27_1, insert_ctx_27_1)
    assert bytes(dest_27_1) == point_body

    # Write with < 27.1 keeps the 8-byte prefix.
    dest_legacy = bytearray()
    geometry_type.write_column([typed_variant((13.0, 79.0), "Point")], dest_legacy, InsertContext("", [], []))
    assert bytes(dest_legacy) == struct.pack("<Q", 0) + bytes([3]) + struct.pack("<dd", 13.0, 79.0)

    # Plain Python lists must not auto-dispatch to GeometryCollection.
    with pytest.raises(DataError, match="Cannot map Python type list"):
        geometry_type.write_column([[(13.0, 79.0)]], bytearray(), insert_ctx_27_1)

    # Constructing Geometry while _building_server_type_name is active must keep the inner Variant order.
    token = registry._building_server_type_name.set("Geometry")
    try:
        server_geometry = type(geometry_type)(geometry_type.type_def)
    finally:
        registry._building_server_type_name.reset(token)
    assert server_geometry._collection_element.name == "GeometryCollection"
    assert server_geometry.read_column(bytes_source(collection_body, cls=buffer_cls), 4, typed_ctx) == expected_typed


@pytest.mark.parametrize(
    "type_name, value, expected_body_suffix",
    [
        ("Array(Geometry)", [[typed_variant((13.0, 79.0), "Point")]], struct.pack("<Q", 1) + bytes([3]) + struct.pack("<dd", 13.0, 79.0)),
        (
            "Tuple(Geometry, UInt8)",
            [(typed_variant((13.0, 79.0), "Point"), 5)],
            bytes([3]) + struct.pack("<dd", 13.0, 79.0) + bytes([5]),
        ),
        (
            "Map(String, Geometry)",
            [{"p": typed_variant((13.0, 79.0), "Point")}],
            struct.pack("<Q", 1) + b"\x01p" + bytes([3]) + struct.pack("<dd", 13.0, 79.0),
        ),
    ],
)
def test_geometry_ch_27_1_containers(type_name, value, expected_body_suffix):
    ch_type = registry.get_from_name(type_name)
    insert_ctx = InsertContext("", [], [])
    insert_ctx._has_geometry_collection = True
    dest = bytearray()
    ch_type.write_column(value, dest, insert_ctx)
    assert bytes(dest) == struct.pack("<QQ", 0, 0) + expected_body_suffix

    query_ctx = QueryContext()
    query_ctx._has_geometry_collection = True
    expected = registry.get_from_name(type_name).read_column(
        bytes_source(struct.pack("<Q", 0) + expected_body_suffix),
        len(value),
        QueryContext(),
    )
    assert ch_type.read_column(bytes_source(dest), len(value), query_ctx) == expected


def _init_result(version: str) -> InitializationResult:
    return InitializationResult(
        server_info=ServerInfo(version, timezone.utc, {}),
        client_setting_writes=(),
        protocol_version=0,
        timezone_dst_safe=True,
        apply_server_timezone=False,
        builtin_settings=frozenset(),
    )


def _geometry_insert_context() -> InsertContext:
    return InsertContext(
        "geo_test",
        ["g"],
        [registry.get_from_name("Geometry")],
        data=[[typed_variant((13.0, 79.0), "Point")]],
    )


def _expected_geometry_block(has_collection: bool) -> bytes:
    prefix = struct.pack("<QQ", 0, 0) if has_collection else struct.pack("<Q", 0)
    # INSERT header + 1 col, 1 row, name "g", type "Geometry", prefix, disc 3 (Point), (13.0, 79.0)
    return b"INSERT INTO geo_test (`g`) FORMAT Native\n\x01\x01\x01g\x08Geometry" + prefix + bytes([3]) + struct.pack("<dd", 13.0, 79.0)


@pytest.mark.parametrize(
    "version, has_collection",
    [
        ("26.12.1.100", False),
        ("27.0.0.1", False),
        ("27.1", True),
        ("27.1.1.2264", True),
    ],
)
def test_geometry_collection_version_cutoff(version, has_collection):
    client = HttpClient.__new__(HttpClient)
    client._apply_init_result(_init_result(version))
    assert client._geometry_collection is has_collection

    ctx = client.create_query_context("SELECT 1")
    assert ctx._has_geometry_collection is has_collection

    # Reusing a context across clients refreshes the flag to the active client's server version.
    other = QueryContext("SELECT 1")
    other._has_geometry_collection = not has_collection
    copied = client.create_query_context("SELECT 1", context=other)
    assert copied._has_geometry_collection is has_collection


@pytest.mark.parametrize(
    "version, initial_flag, has_collection",
    [
        ("26.12.1.100", True, False),
        ("27.1.1.2264", False, True),
    ],
)
def test_http_data_insert_propagates_geometry_collection_flag(version, initial_flag, has_collection):
    captured: dict[str, object] = {}
    base_transform = NativeTransform()

    class CapturingTransform(NativeTransform):
        def build_insert(self, context, error_handler=None):
            captured["transform_flag"] = context._has_geometry_collection
            return base_transform.build_insert(context, error_handler)

    def execute_data_insert(context, _runtime, block_gen, _rebuild_block_gen):
        captured["backend_flag"] = context._has_geometry_collection
        captured["payload"] = b"".join(block_gen)
        return QuerySummary()

    with patch.object(Client, "_init_common_settings", autospec=True):
        client = HttpClient(
            interface="http",
            host="localhost",
            port=8123,
            username="default",
            password="",
            database="default",
            compress=False,
        )
    client._apply_init_result(_init_result(version))
    client._transform = CapturingTransform()
    client._backend = Mock()
    client._backend.execute_data_insert.side_effect = execute_data_insert

    context = _geometry_insert_context()
    context._has_geometry_collection = initial_flag
    client.data_insert(context)

    assert captured["transform_flag"] is has_collection
    assert captured["backend_flag"] is has_collection
    assert captured["payload"] == _expected_geometry_block(has_collection)

    # Reuse the same InsertContext against a client with the opposite capability.
    other_version = "26.12.1.100" if has_collection else "27.1.1.2264"
    other_expected = not has_collection
    with patch.object(Client, "_init_common_settings", autospec=True):
        other_client = HttpClient(
            interface="http",
            host="localhost",
            port=8123,
            username="default",
            password="",
            database="default",
            compress=False,
        )
    other_client._apply_init_result(_init_result(other_version))
    other_client._transform = CapturingTransform()
    other_client._backend = Mock()
    other_client._backend.execute_data_insert.side_effect = execute_data_insert

    captured.clear()
    context.data = [[typed_variant((13.0, 79.0), "Point")]]
    other_client.data_insert(context)

    assert captured["transform_flag"] is other_expected
    assert captured["backend_flag"] is other_expected
    assert captured["payload"] == _expected_geometry_block(other_expected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version, initial_flag, has_collection",
    [
        ("26.12.1.100", True, False),
        ("27.1.1.2264", False, True),
    ],
)
async def test_async_http_data_insert_propagates_geometry_collection_flag(version, initial_flag, has_collection):
    captured: dict[str, object] = {}
    base_transform = NativeTransform()

    class CapturingTransform(NativeTransform):
        def build_insert(self, context, error_handler=None):
            captured["transform_flag"] = context._has_geometry_collection
            return base_transform.build_insert(context, error_handler)

    async def execute_data_insert(context, _runtime, block_gen, _rebuild_block_gen):
        captured["backend_flag"] = context._has_geometry_collection
        chunks = [chunk async for chunk in block_gen]
        captured["payload"] = b"".join(chunks)
        return QuerySummary()

    client = AsyncClient(interface="http", host="localhost", port=8123)
    client._apply_init_result(_init_result(version))
    client._transform = CapturingTransform()
    client._backend.execute_data_insert = AsyncMock(side_effect=execute_data_insert)

    context = _geometry_insert_context()
    context._has_geometry_collection = initial_flag
    await client.data_insert(context)

    assert captured["transform_flag"] is has_collection
    assert captured["backend_flag"] is has_collection
    assert captured["payload"] == _expected_geometry_block(has_collection)

    # Reuse the same InsertContext against a client with the opposite capability.
    other_version = "26.12.1.100" if has_collection else "27.1.1.2264"
    other_expected = not has_collection
    other_client = AsyncClient(interface="http", host="localhost", port=8123)
    other_client._apply_init_result(_init_result(other_version))
    other_client._transform = CapturingTransform()
    other_client._backend.execute_data_insert = AsyncMock(side_effect=execute_data_insert)

    captured.clear()
    context.data = [[typed_variant((13.0, 79.0), "Point")]]
    await other_client.data_insert(context)

    assert captured["transform_flag"] is other_expected
    assert captured["backend_flag"] is other_expected
    assert captured["payload"] == _expected_geometry_block(other_expected)


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_empty_tuple_native_markers_and_stream_alignment(buffer_cls):
    tuple_type = registry.get_from_name("Tuple()")
    uint8_type = registry.get_from_name("UInt8")
    source = bytes_source(b"000" + bytes((13, 79, 80)), cls=buffer_cls)

    assert tuple_type.read_column_data(source, 3, QueryContext(), []) == ((), (), ())
    assert list(uint8_type.read_column_data(source, 3, QueryContext(), None)) == [13, 79, 80]


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
@pytest.mark.parametrize("type_name", ["Array(UInt8)", "Array(String)", "UInt64", "FixedString(4)", "Nullable(String)"])
def test_zero_row_column_as_first_read(buffer_cls, type_name):
    source = bytes_source(bytes((79,)), cls=buffer_cls)

    assert list(registry.get_from_name(type_name).read_column(source, 0, QueryContext())) == []
    assert source.read_byte() == 79


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_empty_string_after_one_byte_first_chunk(buffer_cls):
    # The length byte arrives alone, so the C buffer has not loaded a chunk before the zero byte read
    source = bytes_source(bytes((0, 79)), chunk_size=1, cls=buffer_cls)

    assert source.read_leb128_str() == ""
    assert source.read_byte() == 79


def test_empty_tuple_native_write_and_size():
    tuple_type = registry.get_from_name("Tuple()")
    dest = bytearray()

    tuple_type.write_column_data([(), (), ()], dest, InsertContext("", [], []))

    assert dest == b"000"
    assert tuple_type.data_size([(), (), ()]) == 1


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
@pytest.mark.parametrize("null_map", [b"\x01\x00\x00\x00", b"\x01" * 4, b"\x00" * 4, b""])
def test_nullable_tuple_native_null_map_and_stream_alignment(buffer_cls, null_map):
    tuple_type = registry.get_from_name("Nullable(Tuple(name Nullable(String), value UInt8))")
    values = [
        {"name": None, "value": 13},
        {"name": "S", "value": 79},
        {"name": None, "value": 80},
        {"name": "", "value": 81},
    ]
    body = b"\x01\x00\x01\x00" + b"\x00\x01S\x00\x00" + bytes((13, 79, 80, 81))
    source = bytes_source(b"\x4f" + null_map + (body if null_map else b"") + b"\x53", cls=buffer_cls)

    assert source.read_byte() == 79
    assert tuple_type.read_column(source, len(null_map), QueryContext()) == [
        None if is_null else value for is_null, value in zip(null_map, values)
    ]
    assert list(registry.get_from_name("UInt8").read_column(source, 1, QueryContext())) == [83]


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_nullable_empty_tuple_native_markers(buffer_cls):
    tuple_type = registry.get_from_name("Nullable(Tuple())")
    source = bytes_source(b"\x01\x00\x01" + b"000" + bytes((13, 79, 80)), cls=buffer_cls)
    ctx = QueryContext()

    assert tuple_type.read_column_data(source, 3, ctx, []) == [None, (), None]
    assert list(registry.get_from_name("UInt8").read_column_data(source, 3, ctx, None)) == [13, 79, 80]

    dest = bytearray()
    tuple_type.write_column_data([None, (), None], dest, InsertContext("", [], []))
    assert dest == b"\x01\x00\x01" + b"000"
    assert tuple_type.data_size([None, (), None]) == 2
    assert tuple_type.insert_name == "Nullable(Tuple())"


@pytest.mark.parametrize(
    "type_name, values, expected",
    [
        ("Nullable(Tuple(UInt8, String))", [None, (13, "S")], b"\x01\x00\x00\x0d\x00\x01S"),
        ("Nullable(Point)", [None, (13, 79)], b"\x01\x00" + struct.pack("<4d", 0, 13, 0, 79)),
        (
            "Nullable(Tuple(value Nullable(SimpleAggregateFunction(anyLast, UInt64)), number UInt8))",
            [None, (13, 79), (None, 80)],
            b"\x01\x00\x00\x01\x00\x01" + struct.pack("<3Q", 0, 13, 0) + b"\x00\x4f\x50",
        ),
    ],
)
def test_nullable_tuple_native_write_payload(type_name, values, expected):
    dest = bytearray()
    registry.get_from_name(type_name).write_column(values, dest, InsertContext("", [], []))
    assert dest == expected


@pytest.mark.parametrize(
    "values, expected",
    [
        ([None, 13, None], b"\x01\x00\x01" + struct.pack("<3Q", 0, 13, 0)),
        ([None, None], b"\x01\x01" + bytes(16)),
    ],
)
def test_nullable_simple_aggregate_function_native_write(values, expected):
    dest = bytearray()
    registry.get_from_name("Nullable(SimpleAggregateFunction(anyLast, UInt64))").write_column(values, dest, InsertContext("", [], []))
    assert dest == expected


@pytest.mark.parametrize(
    "element_type, value",
    [
        ("UInt64", "13"),
        ("UInt64", 13.75),
        ("Int128", "79"),
        ("Decimal32(2)", decimal.Decimal("13.79")),
        ("Decimal64(2)", "13.79"),
        ("Decimal128(2)", decimal.Decimal("13.79")),
        ("Decimal256(2)", decimal.Decimal("13.79")),
        ("String", b"user_1"),
        ("FixedString(6)", b"user_1"),
        ("Date", date(2026, 10, 22)),
        ("DateTime('UTC')", datetime(2026, 10, 22, tzinfo=timezone.utc)),
        ("IPv4", IPv4Address("10.0.0.13")),
        ("UUID", UUID(int=13)),
        ("Enum8('user_1'=13)", "user_1"),
    ],
)
@pytest.mark.parametrize("all_null", [False, True], ids=["mixed", "all-null"])
def test_nullable_tuple_scalar_defaults_and_inference(element_type, value, all_null):
    ch_type = registry.get_from_name(f"Nullable(Tuple({element_type}))")
    dest = bytearray()
    values = [None, None] if all_null else [None, (value,)]
    ch_type.write_column(values, dest, InsertContext("", [], []))
    plain = bytearray()
    registry.get_from_name(element_type).write_column([value], plain, InsertContext("", [], []))
    default = b"\x00" if element_type == "String" else bytes(len(plain))
    assert dest == (b"\x01\x01" + default * 2 if all_null else b"\x01\x00" + default + plain)


@pytest.mark.parametrize("size, precision", [(32, 9), (64, 18), (128, 38), (256, 76)])
def test_decimal_alias_canonical_precision(size, precision):
    ch_type = registry.get_from_name(f"Decimal{size}(2)")
    assert ch_type.name == f"Decimal({precision}, 2)"
    assert ch_type.prec == precision


@pytest.mark.parametrize(
    "element_type, value",
    [
        ("UInt64", None),
        ("UInt64", ""),
        ("UInt64", []),
        ("Int128", None),
        ("Int128", ""),
        ("Int128", []),
        ("Decimal(9, 2)", None),
        ("Decimal(9, 2)", ""),
        ("Decimal(38, 2)", []),
        ("String", None),
        ("Array(UInt8)", None),
        ("Tuple(UInt8)", None),
        ("Tuple(UInt8)", ()),
        ("LowCardinality(String)", None),
        ("LowCardinality(UInt64)", ""),
    ],
)
def test_nullable_tuple_mask_preserves_visible_validation(element_type, value):
    ch_type = registry.get_from_name(f"Nullable(Tuple(element {element_type}))")
    ctx = InsertContext("", [], [])
    with pytest.raises((TypeError, ValueError, AttributeError, DataError, decimal.InvalidOperation)) as original:
        ch_type.write_column([{"element": value}], bytearray(), ctx)
    with pytest.raises(type(original.value)):
        ch_type.write_column([None, {"element": value}], bytearray(), ctx)


@pytest.mark.parametrize(
    "type_name, values",
    [
        ("Nullable(Tuple(element UInt64))", [None, {}]),
        ("Array(Nullable(Tuple(element UInt64)))", [[None, {}]]),
        ("Tuple(Nullable(Tuple(element UInt64)))", [(None,), ({},)]),
        ("Array(Tuple(Nullable(Tuple(element UInt64))))", [[(None,), ({},)]]),
    ],
)
def test_nullable_tuple_mask_preserves_missing_key_validation(type_name, values):
    with pytest.raises(DataError, match="None in non-Nullable UInt64 column"):
        registry.get_from_name(type_name).write_column(values, bytearray(), InsertContext("", [], []))


def test_nullable_tuple_json_mask_preserves_visible_inference():
    ch_type = registry.get_from_name("Nullable(Tuple(JSON))")
    visible = [(None,), ('{"k":13}',)]
    ordinary = bytearray()
    masked = bytearray()
    ctx = InsertContext("", [], [])
    ch_type.write_column_data(visible, ordinary, ctx)
    ch_type.write_column_data([None, *visible], masked, ctx)
    assert masked == b"\x01\x00\x00\x04null" + ordinary[2:]


@pytest.mark.parametrize("value", [(13, 79, 80), 13])
def test_nullable_tuple_wrong_length_names_visible_row(value):
    with pytest.raises(DataError, match="at row 1"):
        registry.get_from_name("Nullable(Tuple(UInt64, UInt8))").write_column([None, value], bytearray(), InsertContext("", [], []))


@pytest.mark.parametrize("value", [None, 13])
def test_nonnullable_tuple_nonsequence_row_is_data_error(value):
    with pytest.raises(DataError, match=r"Tuple\(UInt64, UInt8\) expects a sequence with 2 elements at row 1"):
        registry.get_from_name("Tuple(UInt64, UInt8)").write_column([(13, 79), value], bytearray(), InsertContext("", [], []))


@pytest.mark.parametrize(
    "type_name, values, row",
    [
        ("Tuple(value Nullable(UInt8))", [{"value": 13}, None], 1),
        ("Tuple(value Nullable(UInt8))", [None, {"value": 13}], 0),
        ("Array(Tuple(value Nullable(UInt8)))", [[{"value": 13}, None]], 1),
        ("Nullable(Tuple(inner Tuple(value Nullable(UInt8))))", [None, {"inner": {"value": 13}}, {"inner": None}], 2),
    ],
)
def test_nonnullable_named_tuple_rejects_visible_none_dict_row(type_name, values, row):
    with pytest.raises(DataError, match=rf"expects a sequence with 1 elements at row {row}"):
        registry.get_from_name(type_name).write_column(values, bytearray(), InsertContext("", [], []))


def test_nullable_named_tuple_accepts_none_dict_row():
    dest = bytearray()
    registry.get_from_name("Nullable(Tuple(value Nullable(UInt8)))").write_column([{"value": 13}, None], dest, InsertContext("", [], []))
    assert dest == b"\x00\x01\x00\x01\x0d\x00"


@pytest.mark.parametrize("values", [[None], [None, (13,)]])
def test_nullable_tuple_unsupported_element_still_rejected(values):
    with pytest.raises(NotSupportedError, match="serialization.*not supported"):
        registry.get_from_name("Nullable(Tuple(AggregateFunction(sum, UInt64)))").write_column(
            values, bytearray(), InsertContext("", [], [])
        )


@pytest.mark.parametrize(
    "type_name, values, expected",
    [
        ("Array(Nullable(Tuple()))", [[None, ()], [], [()]], [[None, ()], [], [()]]),
        (
            "Tuple(Nullable(Tuple()), UInt8)",
            [(None, 13), ((), 79), (None, 80)],
            ((None, 13), ((), 79), (None, 80)),
        ),
    ],
)
@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_nullable_empty_tuple_composes_in_containers(type_name, values, expected, buffer_cls):
    ch_type = registry.get_from_name(type_name)
    dest = bytearray()
    ch_type.write_column(values, dest, InsertContext("", [], []))
    source = bytes_source(bytes(dest) + bytes((13, 79, 80)), cls=buffer_cls)

    assert ch_type.read_column(source, 3, QueryContext()) == expected
    assert list(registry.get_from_name("UInt8").read_column(source, 3, QueryContext())) == [13, 79, 80]
    assert ch_type.insert_name == type_name


@pytest.mark.parametrize(
    "type_name, values",
    [
        ("Array(UInt8)", [[13, 79], [], [80]]),
        ("Array(UInt8)", [[], [], []]),
        ("Array(Nullable(String))", [["user_1", None], [], ["user_2"]]),
        ("Array(LowCardinality(String))", [["user_1", "user_2"], [], ["user_1"]]),
        ("Array(Array(UInt8))", [[[13], []], [], [[79, 80]]]),
        ("Array(Array(Array(UInt8)))", [[[[13]], [[], [79]]], [[]], []]),
    ],
)
@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_array_native_round_trip_and_stream_alignment(type_name, values, buffer_cls):
    ch_type = registry.get_from_name(type_name)
    dest = bytearray()
    ch_type.write_column(values, dest, InsertContext("", [], []))
    source = bytes_source(bytes(dest) + bytes((13, 79, 80)), cls=buffer_cls)

    assert ch_type.read_column(source, len(values), QueryContext()) == values
    assert list(registry.get_from_name("UInt8").read_column(source, 3, QueryContext())) == [13, 79, 80]


@pytest.mark.parametrize("buffer_cls", [CResponseBuffer, PyResponseBuffer], ids=["cython", "python"])
def test_array_numpy_read_keeps_numpy_scalars(buffer_cls):
    ch_type = registry.get_from_name("Array(Array(UInt64))")
    values = [[[13, 79], []], [], [[80]]]
    dest = bytearray()
    ch_type.write_column(values, dest, InsertContext("", [], []))

    result = ch_type.read_column(bytes_source(bytes(dest), cls=buffer_cls), 3, QueryContext(use_numpy=True))
    assert result == values
    assert {type(v) for row in result for inner in row for v in inner} == {np.uint64}


@pytest.mark.parametrize(
    "type_name, value",
    [
        ("Tuple()", 13),
        ("Tuple()", (13,)),
        ("Tuple()", {}),
        ("Tuple()", []),
        ("Tuple()", None),
        ("Nullable(Tuple())", (13,)),
    ],
)
def test_empty_tuple_native_write_rejects_invalid_values(type_name, value):
    tuple_type = registry.get_from_name(type_name)

    with pytest.raises(DataError, match=r"Tuple\(\) values must be empty tuples"):
        tuple_type.write_column_data([value], bytearray(), InsertContext("", [], []))


def test_nested():
    result = parse_response(bytes_source(NESTED_BINARY))
    check_result(result, [{"str1": "one", "int32": 5}, {"str1": "two", "int32": 55}], 2, 0)


def test_first_item_first_row_empty_result():
    # An empty result set should return None rather than raising IndexError (#824).
    columns = ("id", "name")
    row_oriented = QueryResult([], column_names=columns, column_oriented=False)
    assert row_oriented.first_item is None
    assert row_oriented.first_row is None

    col_oriented = QueryResult([[], []], column_names=columns, column_oriented=True)
    assert col_oriented.first_item is None
    assert col_oriented.first_row is None


def test_first_item_first_row_non_empty_result():
    columns = ("id", "name")
    row_oriented = QueryResult([[1, "a"], [2, "b"]], column_names=columns, column_oriented=False)
    assert row_oriented.first_item == {"id": 1, "name": "a"}
    assert row_oriented.first_row == [1, "a"]
