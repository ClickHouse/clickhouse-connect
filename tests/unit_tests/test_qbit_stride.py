"""Native fixtures follow SerializationQBit at v26.11.7.10-stable.

The physical order is group, MSB-first bit plane, then all block rows.
Fixtures do not call the client's transpose methods.
"""

import math
from struct import pack, unpack

import pytest

from clickhouse_connect.datatypes.binary_value import _byte_source
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import options
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.options import np
from clickhouse_connect.driver.query import QueryContext
from clickhouse_connect.driver.transform import NativeTransform


@pytest.fixture(params=[False, True], ids=["python", "numpy"])
def qbit_numpy(request, monkeypatch):
    if request.param:
        assert np is not None, "The native test environment must include NumPy"
    monkeypatch.setattr(options, "np", np if request.param else None)


def _varuint(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def _string(value):
    encoded = value.encode()
    return _varuint(len(encoded)) + encoded


def _vectors(dimension, rows=3):
    return [[float(start + index) for index in range(dimension)] for start in (13, 79, 137)[:rows]]


def _qbit_payload(element_type, dimension, stride, vectors):
    bits = {"BFloat16": 16, "Float32": 32, "Float64": 64}[element_type]
    words = []
    for vector in vectors:
        if element_type == "Float64":
            words.append(unpack(f"<{dimension}Q", pack(f"<{dimension}d", *vector)))
        else:
            row = unpack(f"<{dimension}I", pack(f"<{dimension}f", *vector))
            words.append(tuple(word >> 16 for word in row) if element_type == "BFloat16" else row)
    plane_bytes = (stride + 7) // 8
    output = bytearray()
    for group in range(dimension // stride):
        for bit in range(bits - 1, -1, -1):
            for row in words:
                plane = bytearray(plane_bytes)
                for index in range(stride):
                    if row[group * stride + index] & (1 << bit):
                        plane[plane_bytes - 1 - index // 8] |= 1 << (index % 8)
                output.extend(plane)
    return bytes(output)


def _block(type_name, rows, payload):
    tail = b"".join(pack("<H", value) for value in (13, 79, 137)[:rows])
    return _varuint(2) + _varuint(rows) + _string("v") + _string(type_name) + payload + _string("tail") + _string("UInt16") + tail


def _read(type_name, rows, payload):
    result = NativeTransform.parse_response(_byte_source(_block(type_name, rows, payload)), QueryContext(use_none=True))
    values = result.result_rows
    assert [row[1] for row in values] == [13, 79, 137][:rows]
    return result, [row[0] for row in values]


@pytest.mark.parametrize("element_type", ["BFloat16", "Float32", "Float64"])
@pytest.mark.parametrize("dimension,stride", [(16, 8), (32, 16), (24, 8), (13, 13)])
def test_qbit_stride_metadata(element_type, dimension, stride):
    qbit = get_from_name(f"QBit({element_type}, {dimension}, {stride})")
    expected = f"QBit({element_type}, {dimension})" if stride == dimension else f"QBit({element_type}, {dimension}, {stride})"
    assert qbit.name == expected
    bits = {"BFloat16": 16, "Float32": 32, "Float64": 64}[element_type]
    assert len(qbit._tuple_type.element_types) == bits * (dimension // stride)
    assert all(element.name == f"FixedString({(stride + 7) // 8})" for element in qbit._tuple_type.element_types)
    assert qbit.byte_size == bits * (dimension // stride) * ((stride + 7) // 8)


@pytest.mark.parametrize("element_type", ["BFloat16", "Float32", "Float64"])
@pytest.mark.parametrize("dimension,stride", [(16, 8), (32, 16), (24, 8), (13, 13)])
@pytest.mark.parametrize("rows", [1, 3])
def test_qbit_stride_native_block(qbit_numpy, element_type, dimension, stride, rows):
    vectors = _vectors(dimension, rows)
    name = f"QBit({element_type}, {dimension}, {stride})"
    result, values = _read(name, rows, _qbit_payload(element_type, dimension, stride, vectors))
    assert values == vectors
    expected = f"QBit({element_type}, {dimension})" if stride == dimension else name
    assert result.column_types[0].name == expected


def test_qbit_stride_literal_planes():
    # IEEE Float32 1.0 is 0x3f800000, so planes2 through8 contain eight set bits.
    group = b"\x00" * 2 + b"\xff" * 7 + b"\x00" * 23
    payload = group * 2
    assert _qbit_payload("Float32", 16, 8, [[1.0] * 16]) == payload
    _, values = _read("QBit(Float32, 16, 8)", 1, payload)
    assert values == [[1.0] * 16]


@pytest.mark.parametrize("element_type", ["BFloat16", "Float32", "Float64"])
def test_qbit_stride_native_insert_uses_declared_layout(qbit_numpy, element_type):
    vectors = _vectors(24)
    qbit = get_from_name(f"QBit({element_type}, 24, 8)")
    context = InsertContext("qbit_stride", ["v", "tail"], [qbit, get_from_name("UInt16")], data=list(zip(vectors, [13, 79, 137])))
    wire = b"".join(NativeTransform.build_insert(context))
    assert context.insert_exception is None
    # Older clients write the default-stride type and rely on server conversion.
    # Both layouts must represent the same vectors under their declared type.
    parameters = qbit.name[qbit.name.index("(") + 1 : -1].split(", ")
    declared_stride = int(parameters[2]) if len(parameters) == 3 else 24
    expected = b"INSERT INTO qbit_stride (`v`, `tail`) FORMAT Native\n" + _block(
        qbit.name, 3, _qbit_payload(element_type, 24, declared_stride, vectors)
    )
    assert wire == expected


@pytest.mark.parametrize("element_type", ["BFloat16", "Float32", "Float64"])
@pytest.mark.parametrize("shape", ["nullable", "array", "tuple", "array_tuple", "array_nullable", "dynamic"])
def test_qbit_stride_native_composed_types(qbit_numpy, element_type, shape):
    name = f"QBit({element_type}, 24, 8)"
    vectors = _vectors(24)
    payload = _qbit_payload(element_type, 24, 8, vectors)
    offsets = pack("<3Q", 1, 1, 3)
    if shape == "nullable":
        type_name = f"Nullable({name})"
        payload = b"\x00\x01\x00" + _qbit_payload(element_type, 24, 8, [vectors[0], [0.0] * 24, vectors[2]])
        expected = [vectors[0], None, vectors[2]]
    elif shape == "array":
        type_name = f"Array({name})"
        payload = offsets + payload
        expected = [[vectors[0]], [], [vectors[1], vectors[2]]]
    elif shape == "tuple":
        type_name = f"Tuple({name}, UInt8)"
        payload += b"\x0d\x4f\x89"
        expected = list(zip(vectors, [13, 79, 137]))
    elif shape == "array_tuple":
        type_name = f"Array(Tuple({name}, UInt8))"
        payload = offsets + payload + b"\x0d\x4f\x89"
        expected = [[(vectors[0], 13)], [], [(vectors[1], 79), (vectors[2], 137)]]
    elif shape == "array_nullable":
        type_name = f"Array(Nullable({name}))"
        payload = offsets + b"\x00\x01\x00" + _qbit_payload(element_type, 24, 8, [vectors[0], [0.0] * 24, vectors[2]])
        expected = [[vectors[0]], [], [None, vectors[2]]]
    else:
        type_name = "Dynamic"
        # Native structure version2 sends one distinct type name. QBit sorts
        # before the appended shared String variant and has discriminator0.
        payload = pack("<Q", 2) + _varuint(1) + _string(name) + pack("<Q", 0) + b"\x00" * 3 + payload
        expected = vectors
    _, values = _read(type_name, 3, payload)
    assert values == expected


@pytest.mark.parametrize("dimension,stride", [(16, 0), (16, -8), (16, 24), (16, 6), (18, 6), (8200, 8)])
def test_qbit_invalid_stride(dimension, stride):
    with pytest.raises(ValueError):
        get_from_name(f"QBit(Float32, {dimension}, {stride})")


def test_qbit_stride_maximum_groups():
    qbit = get_from_name("QBit(Float32, 8192, 8)")
    assert len(qbit._tuple_type.element_types) == 32 * 1024


def test_qbit_stride_empty_native_block():
    result, values = _read("QBit(Float32, 24, 8)", 0, b"")
    assert values == []
    assert result.column_types[0].name == "QBit(Float32, 24, 8)"


def test_qbit_stride_special_values(qbit_numpy):
    vector = [0.0] * 24
    for index, value in {0: -0.0, 7: math.inf, 8: math.nan, 15: -math.inf, 16: 1e-300, 23: -79.0}.items():
        vector[index] = value
    _, values = _read("QBit(Float64, 24, 8)", 1, _qbit_payload("Float64", 24, 8, [vector]))
    for expected, actual in zip(vector, values[0]):
        if math.isnan(expected):
            assert math.isnan(actual)
        else:
            assert actual == expected
            if expected == 0.0:
                assert math.copysign(1.0, actual) == math.copysign(1.0, expected)
