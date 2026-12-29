import gc

from helpers import (
    _ch_core,
    _encode_varint_string,
    build_native_block,
    build_native_block_from_bodies,
    pytest,
    struct,
    subprocess,
    sys,
    textwrap,
)
from test_json import _array_structured_json_block
from test_variant_dynamic import _basic_variant_block, _shared_dynamic_block

_STRUCT_KINDS = {
    "int8": "b",
    "int16": "h",
    "int32": "i",
    "int64": "q",
    "uint8": "B",
    "uint16": "H",
    "uint32": "I",
    "uint64": "Q",
    "float32": "f",
    "float64": "d",
}


def _unpack_values(values, storage):
    if storage != "native_buffer":
        return values
    kind, data, count = values
    result = [value[0] for value in struct.iter_unpack("=" + _STRUCT_KINDS[kind], data)]
    assert len(result) == count
    return result


@pytest.mark.parametrize(
    "type_name, values, leaf_type, flat",
    [
        ("Array(Array(Nullable(Int64)))", [[[13, None], []], [[79]]], "Nullable(Int64)", [13, None, 79]),
        ("Array(DateTime64(9))", [[1704164645123456789], [-1]], "DateTime64(9)", [1704164645123456789, -1]),
        (
            "Array(LowCardinality(Nullable(String)))",
            [["user_1", None], ["user_1"]],
            "LowCardinality(Nullable(String))",
            [None, "user_1"],
        ),
        (
            "Array(LowCardinality(Nullable(String)))",
            [["user_1", "user_2"], ["user_1"]],
            "LowCardinality(Nullable(String))",
            ["user_1", "user_2"],
        ),
        (
            "SimpleAggregateFunction(anyLast, Nullable(String))",
            [None, "user_1"],
            "SimpleAggregateFunction(anyLast, Nullable(String))",
            [None, "user_1"],
        ),
        ("Ring", [[(1.5, 2.5)], [(3.5, 4.5)]], "Float64", [1.5, 3.5]),
    ],
)
def test_flat_leaf_callback(type_name, values, leaf_type, flat):
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", type_name, values)]))
    calls = []

    def materialize(name, data, storage):
        data = _unpack_values(data, storage)
        calls.append((name, data, storage))
        return [value.decode() if isinstance(value, bytes) else value for value in data]

    result = batch.column_data(0, leaf_materializer=materialize)
    expected_storage = "native_buffer" if leaf_type in ("DateTime64(9)", "Float64") else "native"
    assert calls[0] == (leaf_type, flat, expected_storage)
    assert len(calls) == (2 if type_name == "Ring" else 1)
    assert result == values
    if "DateTime64" in type_name:
        assert batch.column_data(0)[0][0].microsecond == 123456


def test_variant_callback_precedes_scatter():
    batch = _ch_core.ColBatch.decode_native(_basic_variant_block([1, 0, 1, 255], ["user_1"], [13, 79]))
    calls = []

    def materialize(name, values, storage):
        values = _unpack_values(values, storage)
        calls.append((name, values, storage))
        return [f"{name}:{value.decode() if isinstance(value, bytes) else value}" for value in values]

    assert batch.column_data(0, leaf_materializer=materialize) == ["UInt64:13", "String:user_1", "UInt64:79", None]
    assert calls == [("String", ["user_1"], "native"), ("UInt64", [13, 79], "native_buffer")]


def test_dynamic_shared_preserves_binary_cells():
    cells = [b"\x0a\x0d\x00\x00\x00\x00\x00\x00\x00", b"\xffunknown"]
    batch = _ch_core.ColBatch.decode_native(_shared_dynamic_block([cells[0], None, cells[1]]))
    calls = []

    def materialize(name, values, storage):
        calls.append((name, values, storage))
        return values

    assert batch.column_data(0, leaf_materializer=materialize) == [cells[0], None, cells[1]]
    assert calls == [("Dynamic", cells, "dynamic_shared")]


def test_nested_json_shared_values_and_paths():
    batch = _ch_core.ColBatch.decode_native(_array_structured_json_block())
    calls = []

    def materialize(name, values, storage):
        calls.append((name, values, storage))
        if storage == "json_shared":
            return ["shared_value" for _ in values]
        if storage == "json_shared_path":
            return ["short.path" for _ in values]
        return values

    result = batch.column_data(0, leaf_materializer=materialize)
    assert result[0][0]["short"]["path"] == "shared_value"
    assert ("Nullable(Int64)", [13, None, 79], "native") in calls
    assert ("String", [b"shared%2Ekey.inner"], "json_shared_path") in calls
    assert any(storage == "json_shared" and isinstance(values[0], bytes) for _, values, storage in calls)


def test_materializer_validates_length_and_propagates_error():
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", "Array(Int64)", [[13, 79]])]))
    with pytest.raises(ValueError, match="wrong number"):
        batch.column_data(0, leaf_materializer=lambda *_: [])

    def materialize(*_):
        raise RuntimeError("materialization failed")

    with pytest.raises(RuntimeError, match="materialization failed"):
        batch.column_data(0, leaf_materializer=materialize)


@pytest.mark.parametrize(
    "type_name, values",
    [
        ("Tuple(Array(String), UInt64)", [(["materializer_marker"], 13), (["user_2"], 79)]),
        ("Array(Tuple(String, UInt64))", [[("materializer_marker", 13)], [("user_2", 79)]]),
        ("Map(String, Tuple(String, UInt64))", [{"key_1": ("materializer_marker", 13)}, {"key_2": ("user_2", 79)}]),
        ("Tuple(value String, count UInt64)", [("materializer_marker", 13), ("user_2", 79)]),
    ],
)
def test_materializer_gc_reentrancy(type_name, values):
    native = build_native_block([("v", type_name, values)])
    script = textwrap.dedent("""
        import gc
        import struct
        import sys
        import _ch_core

        batch = _ch_core.ColBatch.decode_native(sys.stdin.buffer.read())
        formats = {
            "int8": "b", "int16": "h", "int32": "i", "int64": "q",
            "uint8": "B", "uint16": "H", "uint32": "I", "uint64": "Q",
            "float32": "f", "float64": "d",
        }

        def materialize(name, values, storage):
            if storage == "native_buffer":
                kind, data, count = values
                result = [value[0] for value in struct.iter_unpack("=" + formats[kind], data)]
            else:
                result = [value.decode() if isinstance(value, bytes) else value for value in values]
            for value in gc.get_objects():
                if type(value) in (list, tuple):
                    copied = list(value)
                    if type(value) is list and value is not result and any(type(item) is str and item == "materializer_marker" for item in copied):
                        value.clear()
            return result

        result = batch.column_data(0, leaf_materializer=materialize)
        assert len(result) == 2
        print("completed")
    """)
    completed = subprocess.run([sys.executable, "-c", script], input=native, capture_output=True, timeout=30, check=False)
    assert completed.returncode == 0, completed.stderr.decode()
    assert completed.stdout == b"completed\n"


@pytest.mark.parametrize("type_name", ["Array(DateTime64(1))", "Array(Array(DateTime64(1)))"])
def test_empty_leaf_does_not_call_materializer(type_name):
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", type_name, [[], []])]))

    def materialize(*_):
        pytest.fail("empty leaves must not invoke the materializer")

    assert batch.column_data(0, leaf_materializer=materialize) == [[], []]


@pytest.mark.parametrize(
    "type_name, values, kind",
    [
        ("Int8", [-13, 79], "int8"),
        ("Int16", [-13, 79], "int16"),
        ("Int32", [-13, 79], "int32"),
        ("Int64", [-13, 79], "int64"),
        ("UInt8", [13, 79], "uint8"),
        ("UInt16", [13, 79], "uint16"),
        ("UInt32", [13, 79], "uint32"),
        ("UInt64", [13, 79], "uint64"),
        ("Float32", [1.5, 2.5], "float32"),
        ("Float64", [1.5, 2.5], "float64"),
        ("Date", [13, 79], "uint16"),
        ("Date32", [-13, 79], "int32"),
        ("DateTime", [13, 79], "uint32"),
        ("DateTime64(9)", [1704164645123456789, -1], "int64"),
        ("Time", [-13, 79], "int32"),
        ("Time64(9)", [-13, 79], "int64"),
        ("SimpleAggregateFunction(anyLast, Float64)", [1.5, 2.5], "float64"),
    ],
)
def test_native_buffer_is_owned_and_matches_physical_storage(type_name, values, kind):
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", f"Array({type_name})", [values, []])]))
    calls = []

    def materialize(name, payload, storage):
        assert storage == "native_buffer"
        assert name == type_name
        assert payload[0] == kind
        assert type(payload[1]) is bytes
        calls.append(payload)
        return _unpack_values(payload, storage)

    assert batch.column_data(0, leaf_materializer=materialize) == [values, []]
    del batch
    gc.collect()
    assert len(calls) == 1
    assert _unpack_values(calls[0], "native_buffer") == values


@pytest.mark.parametrize(
    "type_name, values",
    [
        ("Nullable(Int64)", [13, None, 79]),
        ("LowCardinality(Int64)", [13, 79, 13]),
        ("BFloat16", [1.5, 2.5]),
        ("Bool", [True, False]),
    ],
)
def test_other_native_leaves_keep_list_payload(type_name, values):
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", f"Array({type_name})", [values])]))

    def materialize(name, payload, storage):
        assert name == type_name
        assert storage == "native"
        assert type(payload) is list
        return payload

    assert batch.column_data(0, leaf_materializer=materialize) == [values]


def test_nested_json_retains_rows_during_callback():
    prefix = struct.pack("<Q", 2) + b"\x00"
    body = prefix + prefix + _encode_varint_string("row_marker") + struct.pack("<Q", 13) + bytes(16)
    native = build_native_block_from_bodies([("v", "JSON(parent JSON(marker String, value UInt64))", body)], 1)
    batch = _ch_core.ColBatch.decode_native(native)
    observed = []

    def materialize(_name, payload, storage):
        if storage == "native_buffer":
            for value in gc.get_objects():
                if (
                    type(value) is dict
                    and "parent" in value
                    and type(value["parent"]) is dict
                    and value["parent"].get("marker") == "row_marker"
                ):
                    observed.append(sys.getrefcount(value["parent"]))
            return _unpack_values(payload, storage)
        return [value.decode() if isinstance(value, bytes) else value for value in payload]

    assert batch.column_data(0, leaf_materializer=materialize) == [{"parent": {"marker": "row_marker", "value": 13}}]
    assert observed
    if not hasattr(sys, "_is_gil_enabled") or sys._is_gil_enabled():
        assert min(observed) >= 3


def test_empty_dynamic_shared_does_not_call_materializer():
    batch = _ch_core.ColBatch.decode_native(_shared_dynamic_block([None, None]))

    def materialize(*_):
        pytest.fail("empty shared leaves must not invoke the materializer")

    assert batch.column_data(0, leaf_materializer=materialize) == [None, None]


def test_dictionary_materializes_once_and_reuses_objects():
    values = [["user_1", "user_1", "user_2", "user_1"]]
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", "Array(LowCardinality(String))", values)]))
    calls = []

    def materialize(_name, payload, storage):
        assert storage == "native"
        calls.append(list(payload))
        return [object() for _ in payload]

    result = batch.column_data(0, leaf_materializer=materialize)[0]
    assert len(calls) == 1
    assert len(calls[0]) < len(values[0])
    assert result[0] is result[1] is result[3]
    assert result[0] is not result[2]


def test_nullable_dictionary_materializes_each_block():
    type_name = "Array(LowCardinality(Nullable(String)))"
    blocks = [
        [["user_1", None, "", "user_1"]],
        [[None, "user_2", "user_2", ""]],
    ]
    native = b"".join(build_native_block([("v", type_name, values)]) for values in blocks)
    batch = _ch_core.ColBatch.decode_native(native)
    calls = []

    def materialize(name, payload, storage):
        assert name == "LowCardinality(Nullable(String))"
        assert storage == "native"
        calls.append(list(payload))
        return [None if value is None else object() for value in payload]

    result = batch.column_data(0, leaf_materializer=materialize)
    assert batch.num_chunks == 2
    assert calls == [[None, "user_1", ""], [None, "user_2", ""]]
    assert result[0][1] is result[1][0] is None
    assert result[0][0] is result[0][3]
    assert result[1][1] is result[1][2]
    assert result[0][0] is not result[1][1]
    assert result[0][2] is not result[1][3]


def test_empty_json_shared_does_not_call_materializer():
    body = struct.pack("<Q", 2) + b"\x00" + bytes(16)
    block = build_native_block_from_bodies([("v", "JSON", body)], 2)
    batch = _ch_core.ColBatch.decode_native(block)

    def materialize(*_):
        pytest.fail("empty shared leaves must not invoke the materializer")

    assert batch.column_data(0, leaf_materializer=materialize) == [{}, {}]


@pytest.mark.parametrize("kind", ["list", "tuple", "sequence", "delegated_sequence", "custom_iteration", "numpy"])
def test_materializer_sequence_results(kind):
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", "Array(Int64)", [[13, 79]])]))

    class SequenceResult:
        def __len__(self):
            return 2

        def __getitem__(self, index):
            return [13, 79][index]

    class DelegatedSequence:
        def __len__(self):
            return 2

        def __iter__(self):
            return iter(SequenceResult())

    class CustomIteration(DelegatedSequence):
        def __getitem__(self, index):
            return [79, 13][index]

    def materialize(_name, payload, storage):
        values = _unpack_values(payload, storage)
        if kind == "list":
            return values
        if kind == "tuple":
            return tuple(values)
        if kind == "sequence":
            return SequenceResult()
        if kind == "delegated_sequence":
            return DelegatedSequence()
        if kind == "custom_iteration":
            return CustomIteration()
        return pytest.importorskip("numpy").array(values, dtype="int64")

    assert batch.column_data(0, leaf_materializer=materialize) == [[13, 79]]


def test_short_tuple_policy_result_raises():
    batch = _ch_core.ColBatch.decode_native(build_native_block([("v", "Tuple(Int64, String)", [(13, "user_1"), (79, "user_2")])]))

    class ShortResult:
        def __len__(self):
            return 2

        def __iter__(self):
            return iter([13])

    def materialize(name, values, _storage):
        return ShortResult() if name == "Int64" else values

    with pytest.raises(ValueError, match="wrong number"):
        batch.column_data(0, leaf_materializer=materialize)
