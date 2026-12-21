import asyncio
import math
import random
import re
from collections.abc import Coroutine, Sequence
from datetime import timezone, tzinfo
from pathlib import Path
from typing import Any, TypeVar

from clickhouse_connect.driverc.buffer import ResponseBuffer

from clickhouse_connect.datatypes.base import ClickHouseType
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver import options
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.transform import NativeTransform
from clickhouse_connect.tools.datagen import RandomValueDef, random_ascii_str, random_col_data

PROJECT_ROOT_DIR = Path(__file__).parent.parent
TCP_UINT8_BLOCK = b"\x01\x00\x02\xff\xff\xff\xff\x00\x01\x02\x01n\x05UInt8\x00\x0d\x4f"


class InsertAbort(BaseException):
    pass


def failing_insert_context(error: BaseException) -> InsertContext:
    rows = [(13,), (79,), (13,)]

    class FailingRows:
        def __len__(self):
            return len(rows)

        def __getitem__(self, index):
            if isinstance(index, slice):
                return [self[i] for i in range(*index.indices(len(self)))]
            if index == 2:
                raise error
            return rows[index]

    return InsertContext("target", ["n"], [get_from_name("UInt8")], data=FailingRows(), block_size=2)


def exact_cells(value):
    np, pd = options.np, options.pd
    if isinstance(value, dict):
        return type(value), tuple((exact_cells(key), exact_cells(item)) for key, item in value.items())
    if isinstance(value, (list, tuple, np.ndarray)):
        return type(value), tuple(exact_cells(item) for item in value)
    if value is pd.NA or value is pd.NaT:
        return type(value)
    if isinstance(value, (np.datetime64, np.timedelta64)):
        return type(value), str(value.dtype), int(value.astype("int64"))
    if isinstance(value, pd.Timestamp):
        return type(value), value.unit, value.value, str(value.tz)
    if isinstance(value, (float, np.floating)) and np.isnan(value):
        return type(value), "nan"
    return type(value), value


# The in-band exception block a streaming ClickHouse server writes into an HTTP response body when a
# query fails mid-stream. The exact byte layout is authoritative: captured from a real server
# (v26.5.1.882). Note that `__exception__` is separated from the tag by CRLF on both the opening and
# closing markers (`__exception__\r\n<tag>` ... `<tag>\r\n__exception__`), not directly adjacent.
TAGGED_EXCEPTION_TAG = "PU1FNUFH98"
TAGGED_EXCEPTION_BODY = (
    b"bodybodybodybody\r\n__exception__\r\nPU1FNUFH98\r\nBig bam occurred right while reading the data\n45 PU1FNUFH98\r\n__exception__\r\n"
)

LOW_CARD_PERC = 0.4
NULLABLE_PERC = 0.2
TUPLE_MAX = 5
FIXED_STR_RANGE = 256
ENUM_VALUES = 5
NESTED_DEPTH = 2

random.seed()
weighted_types = (
    ("Int8", 1),
    ("UInt8", 1),
    ("Int16", 1),
    ("UInt16", 1),
    ("Int32", 1),
    ("UInt32", 1),
    ("Int64", 1),
    ("UInt64", 2),
    ("Int128", 1),
    ("UInt128", 1),
    ("Int256", 1),
    ("UInt256", 1),
    ("String", 8),
    ("FixedString", 4),
    ("Float32", 2),
    ("Float64", 2),
    ("Enum8", 2),
    ("Decimal", 4),
    ("Enum16", 2),
    ("Bool", 1),
    ("UUID", 2),
    ("Date", 2),
    ("Date32", 1),
    ("DateTime", 4),
    ("DateTime64", 2),
    ("IPv4", 2),
    ("IPv6", 2),
    ("Array", 16),
    ("Tuple", 10),
    ("Map", 10),
    ("Nested", 4),
)
all_types, all_weights = tuple(zip(*weighted_types))
nested_types = ("Array", "Tuple", "Map", "Nested")
terminal_types = set(all_types) - set(nested_types)
total_weight = sum(all_weights)
all_weights = [x / total_weight for x in all_weights]
unsupported_types = set()
native_transform = NativeTransform()
T = TypeVar("T")


def _cancel_all_tasks(loop: asyncio.AbstractEventLoop) -> None:
    tasks = asyncio.all_tasks(loop)
    if not tasks:
        return
    for task in tasks:
        task.cancel()
    loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
    for task in tasks:
        if not task.cancelled() and task.exception() is not None:
            loop.call_exception_handler(
                {
                    "message": "unhandled exception during test loop shutdown",
                    "exception": task.exception(),
                    "task": task,
                }
            )


def run_in_new_loop(awaitable: Coroutine[Any, Any, T]) -> T:
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(awaitable)
    finally:
        try:
            _cancel_all_tasks(loop)
            try:
                loop.run_until_complete(loop.shutdown_asyncgens())
            finally:
                loop.run_until_complete(loop.shutdown_default_executor())
        finally:
            loop.close()


def random_type(depth: int = 0, low_card_perc: float = LOW_CARD_PERC, nullable_perc: float = NULLABLE_PERC, parent_type: str = None):
    base_type = random.choices(all_types, all_weights)[0]
    low_card_ok = True
    while (
        base_type in unsupported_types
        or (depth >= NESTED_DEPTH and base_type in nested_types)
        or parent_type == "Nested"
        and base_type in ("Int128", "Int256", "UInt256", "UInt126")
    ):
        base_type = random.choices(all_types, all_weights)[0]
    if base_type in terminal_types:
        if base_type == "FixedString":
            base_type = f"{base_type}({random.randint(1, FIXED_STR_RANGE)})"
        if base_type == "DateTime64":
            base_type = f"{base_type}({random.randint(0, 3) * 3})"
            low_card_ok = False
        if base_type == "Decimal":
            prec = int(random.random() * 76) + 1
            scale = int(random.random() * prec)
            base_type = f"Decimal({prec}, {scale})"
            low_card_ok = False
        if base_type.startswith("Enum"):
            sz = 8 if base_type == "Enum8" else 16
            keys = set()
            values = set()
            base_type += "("
            for _ in range(int(random.random() * ENUM_VALUES) + 1):
                while True:
                    key = random_ascii_str(8, 2)
                    key = re.sub(r"[\\\')(]", "_", key)
                    value = int(random.random() * 2**sz) - 2 ** (sz - 1)
                    if key not in keys and value not in values:
                        break
                keys.add(key)
                values.add(value)
                base_type += f"'{key}' = {value},"
            base_type = base_type[:-1] + ")"
            low_card_ok = False
        if "Int256" in base_type or "Int128" in base_type:
            low_card_ok = False
        if random.random() < nullable_perc:
            base_type = f"Nullable({base_type})"
        if low_card_ok and random.random() < low_card_perc:
            base_type = f"LowCardinality({base_type})"
        return get_from_name(base_type)
    return build_nested_type(base_type, depth)


def build_nested_type(base_type: str, depth: int):
    if base_type == "Array":
        element = random_type(depth + 1)
        return get_from_name(f"Array({element.name})")
    if base_type == "Tuple":
        elements = [random_type(depth + 1) for _ in range(random.randint(1, TUPLE_MAX))]
        return get_from_name(f"Tuple({', '.join(x.name for x in elements)})")
    if base_type == "Map":
        key = random_type(1000, nullable_perc=0)
        while key.python_type not in (str, int) or (key.python_type is int and key.low_card):
            key = random_type(1000, nullable_perc=0)
        value = random_type(depth + 1)
        while value.python_type not in (int, str, list):
            value = random_type(depth + 1)
        return get_from_name(f"Map({key.name}, {value.name})")
    if base_type == "Nested":
        elements = [random_type(depth + 1, parent_type="Nested") for _ in range(random.randint(1, TUPLE_MAX))]
        cols = [f"key_{ix} {element.name}" for ix, element in enumerate(elements)]
        return get_from_name(f"Nested({', '.join(cols)})")
    raise ValueError(f"Unrecognized nested type {base_type}")


def random_columns(cnt: int = 16, col_prefix: str = "col"):
    col_names = []
    col_types = []
    for x in range(cnt):
        col_type = random_type()
        col_types.append(col_type)
        short_name = col_type.name.lower()
        ix = short_name.find("enum")
        if ix > -1:
            short_name = short_name[: ix + 5]
        short_name = re.sub(r"(,|\s+|\(+|\)+)", "_", short_name)
        short_name = re.sub(r"_+", "_", short_name)
        short_name = short_name.replace("nullable", "n").replace("lowcardinality", "lc")
        col_names.append(f"{col_prefix}{x}_{short_name[:24]}")
        x += 1
    return tuple(col_names), tuple(col_types)


def random_data(col_types: Sequence[ClickHouseType], num_rows: int = 1, server_tz: tzinfo = timezone.utc):
    col_def = RandomValueDef(server_tz)
    data = [tuple(random_col_data(col_type, num_rows, col_def)) for col_type in col_types]
    all_cols = [list(range(num_rows))]
    all_cols.extend(data)
    return list(zip(*all_cols))


def to_bytes(hex_str: str):
    return memoryview(bytes.fromhex(hex_str))


def to_hex(b: bytes):
    lines = [(b[ix : ix + 16].hex(" ", -2)) for ix in range(0, len(b), 16)]
    return "\n".join(lines)


def native_insert_block(data, column_names, column_types):
    context = InsertContext("table", column_names, column_types, data)
    context.current_block = 1
    output = bytearray()
    for chunk in native_transform.build_insert(context):
        output.extend(chunk)
    return output


def list_equal(a: Sequence, b: Sequence) -> bool:
    for x, y in zip(a, b):
        if x is y:
            continue
        if isinstance(x, (list, tuple)):
            if list_equal(x, y):
                continue
            return False
        if x == y:
            continue
        if isinstance(x, float):
            if math.isnan(x) and math.isnan(y):
                continue
            if math.isclose(x, y):
                continue
        return False
    return True


def random_query(row_count: int = 10000, col_count: int = 10, date32: bool = True):
    columns = []
    max_cols = random.randint(1, col_count)
    while len(columns) < max_cols:
        col_type = random_type(NESTED_DEPTH, low_card_perc=0, nullable_perc=0).name
        if "Enum" in col_type or "IP" in col_type or (not date32 and "Date32" in col_type):
            continue
        columns.append(f"col_{chr(len(columns) + 97)} {col_type}")
    columns = ", ".join(columns)
    return f"SELECT * FROM generateRandom('{columns}') LIMIT {row_count}"


def bytes_source(data: str | bytes, chunk_size: int = 256, cls: type = ResponseBuffer):
    if isinstance(data, str):
        data = bytes.fromhex(data)

    def gen():
        end = 0
        for _ in range(len(data) // chunk_size):
            yield data[end : end + chunk_size]
            end += chunk_size
        if end < len(data):
            yield data[end:]

    class TestSource:
        def __init__(self):
            self.gen = gen()

        def close(self, ex: Exception = None):
            pass

    return cls(TestSource())
