import os
import time as time_module
import zoneinfo
from collections.abc import Callable
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from ipaddress import IPv4Address, IPv6Address
from uuid import UUID, uuid4

import pytest

from clickhouse_connect import common
from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.binding import finalize_query
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import DatabaseError, DataError
from tests.helpers import InsertAbort
from tests.integration_tests.conftest import TestConfig

HAS_TZSET = hasattr(time_module, "tzset")


@pytest.fixture
def naive_datetime_server_environment(monkeypatch):
    original_insert_setting = common.get_setting("naive_datetime_insert")
    original_binding_setting = common.get_setting("naive_datetime_binding")
    original_tz = os.environ.get("TZ")
    try:
        monkeypatch.setenv("TZ", "America/New_York")
        time_module.tzset()
        common.set_setting("naive_datetime_insert", "server")
        common.set_setting("naive_datetime_binding", "wall")
        yield
    finally:
        common.set_setting("naive_datetime_insert", original_insert_setting)
        common.set_setting("naive_datetime_binding", original_binding_setting)
        if original_tz is None:
            monkeypatch.delenv("TZ", raising=False)
        else:
            monkeypatch.setenv("TZ", original_tz)
        time_module.tzset()


def test_insert(param_client: Client, call, test_table_engine: str):
    call(param_client.command, "DROP TABLE IF EXISTS test_system_insert")
    call(param_client.command, f"CREATE TABLE test_system_insert AS system.tables Engine {test_table_engine} ORDER BY name")
    tables_result = call(param_client.query, "SELECT * from system.tables")
    call(param_client.insert, table="test_system_insert", column_names="*", data=tables_result.result_set)
    copy_result = call(param_client.command, "SELECT count() from test_system_insert")
    assert tables_result.row_count == copy_result
    call(param_client.command, "DROP TABLE IF EXISTS test_system_insert")


@pytest.mark.local_only
def test_insert_described_named_tuples(param_client, call, table_context):
    table = "test_insert_described_named_tuples"
    map_type = "Map(String, Tuple(a UInt8))"
    tuple_type = "Tuple(a Tuple(b UInt8, c String), d UInt8)"
    row = (13, {"key": {"a": 79}}, {"a": {"b": 13, "c": "value"}, "d": 79})
    with table_context(table, ["key UInt8", f"m {map_type}", f"t {tuple_type}"]):
        context = call(param_client.create_insert_context, table, data=[row])
        assert [column_type.name for column_type in context.column_types] == [
            get_from_name(name).name for name in ("UInt8", map_type, tuple_type)
        ]
        call(param_client.data_insert, context)
        assert call(param_client.query, f"SELECT * FROM {table}").result_rows == [row]


@pytest.mark.local_only
@pytest.mark.parametrize("native_codec", ["python", "rust"])
def test_insert_serialization_error_after_async_insert_ack(client_factory, call, table_context, native_codec):
    if native_codec == "rust":
        pytest.importorskip("_ch_core")
    client = client_factory(compress=False, native_codec=native_codec)

    table = f"test_insert_serialization_error_{uuid4().hex}"
    with table_context(table, ["k UInt32", "v UInt8"], order_by="k"):
        context = call(
            client.create_insert_context,
            table,
            data=[(0, 13), (9, 256)],
            settings={"async_insert": 1, "wait_for_async_insert": 0},
        )
        context.block_row_count = 1
        with pytest.raises(DataError):
            call(client.data_insert, context)
        assert context.insert_exception is None


@pytest.mark.local_only
@pytest.mark.parametrize("native_codec", ["python", "rust"])
def test_insert_data_base_exception_stores_nothing(client_factory, call, table_context, native_codec):
    if native_codec == "rust":
        pytest.importorskip("_ch_core")
    client = client_factory(native_codec=native_codec, autogenerate_session_id=False)
    error = InsertAbort()

    class AbortingRows:
        def __len__(self):
            return 3

        def __getitem__(self, index):
            if isinstance(index, slice):
                return [self[i] for i in range(*index.indices(len(self)))]
            if index == 2:
                raise error
            return (index,)

    table = f"test_insert_base_exception_{uuid4().hex}"
    with table_context(table, ["n UInt8"]):
        context = call(client.create_insert_context, table, data=AbortingRows())
        context.block_row_count = 1
        with pytest.raises(InsertAbort) as exc:
            call(client.data_insert, context)
        assert exc.value is error
        assert call(client.command, f"SELECT count() FROM {table}") == 0
        call(client.insert, table, [(13,)])
        assert call(client.command, f"SELECT count() FROM {table}") == 1


@pytest.mark.skipif(not HAS_TZSET, reason="time.tzset is required")
def test_naive_datetime_server_insert_matches_wall_bind(
    param_client: Client,
    call,
    table_context: Callable,
    naive_datetime_server_environment,
):
    columns = [
        "key UInt8",
        "dt DateTime",
        "dt64 DateTime64(6)",
        "dt_tz DateTime('America/Chicago')",
        "dt64_tz DateTime64(6, 'America/Chicago')",
        "nullable_dt Nullable(DateTime)",
        "dt_array Array(DateTime)",
        "dt_tuple Tuple(DateTime, String)",
        "dt_tuple_array Array(Tuple(DateTime64(6), String))",
    ]
    with table_context("test_naive_datetime_server_insert", columns):
        value = datetime(2025, 7, 15, 12, 34, 56, 250306)
        data = [[13, value, value, value, value, value, [value], (value, "user_1"), [(value, "user_2")]]]
        call(param_client.insert, "test_naive_datetime_server_insert", data)
        result = call(
            param_client.query,
            "SELECT count() FROM test_naive_datetime_server_insert "
            "WHERE dt = {dt:DateTime} "
            "AND dt64 = {dt64:DateTime64(6)} "
            "AND dt_tz = {dt_tz:DateTime('America/Chicago')} "
            "AND dt64_tz = {dt64_tz:DateTime64(6, 'America/Chicago')} "
            "AND nullable_dt = {nullable_dt:Nullable(DateTime)} "
            "AND dt_array = {dt_array:Array(DateTime)} "
            "AND dt_tuple = {dt_tuple:Tuple(DateTime, String)} "
            "AND dt_tuple_array = {dt_tuple_array:Array(Tuple(DateTime64(6), String))}",
            parameters={
                "dt": value,
                "dt64": value,
                "dt_tz": value,
                "dt64_tz": value,
                "nullable_dt": value,
                "dt_array": [value],
                "dt_tuple": (value, "user_1"),
                "dt_tuple_array": [(value, "user_2")],
            },
        )
        assert result.first_item["count()"] == 1


def test_insert_context_uses_client_server_timezone(param_client: Client, call):
    original_server_tz = param_client.server_tz
    server_tz = zoneinfo.ZoneInfo("America/Chicago")
    try:
        param_client.server_tz = server_tz
        context = call(
            param_client.create_insert_context,
            "unused_table",
            column_names=["value"],
            column_type_names=["DateTime"],
        )

        assert context.server_tz == server_tz
    finally:
        param_client.server_tz = original_server_tz


@pytest.mark.parametrize("type_name", ["Date", "Date32"])
@pytest.mark.parametrize("reverse", [False, True])
def test_insert_date_calendar_values(param_client, call, table_context, type_name, reverse):
    columns = [
        "id UInt8",
        f"d {type_name}",
        f"n Nullable({type_name})",
        f"a Array({type_name})",
        f"t Tuple({type_name})",
        f"at Array(Tuple(Nullable({type_name})))",
        f"lc LowCardinality({type_name})",
        f"lcn LowCardinality(Nullable({type_name}))",
        f"alc Array(LowCardinality(Nullable({type_name})))",
    ]
    values = [
        datetime(2024, 1, 1, 0, 30, tzinfo=timezone(timedelta(hours=14))),
        datetime(2023, 12, 31, 10, 30, tzinfo=timezone.utc),
        datetime(2023, 12, 31, 23, 30, tzinfo=timezone(timedelta(hours=-12))),
        datetime(2024, 2, 29, 23, 59, 59, 999999),
        date(2024, 3, 21),
    ]
    expected = [date(2024, 1, 1), date(2023, 12, 31), date(2023, 12, 31), date(2024, 2, 29), date(2024, 3, 21)]
    if type_name == "Date32":
        values.append(datetime(1969, 12, 31, 23, 30, tzinfo=timezone(timedelta(hours=-12))))
        expected.append(date(1969, 12, 31))
    if reverse:
        values.reverse()
        expected.reverse()
    rows = [
        [i, value, None if i == 0 else value, [value], (value,), [(None,), (value,)], value, value, [None, value]]
        for i, value in enumerate(values)
    ]
    expected_rows = [
        (i, value, None if i == 0 else value, [value], (value,), [(None,), (value,)], value, value, [None, value])
        for i, value in enumerate(expected)
    ]

    with table_context("test_date_calendar_values", columns):
        call(param_client.insert, "test_date_calendar_values", rows)
        result = call(param_client.query, "SELECT * FROM test_date_calendar_values ORDER BY id")
        assert result.result_rows == expected_rows


def test_insert_date32_extended_range(param_client, call, table_context):
    if not param_client.min_version("26.8.1.2041"):
        pytest.skip("Extended Date32 range requires ClickHouse 26.8.1.2041+")

    dates = [date(2400, 2, 29), date.min, date(1500, 2, 28), date.max, date(1600, 2, 29)]
    days = [value.toordinal() - date(1970, 1, 1).toordinal() for value in dates]
    query = f"SELECT toDate32(toInt32(days)) AS d, toNullable(d) FROM (SELECT arrayJoin({days}) AS days)"
    integer_rows = call(param_client.query, query, query_formats={"Date32": "int"}).result_rows
    expected_days = [(value, value) for value in days]
    assert integer_rows == expected_days
    assert call(param_client.query, query).result_rows == [(value, value) for value in dates]

    rows = [(value, None if i == 0 else value) for i, value in enumerate(dates)]
    with table_context("test_date32_extended_range", ["d Date32", "n Nullable(Date32)"]):
        call(param_client.insert, "test_date32_extended_range", rows)
        result = call(param_client.query, "SELECT * FROM test_date32_extended_range ORDER BY d")
        assert result.result_rows == sorted(rows)


def test_query_date32_year_zero(param_client, call, test_config: TestConfig):
    if not param_client.min_version("26.8.1.2041"):
        pytest.skip("Date32 year zero requires ClickHouse 26.8.1.2041+")

    query = "SELECT toDate32(toInt32(-719528))"
    integer_rows = call(param_client.query, query, query_formats={"Date32": "int"}).result_rows
    assert integer_rows == [(-719528,)]
    expected = DataError if test_config.native_codec != "python" else ValueError
    with pytest.raises(expected):
        call(param_client.query, query)


def test_decimal_conv(param_client: Client, call, table_context: Callable):
    with table_context("test_num_conv", ["col1 UInt64", "col2 Int32", "f1 Float64"]):
        data = [[Decimal(5), Decimal(-182), Decimal(55.2)], [Decimal(57238478234), Decimal(77), Decimal(-29.5773)]]
        call(param_client.insert, "test_num_conv", data)
        result = call(param_client.query, "SELECT * FROM test_num_conv").result_set
        assert result == [(5, -182, 55.2), (57238478234, 77, -29.5773)]


def test_float_decimal_conv(param_client: Client, call, table_context: Callable):
    with table_context("test_float_to_dec_conv", ["col1 Decimal32(6)", "col2 Decimal32(6)", "col3 Decimal128(6)", "col4 Decimal128(6)"]):
        data = [[0.492917, 0.49291700, 0.492917, 0.49291700]]
        call(param_client.insert, "test_float_to_dec_conv", data)
        result = call(param_client.query, "SELECT * FROM test_float_to_dec_conv").result_set
        assert result == [(Decimal("0.492917"), Decimal("0.492917"), Decimal("0.492917"), Decimal("0.492917"))]


def test_rust_codec_insert(client_factory, call, table_context: Callable):
    pytest.importorskip("_ch_core")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    columns = [
        "id UInt32",
        "b Bool",
        "i Int32",
        "u UInt64",
        "f Float64",
        "s String",
        "fs FixedString(4)",
        "n Nullable(Int32)",
        "d Date",
        "dt DateTime",
        "ts DateTime64(3)",
        "e Enum8('red' = 1, 'green' = 2)",
        "dec Decimal(18, 4)",
        "uuid_col UUID",
        "ip4 IPv4",
        "ip6 IPv6",
        "lc LowCardinality(String)",
        "lcn LowCardinality(Nullable(String))",
    ]
    data = [
        [
            1,
            True,
            -13,
            79,
            1.25,
            "user_1",
            "abcd",
            13,
            date(2024, 1, 15),
            1705322096,
            1705322096789,
            "red",
            Decimal("123.4567"),
            UUID("00112233-4455-6677-8899-aabbccddeeff"),
            "192.0.2.1",
            IPv6Address("2001:db8::1"),
            "x",
            "nx",
        ],
        [
            2,
            False,
            -79,
            500,
            -2.5,
            "user_2",
            "xy",
            None,
            19738,
            1705322097,
            1705322097790,
            2,
            "-1.5",
            "11111111-2222-3333-4444-555555555555",
            IPv4Address("198.51.100.7"),
            "2001:db8::2",
            "x",
            None,
        ],
    ]
    expected = [
        (
            1,
            True,
            -13,
            79,
            1.25,
            "user_1",
            b"abcd",
            13,
            19737,
            1705322096,
            1705322096789,
            "red",
            Decimal("123.4567"),
            UUID("00112233-4455-6677-8899-aabbccddeeff"),
            IPv4Address("192.0.2.1"),
            IPv6Address("2001:db8::1"),
            "x",
            "nx",
        ),
        (
            2,
            False,
            -79,
            500,
            -2.5,
            "user_2",
            b"xy\x00\x00",
            None,
            19738,
            1705322097,
            1705322097790,
            "green",
            Decimal("-1.5000"),
            UUID("11111111-2222-3333-4444-555555555555"),
            IPv4Address("198.51.100.7"),
            IPv6Address("2001:db8::2"),
            "x",
            None,
        ),
    ]

    with table_context("test_rust_native_insert", columns):
        call(
            rust_client.insert,
            "test_rust_native_insert",
            data,
        )
        result = call(
            python_client.query,
            "SELECT * FROM test_rust_native_insert ORDER BY id",
            query_formats={"Date": "int", "DateTime": "int", "DateTime64": "int"},
        ).result_rows
        assert result == expected


def test_rust_codec_time_insert(client_factory, call, test_config, test_table_engine: str):
    pytest.importorskip("_ch_core")
    if test_config.cloud:
        pytest.skip("Time/Time64 settings are locked in ClickHouse Cloud")

    version_client = client_factory(native_codec="python")
    if not version_client.min_version("25.6"):
        pytest.skip("Time and Time64 require ClickHouse 25.6+")

    settings = {"enable_time_time64_type": 1}
    rust_client = client_factory(native_codec="rust_strict", settings=settings)
    python_client = client_factory(native_codec="python", settings=settings)

    table = "test_rust_native_time_insert"
    columns = (
        "id UInt32, t Time, nt Nullable(Time), t64 Time64(6), "
        "nt64 Nullable(Time64(6)), a Array(Time64(6)), "
        "pair Tuple(Time, Nullable(Time64(6)))"
    )
    rows = [
        [
            13,
            timedelta(seconds=-5),
            None,
            timedelta(seconds=-5, microseconds=-500_000),
            None,
            [timedelta(microseconds=1), timedelta(hours=1, minutes=2, seconds=3, microseconds=123_456)],
            (timedelta(seconds=-13), None),
        ],
        [
            79,
            time(1, 2, 3),
            "030:00:00",
            time(1, 2, 3, 123_456),
            "002:00:00.000079",
            ["-000:00:05.500000", 79],
            (79, 79),
        ],
    ]
    expected = [
        (
            13,
            timedelta(seconds=-5),
            None,
            timedelta(seconds=-5, microseconds=-500_000),
            None,
            [timedelta(microseconds=1), timedelta(hours=1, minutes=2, seconds=3, microseconds=123_456)],
            (timedelta(seconds=-13), None),
        ),
        (
            79,
            timedelta(hours=1, minutes=2, seconds=3),
            timedelta(hours=30),
            timedelta(hours=1, minutes=2, seconds=3, microseconds=123_456),
            timedelta(hours=2, microseconds=79),
            [timedelta(seconds=-5, microseconds=-500_000), timedelta(microseconds=79)],
            (timedelta(seconds=79), timedelta(microseconds=79)),
        ),
    ]

    call(rust_client.command, f"DROP TABLE IF EXISTS {table}")
    try:
        call(rust_client.command, f"CREATE TABLE {table} ({columns}) ENGINE {test_table_engine} ORDER BY id")
        call(rust_client.insert, table, rows)
        result = call(python_client.query, f"SELECT * FROM {table} ORDER BY id").result_rows
        assert result == expected

        parity_rows = [
            [13, timedelta(microseconds=-1), timedelta(seconds=-5, microseconds=-500_000)],
            [79, timedelta(seconds=79), timedelta(microseconds=-1)],
        ]
        parity_expected = [
            (13, timedelta(0), timedelta(seconds=-5, microseconds=-500_000)),
            (79, timedelta(seconds=79), timedelta(microseconds=-1)),
        ]
        results = []
        for insert_client in (rust_client, python_client):
            call(rust_client.command, f"TRUNCATE TABLE {table}")
            call(insert_client.insert, table, parity_rows, column_names=["id", "t", "t64"])
            results.append(call(python_client.query, f"SELECT id, t, t64 FROM {table} ORDER BY id").result_rows)
        assert results == [parity_expected, parity_expected]

        np = pytest.importorskip("numpy")
        numpy_columns = [
            np.array([13, 79], dtype="uint32"),
            np.array([13, "NaT"], dtype="timedelta64[s]"),
            np.array([1, "NaT"], dtype="timedelta64[us]"),
        ]
        numpy_expected = [(13, timedelta(seconds=13), timedelta(microseconds=1)), (79, None, None)]
        results = []
        for insert_client in (rust_client, python_client):
            call(rust_client.command, f"TRUNCATE TABLE {table}")
            call(
                insert_client.insert,
                table,
                numpy_columns,
                column_names=["id", "nt", "nt64"],
                column_oriented=True,
            )
            results.append(call(python_client.query, f"SELECT id, nt, nt64 FROM {table} ORDER BY id").result_rows)
        assert results == [numpy_expected, numpy_expected]

        pd = pytest.importorskip("pandas")
        frame = pd.DataFrame(
            {
                "id": [13, 79],
                "t": [timedelta(seconds=5), timedelta(hours=1)],
                "t64": [
                    timedelta(seconds=1, microseconds=79),
                    timedelta(seconds=-5, microseconds=-500_000),
                ],
                "nt": pd.to_timedelta(["13s", None]),
                "nt64": pd.to_timedelta([None, "0.000079s"]),
            }
        )
        frame_expected = [
            (13, timedelta(seconds=5), timedelta(seconds=1, microseconds=79), timedelta(seconds=13), None),
            (79, timedelta(hours=1), timedelta(seconds=-5, microseconds=-500_000), None, timedelta(microseconds=79)),
        ]
        results = []
        for insert_client in (rust_client, python_client):
            call(rust_client.command, f"TRUNCATE TABLE {table}")
            call(insert_client.insert_df, table, frame)
            results.append(call(python_client.query, f"SELECT id, t, t64, nt, nt64 FROM {table} ORDER BY id").result_rows)
        assert results == [frame_expected, frame_expected]
    finally:
        call(rust_client.command, f"DROP TABLE IF EXISTS {table}")


def test_rust_codec_insert_dataframe(client_factory, call, table_context: Callable):
    pytest.importorskip("_ch_core")
    pd = pytest.importorskip("pandas")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    data = pd.DataFrame(
        {
            "id": [13, 79],
            "name": ["user_1", "user_2"],
            "score": [Decimal("12.30"), Decimal("45.60")],
        }
    )

    with table_context("test_rust_native_insert_df", ["id Int32", "name String", "score Decimal(9, 2)"]):
        call(
            rust_client.insert_df,
            "test_rust_native_insert_df",
            data,
        )
        result = call(python_client.query, "SELECT * FROM test_rust_native_insert_df ORDER BY id").result_rows
        assert result == [(13, "user_1", Decimal("12.30")), (79, "user_2", Decimal("45.60"))]


def test_rust_codec_insert_numpy(client_factory, call, table_context: Callable):
    pytest.importorskip("_ch_core")
    np = pytest.importorskip("numpy")
    rust_client = client_factory(native_codec="rust_strict")
    python_client = client_factory(native_codec="python")

    data = np.array([(13, 1.25), (79, 2.5)], dtype=[("id", "<i4"), ("value", "<f8")])

    with table_context("test_rust_native_insert_numpy", ["id Int32", "value Float64"]):
        call(
            rust_client.insert,
            "test_rust_native_insert_numpy",
            data,
            column_names=["id", "value"],
        )
        result = call(python_client.query, "SELECT * FROM test_rust_native_insert_numpy ORDER BY id").result_rows
        assert result == [(13, 1.25), (79, 2.5)]


def test_bad_data_insert(param_client: Client, call, table_context: Callable, test_config: TestConfig, request):
    with table_context("test_bad_insert", ["key Int32", "float_col Float64"]):
        data = [[1, 3.22], [2, "nope"]]
        if test_config.native_codec != "python":
            request.node.add_marker(
                pytest.mark.xfail(strict=True, raises=AssertionError, reason="Rust uses a different Float64 error message")
            )
        with pytest.raises(DataError, match="array"):
            call(param_client.insert, "test_bad_insert", data)


def test_bad_strings(param_client: Client, call, table_context: Callable, test_config: TestConfig, request):
    with table_context("test_bad_strings", "key Int32, fs FixedString(6), nsf Nullable(FixedString(4))"):
        with pytest.raises(DataError) as binary_error:
            call(param_client.insert, "test_bad_strings", [[1, b"\x0535", None]])
        with pytest.raises(DataError) as text_error:
            call(param_client.insert, "test_bad_strings", [[1, b"\x0535abc", "😀🙃"]])
        assert "encoded" in str(text_error.value)
        if test_config.native_codec != "python":
            request.node.add_marker(
                pytest.mark.xfail(
                    strict=True, raises=AssertionError, reason="Rust uses a different FixedString binary length error message"
                )
            )
        assert "match" in str(binary_error.value)


def test_fixed_string_empty_bytes(param_client: Client, call, table_context: Callable, test_config: TestConfig, request):
    with table_context(
        "test_fs_empty_bytes",
        "key Int32, fs FixedString(6), nfs Nullable(FixedString(6)), afs Array(FixedString(6))",
    ):
        empty = b"\x00" * 6
        data = [
            [79, b"needle", b"abcdef", [b"needle", b""]],
            [13, b"", b"", [b"", b"abcdef"]],
        ]
        if test_config.native_codec != "python":
            request.node.add_marker(pytest.mark.xfail(strict=True, raises=DataError, reason="Rust rejects empty bytes for FixedString"))
        call(param_client.insert, "test_fs_empty_bytes", data)
        result = call(param_client.query, "SELECT key, fs, nfs, afs FROM test_fs_empty_bytes ORDER BY key").result_set
        assert result == [
            (13, empty, empty, [empty, b"abcdef"]),
            (79, b"needle", b"abcdef", [b"needle", empty]),
        ]
        with pytest.raises(DataError, match="does not match column size"):
            call(param_client.insert, "test_fs_empty_bytes", [[102, b"abc", None, []]])
        # None into a non-nullable FixedString fails with TypeError from len(None).
        # Current behavior, not a promised contract.
        with pytest.raises(TypeError):
            call(param_client.insert, "test_fs_empty_bytes", [[102, None, b"abcdef", []]])

    with table_context("test_lc_fs_empty_bytes", "key Int32, lc LowCardinality(FixedString(6))"):
        call(param_client.insert, "test_lc_fs_empty_bytes", [[79, b"needle"], [13, b""]])
        result = call(param_client.query, "SELECT key, lc FROM test_lc_fs_empty_bytes ORDER BY key").result_set
        assert result == [(13, b"\x00" * 6), (79, b"needle")]


def test_low_card_dictionary_size(param_client: Client, call, table_context: Callable):
    with table_context("test_low_card_dict", "key Int32, lc LowCardinality(String)", settings={"index_granularity": 65536}):
        data = [[x, str(x)] for x in range(30000)]
        call(param_client.insert, "test_low_card_dict", data)
        assert 30000 == call(param_client.command, "SELECT count() FROM test_low_card_dict")


def test_column_names_spaces(param_client: Client, call, table_context: Callable):
    with table_context("test_column_spaces", columns=["key 1", "value 1"], column_types=["Int32", "String"]):
        data = [[1, "str 1"], [2, "str 2"]]
        call(param_client.insert, "test_column_spaces", data)
        result = call(param_client.query, "SELECT * FROM test_column_spaces").result_rows
        assert result[0][0] == 1
        assert result[1][1] == "str 2"


def test_numeric_conversion(param_client: Client, call, table_context: Callable, test_config: TestConfig, request):
    with table_context("test_numeric_convert", columns=["key Int32", "n_int Nullable(UInt64)", "n_flt Nullable(Float64)"]):
        data = [[1, None, None], [2, "2", "5.32"]]
        if test_config.native_codec != "python":
            request.node.add_marker(
                pytest.mark.xfail(strict=True, raises=DataError, reason="Rust rejects numeric strings for numeric columns")
            )
        call(param_client.insert, "test_numeric_convert", data)
        result = call(param_client.query, "SELECT * FROM test_numeric_convert").result_rows
        assert result[1][1] == 2
        assert result[1][2] == float("5.32")
        call(param_client.command, "TRUNCATE TABLE test_numeric_convert")
        data = [[0, "55", "532.48"], [1, None, None], [2, "2", "5.32"]]
        call(param_client.insert, "test_numeric_convert", data)
        result = call(param_client.query, "SELECT * FROM test_numeric_convert").result_rows
        assert result[0][1] == 55
        assert result[0][2] == 532.48
        assert result[1][1] is None
        assert result[2][1] == 2
        assert result[2][2] == 5.32


@pytest.mark.parametrize(
    "type_name, values, expected",
    [
        ("Int32", [13.75, 79.25], [13, 79]),
        ("Nullable(Int32)", [13.75, None, 79.25], [13, None, 79]),
        ("LowCardinality(Nullable(Int64))", [79.25, None, 79.25], [79, None, 79]),
        ("Array(Nullable(Int16))", [[13.75, None], [], [79.25]], [[13, None], [], [79]]),
        ("Tuple(Nullable(Int32), String)", [(None, "user_1"), (13.75, "user_2")], [(None, "user_1"), (13, "user_2")]),
        ("Array(Tuple(Nullable(Int32), String))", [[(None, "user_1"), (79.25, "user_2")]], [[(None, "user_1"), (79, "user_2")]]),
    ],
)
def test_insert_finite_float_into_int(client_factory, call, client_mode, test_table_engine, type_name, values, expected):
    client = client_factory(native_codec="python", settings={"allow_suspicious_low_cardinality_types": 1})
    table = f"test_int_finite_{client_mode}_{uuid4().hex}"
    try:
        call(client.command, f"CREATE TABLE {table} (id UInt8, v {type_name}) ENGINE {test_table_engine} ORDER BY id")
        call(client.insert, table, [list(range(len(values))), values], column_names=["id", "v"], column_oriented=True)
        result = call(client.query, f"SELECT v FROM {table} ORDER BY id").result_rows
        assert result == [(value,) for value in expected]
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.local_only
@pytest.mark.parametrize("value", ["nan", "inf", "-inf"])
@pytest.mark.parametrize(
    "type_name",
    [
        "Int32",
        "Nullable(Int32)",
        "Array(Int32)",
        "Array(Nullable(Int32))",
        "Tuple(Int32, String)",
        "Tuple(Nullable(Int32), String)",
        "Array(Tuple(Nullable(Int32), String))",
        "Map(String, Nullable(Int32))",
        "LowCardinality(Nullable(Int32))",
    ],
)
def test_insert_nonfinite_float_into_int_raises(client_factory, call, client_mode, type_name, value):
    client = client_factory(native_codec="python", settings={"allow_suspicious_low_cardinality_types": 1})
    value = float(value)
    if "Tuple(" in type_name:
        value = (value, "user_1")
    if type_name.startswith("Array("):
        value = [value]
    elif type_name.startswith("Map("):
        value = {"user_1": value}
    table = f"test_int_nonfinite_{client_mode}_{uuid4().hex}"
    try:
        call(client.command, f"CREATE TABLE {table} (v {type_name}) ENGINE Memory")
        with pytest.raises(DataError, match="is not finite"):
            call(client.insert, table, [[value]], column_names=["v"])
        assert call(client.command, f"SELECT count() FROM {table}") == 0
    finally:
        call(client.command, f"DROP TABLE IF EXISTS {table}")


@pytest.mark.parametrize("values", [[13.0, None], [None, 13.0], [13, None]])
def test_insert_nonnullable_integer_none_raises(param_client, call, table_context, values):
    with table_context("test_nonnullable_integer_none", ["v Int32"]):
        with pytest.raises(DataError):
            call(param_client.insert, "test_nonnullable_integer_none", [values], column_oriented=True)
        assert call(param_client.command, "SELECT count() FROM test_nonnullable_integer_none") == 0


def test_insert_table_name_with_unescaped_inner_backtick(param_client: Client, call, test_table_engine: str):
    # A table name wrapped in backticks but containing unescaped inner backticks must be re-escaped.
    raw_table = "`quote`insert`"
    quoted_table = "`\\`quote\\`insert\\``"
    call(param_client.command, f"DROP TABLE IF EXISTS {quoted_table}")
    try:
        call(param_client.command, f"CREATE TABLE {quoted_table} (id UInt32) ENGINE {test_table_engine} ORDER BY id")
        call(param_client.insert, raw_table, [[13]], column_names=["id"])
        assert call(param_client.command, f"SELECT count() FROM {quoted_table}") == 1
    finally:
        call(param_client.command, f"DROP TABLE IF EXISTS {quoted_table}")


@pytest.mark.parametrize("column_names", [["`x`", "y"], ['"x"', "y"], ["`x`", "`y`"]])
@pytest.mark.parametrize("shape", ["rows", "columns", "df"])
def test_insert_quoted_column_names_with_types_raise(param_client: Client, call, table_context, column_names, shape):
    # Insert column names are exact names. A quoted name does not match the plain column, so the server
    # must reject the insert instead of storing the column default.
    table = "test_quoted_column_names"
    types = ["UInt32", "String"]
    pd = pytest.importorskip("pandas") if shape == "df" else None
    with table_context(table, ["x UInt32", "y String"]):
        with pytest.raises(DatabaseError) as error:
            if pd:
                df = pd.DataFrame({"a": [13], "b": ["user_1"]})
                call(param_client.insert_df, table, df, column_names=column_names, column_type_names=types)
            else:
                data = [[13], ["user_1"]] if shape == "columns" else [[13, "user_1"]]
                call(
                    param_client.insert, table, data, column_names=column_names, column_type_names=types, column_oriented=shape == "columns"
                )
        assert error.value.code == 16
        assert call(param_client.command, f"SELECT count() FROM {table}") == 0


def test_insert_column_name_with_literal_backticks(param_client: Client, call, table_context):
    # DESCRIBE returns a name with literal backticks as is. The insert must quote it as one name.
    table = "test_literal_backtick_column"
    with table_context(table, ["`\\`x\\`` UInt32", "x UInt32"]):
        call(param_client.insert, table, [[13, 79]])
        call(param_client.insert, table, [[79, 13]], column_names=["`x`", "x"], column_type_names=["UInt32", "UInt32"])
        result = call(param_client.query, f"SELECT `\\`x\\``, x FROM {table} ORDER BY x")
        assert result.result_rows == [(79, 13), (13, 79)]


@pytest.mark.parametrize("query_id_source", ["insert", "client", "override"])
@pytest.mark.parametrize("autogenerate_query_id", [True, False])
def test_insert_query_id_is_not_shared_with_describe(
    param_client: Client,
    call,
    client_factory: Callable,
    table_context: Callable,
    test_config: TestConfig,
    query_id_source: str,
    autogenerate_query_id: bool,
):
    if test_config.cloud:
        pytest.skip("Skipping query_log test in cloud environment")
    table_name = f"test_insert_query_id_{uuid4().hex}"
    default_query_id = f"{table_name}_default"
    insert_query_id = default_query_id if query_id_source == "client" else f"{table_name}_insert"
    insert_client = client_factory(autogenerate_query_id=autogenerate_query_id)
    if query_id_source != "insert":
        call(insert_client.set_client_setting, "query_id", default_query_id)
    settings = {"log_comment": table_name, "log_queries": 1}
    if query_id_source != "client":
        settings["query_id"] = insert_query_id
    original_settings = settings.copy()

    with table_context(table_name, ["key UInt32"]):
        summary = call(insert_client.insert, table_name, [[79]], settings=settings)
        assert summary.query_id() == insert_query_id
        assert settings == original_settings
        assert call(param_client.query, f"SELECT key FROM {table_name}").result_rows == [(79,)]
        for _ in range(50):
            call(param_client.command, "SYSTEM FLUSH LOGS")
            # Older TCP servers reject bind names that match settings.
            rows = call(
                param_client.query,
                "SELECT query_kind, query_id FROM system.query_log "
                "WHERE log_comment = {test_log_comment:String} AND type = 'QueryFinish' "
                "AND query_kind IN ('Describe', 'Insert') ORDER BY query_kind",
                parameters={"test_log_comment": table_name},
            ).result_rows
            if len(rows) == 2:
                break
            time_module.sleep(0.1)

    assert len(rows) == 2, rows
    assert rows[0][0] == "Describe"
    assert rows[0][1] and rows[0][1] not in (default_query_id, insert_query_id)
    assert rows[1] == ("Insert", insert_query_id)


@pytest.mark.parametrize("enum_name, last_code", [("Enum8", 13), ("Enum16", 300)])
@pytest.mark.parametrize(
    "wrapper, wrap_value, leaf",
    [
        ("{}", lambda name: name, "e"),
        ("Nullable({})", lambda name: name, "e"),
        ("Array({})", lambda name: [name], "e[1]"),
        ("Tuple({}, String)", lambda name: (name, "user_1"), "e.1"),
        ("Array(Tuple({}, String))", lambda name: [(name, "user_1")], "e[1].1"),
    ],
)
def test_insert_enum_names_with_backslash_escapes(
    param_client: Client, call, table_context: Callable, enum_name, last_code, wrapper, wrap_value, leaf
):
    names = ["unknown", "c\\d", "end\\", "tab\there", "q'x", "t\tn\nr\rb\bf\fz\0", r"literal\n\b\f\0", "雪"]
    codes = [0, -1, 2, 3, 4, 5, 6, last_code]
    enum_type = (
        rf"{enum_name}('unknown' = 0, 'c\\d' = -1, 'end\\' = 2, 'tab\there' = 3, "
        rf"'q\'x' = 4, 't\tn\nr\rb\bf\fz\0' = 5, 'literal\\n\\b\\f\\0' = 6, '雪' = {last_code})"
    )
    values = [wrap_value(name) for name in names]
    if wrapper == "Nullable({})":
        values.append(None)
    elif wrapper.startswith("Array"):
        values.append([])
    with table_context("test_enum_backslash", ["id UInt8", f"e {wrapper.format(enum_type)}"]):
        call(param_client.insert, "test_enum_backslash", list(enumerate(values)))
        result = call(param_client.query, "SELECT e FROM test_enum_backslash ORDER BY id")
        assert result.result_rows == [(value,) for value in values]
        result = call(
            param_client.query,
            f"SELECT toString({leaf}), toInt16({leaf}) FROM test_enum_backslash WHERE id < {len(names)} ORDER BY id",
        )
        assert result.result_rows == list(zip(names, codes))


@pytest.mark.parametrize("method", ["insert_arrow", pytest.param("insert", marks=pytest.mark.local_only)])
def test_insert_quotes_qualified_table(param_client: Client, call, table_context, test_db, method):
    if method == "insert_arrow" and isinstance(param_client, (TcpClient, TcpAsyncClient)):
        pytest.skip("Arrow inserts are unavailable over TCP")
    if method == "insert_arrow":
        pa = pytest.importorskip("pyarrow")
        arrow_table = pa.table({"id": pa.array([13], type=pa.uint64())})
    target = "test_qualified_insert_target"
    source = "test_qualified_insert_source"
    with (
        table_context(target, ["id UInt64"], engine="MergeTree"),
        table_context(source, ["id UInt64"], engine="MergeTree"),
        table_context("`a.b`", ["id UInt64"], engine="MergeTree"),
    ):
        call(param_client.insert, source, [[79]])
        rider = f"{test_db}.{target} SELECT id FROM {test_db}.{source} WHERE id NOT IN (SELECT id FROM input('id UInt64')) OR id IN"
        with pytest.raises(DatabaseError):
            if method == "insert_arrow":
                call(param_client.insert_arrow, rider, arrow_table)
            else:
                call(param_client.insert, rider, [[13]], column_names=["id"], column_types=[get_from_name("UInt64")])
        assert call(param_client.command, f"SELECT count() FROM {target}") == 0

        call(param_client.insert, f"{test_db}.{target}", [[12]])
        if method == "insert_arrow":
            call(param_client.insert_arrow, f"`{test_db}`.`{target}`", arrow_table)
            call(param_client.insert_arrow, "`a.b`", arrow_table, database=test_db)
            assert call(param_client.query, "SELECT id FROM `a.b`").result_rows == [(13,)]
        else:
            call(param_client.insert, f"`{test_db}`.`{target}`", [[13]])
        assert call(param_client.query, f"SELECT id FROM {target} ORDER BY id").result_rows == [(12,), (13,)]


@pytest.mark.parametrize(
    "target_kind, method",
    [
        pytest.param("remote", "insert_arrow", marks=pytest.mark.local_only),
        pytest.param("remote", "insert", marks=pytest.mark.local_only),
        pytest.param("table_remote", "insert_arrow", marks=pytest.mark.local_only),
        pytest.param("table_remote", "insert", marks=pytest.mark.local_only),
        pytest.param("table_keyword", "insert_arrow", marks=pytest.mark.local_only),
        pytest.param("table_keyword", "insert", marks=pytest.mark.local_only),
        ("null", "insert_arrow"),
        pytest.param("null", "insert", marks=pytest.mark.local_only),
        pytest.param("function_log", "insert_arrow", marks=pytest.mark.local_only),
        pytest.param("function_log", "insert", marks=pytest.mark.local_only),
    ],
)
def test_insert_table_function_target(param_client: Client, call, table_context, test_db, test_config, method, target_kind):
    if method == "insert_arrow" and isinstance(param_client, (TcpClient, TcpAsyncClient)):
        pytest.skip("Arrow inserts are unavailable over TCP")
    if method == "insert_arrow":
        pa = pytest.importorskip("pyarrow")
        arrow_table = pa.table({"id": pa.array([13], type=pa.uint64())})
    table = "function_log"
    with table_context(table, ["id UInt64"], engine="MergeTree"):
        if target_kind in ("remote", "table_remote"):
            host = "127.0.0.1" if test_config.host in ("localhost", "127.0.0.1", "::1") else test_config.host
            port = call(param_client.command, "SELECT tcpPort()")
            target = finalize_query(
                f"FUNCTION remote(%s, {test_db}.{table}, %s, %s)",
                [f"{host}:{port}", test_config.username, test_config.password],
            )
            if target_kind == "table_remote":
                target = f"TABLE {target}"
        elif target_kind == "table_keyword":
            target = f"TABLE {test_db}.{table}"
        elif target_kind == "null":
            target = "FUNCTION null('id UInt64')"
        else:
            target = table
        if method == "insert_arrow":
            call(param_client.insert_arrow, target, arrow_table)
        else:
            call(param_client.insert, target, [[13]], column_names=["id"], column_types=[get_from_name("UInt64")])
        expected = [] if target_kind == "null" else [(13,)]
        assert call(param_client.query, f"SELECT id FROM {table}").result_rows == expected
