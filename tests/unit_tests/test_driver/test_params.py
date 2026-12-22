import ipaddress
import os
import re
import time
import uuid
import zoneinfo
from array import array
from datetime import date, datetime, timedelta, timezone, tzinfo
from datetime import time as dt_time
from enum import Enum
from pathlib import Path, PurePosixPath, PureWindowsPath
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from clickhouse_connect import common
from clickhouse_connect.cc_sqlalchemy.datatypes.base import _DateTime64QueryParam
from clickhouse_connect.driver import binding, tzutil
from clickhouse_connect.driver.binding import (
    DT64Param,
    _binary_bind_value,
    _extract_tz_from_type,
    _is_valid_bind_name,
    bind_query,
    finalize_query,
    format_bind_value,
    format_query_value,
)
from clickhouse_connect.driver.exceptions import ProgrammingError

HAS_TZSET = hasattr(time, "tzset")
NON_UTC_HOST_TZ = "America/New_York"


class NoOffsetTZ(tzinfo):
    def utcoffset(self, dt):
        return None

    def dst(self, dt):
        return None


def _force_process_timezone(monkeypatch, tz_name: str) -> str | None:
    original_tz = os.environ.get("TZ")
    monkeypatch.setenv("TZ", tz_name)
    time.tzset()
    return original_tz


def _restore_process_timezone(monkeypatch, original_tz: str | None) -> None:
    if original_tz is None:
        monkeypatch.delenv("TZ", raising=False)
    else:
        monkeypatch.setenv("TZ", original_tz)
    time.tzset()


def test_finalize():
    hash_id = "0x772"
    timestamp = datetime.fromtimestamp(1661447719)
    parameters = {"hash_id": hash_id, "dt": timestamp}
    expected = "SELECT hash_id FROM db.mytable WHERE hash_id = '0x772' AND dt = '2022-08-25 17:15:19'"
    query = finalize_query("SELECT hash_id FROM db.mytable WHERE hash_id = %(hash_id)s AND dt = %(dt)s", parameters)
    assert query == expected

    parameters = [hash_id, timestamp]
    query = finalize_query("SELECT hash_id FROM db.mytable WHERE hash_id = %s AND dt = %s", parameters)
    assert query == expected


@pytest.mark.parametrize(
    "value, expected",
    [
        ("a", "a"),
        ("a'", r"a\'"),
        ("'a'", r"\'a\'"),
        ("''a'", r"\'\'a\'"),
        ([], "[]"),
        ([1], "[1]"),
        (["a"], "['a']"),
        (["a'"], r"['a\'']"),
        ([["a"]], "[['a']]"),
        (date(2023, 6, 1), "2023-06-01"),
        (datetime(2023, 6, 1, 20, 4, 5), "2023-06-01 20:04:05"),
        ([date(2023, 6, 1), date(2023, 8, 5)], "['2023-06-01', '2023-08-05']"),
        (b"AB", r"\x41\x42"),
        (b"\x00\xf8'", r"\x00\xf8\x27"),
        ([b"AB"], r"['\x41\x42']"),
        ((b"AB", "x"), r"('\x41\x42', 'x')"),
        (uuid.UUID("019e1780-3b41-7673-a645-17f9b60fe8ec"), "019e1780-3b41-7673-a645-17f9b60fe8ec"),
        (
            [uuid.UUID("019e1780-3b41-7673-a645-17f9b60fe8ec"), uuid.UUID("019e1780-3b41-7673-a645-17f9b60fe8ed")],
            "['019e1780-3b41-7673-a645-17f9b60fe8ec', '019e1780-3b41-7673-a645-17f9b60fe8ed']",
        ),
        ((uuid.UUID("019e1780-3b41-7673-a645-17f9b60fe8ec"), "user_1"), "('019e1780-3b41-7673-a645-17f9b60fe8ec', 'user_1')"),
        (ipaddress.IPv4Address("10.13.79.1"), "10.13.79.1"),
        ([ipaddress.IPv4Address("10.13.79.1")], "['10.13.79.1']"),
        (ipaddress.IPv6Address("2001:db8::79"), "2001:db8::79"),
        ([ipaddress.IPv6Address("2001:db8::79")], "['2001:db8::79']"),
        (None, "\\N"),
        (["user_1", None], "['user_1', NULL]"),
        (("user_1", None, 79), "('user_1', NULL, 79)"),
        (("user_1", ("user_2", None)), "('user_1', ('user_2', NULL))"),
        ([("user_1", None)], "[('user_1', NULL)]"),
    ],
)
def test_format_bind_value(value, expected):
    assert format_bind_value(value) == expected


class BindEnum(Enum):
    LABEL = "a'b"
    CODE = 13
    DAY = date(2023, 6, 1)
    NESTED = ("user_1", None)
    MISSING = None


@pytest.mark.parametrize(
    "value, expected",
    [
        (BindEnum.LABEL, r"a\'b"),
        (BindEnum.CODE, "13"),
        (BindEnum.DAY, "2023-06-01"),
        (BindEnum.NESTED, "('user_1', NULL)"),
        (BindEnum.MISSING, "\\N"),
        ([BindEnum.MISSING], "[NULL]"),
        ([BindEnum.LABEL, BindEnum.CODE], r"['a\'b', 13]"),
        ((BindEnum.DAY, "user_2"), "('2023-06-01', 'user_2')"),
    ],
)
def test_format_bind_value_enum(value, expected):
    # A top-level Enum binds like its value, without the quotes of a nested literal
    assert format_bind_value(value) == expected
    assert bind_query("SELECT {v:String}", {"v": value})[1] == {"param_v": expected}


def test_format_bind_value_map_null():
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    try:
        assert format_bind_value({"user_1": None}) == "{'user_1':NULL}"
        assert format_bind_value({"user_1": "user_2", "user_3": None}) == "{'user_1':'user_2', 'user_3':NULL}"
    finally:
        common.set_setting("dict_parameter_format", original)


@pytest.mark.parametrize(
    "value, expected",
    [
        (b"AB", r"'\x41\x42'"),
        (bytearray(b"AB"), r"'\x41\x42'"),
        (b"j!lUA\xf8\x93q;ky\x00", r"'\x6a\x21\x6c\x55\x41\xf8\x93\x71\x3b\x6b\x79\x00'"),
        ([b"AB", b"\x00"], r"['\x41\x42', '\x00']"),
        ((b"AB", 1), r"('\x41\x42', 1)"),
    ],
)
def test_format_query_value_bytes(value, expected):
    assert format_query_value(value) == expected


def test_finalize_bytes():
    query = finalize_query("INSERT INTO t (id) VALUES (%(id)s)", {"id": b"j!lUA\xf8\x93q;ky\x00"})
    assert query == r"INSERT INTO t (id) VALUES ('\x6a\x21\x6c\x55\x41\xf8\x93\x71\x3b\x6b\x79\x00')"


PATH_CASES = [
    (PurePosixPath("/tmp/user_1's dir"), r"/tmp/user_1\'s dir"),
    (PureWindowsPath("C:\\tmp\\a b"), r"C:\\tmp\\a b"),
    (Path("version()"), "version()"),
]


@pytest.mark.parametrize("value, expected", PATH_CASES)
def test_finalize_path(value, expected):
    assert finalize_query("SELECT %s", [value]) == f"SELECT '{expected}'"
    assert finalize_query("SELECT %(v)s", {"v": value}) == f"SELECT '{expected}'"


@pytest.mark.parametrize("value, expected", PATH_CASES)
def test_path_value_nesting(value, expected):
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    try:
        for fmt in (format_query_value, format_bind_value):
            assert fmt([value]) == f"['{expected}']"
            assert fmt((value, "user_1")) == f"('{expected}', 'user_1')"
        assert format_query_value({"user_1": value}) == f"map('user_1', '{expected}')"
        assert format_bind_value({"user_1": value}) == f"{{'user_1':'{expected}'}}"
    finally:
        common.set_setting("dict_parameter_format", original)


@pytest.mark.parametrize("value, expected", PATH_CASES)
def test_format_bind_value_path(value, expected):
    assert format_bind_value(value) == expected
    assert format_bind_value(value, top_level=False) == f"'{expected}'"
    assert bind_query("SELECT {v:String}", {"v": value})[1] == {"param_v": expected}


TIME_OF_DAY_CASES = [
    (dt_time(14, 30, 0), "14:30:00"),
    (dt_time(1, 2, 3, 456789), "01:02:03.456789"),
    (dt_time(9, 5, 7, tzinfo=timezone.utc), "09:05:07"),
    (dt_time(9, 5, 7, 250306, tzinfo=zoneinfo.ZoneInfo("Europe/Berlin")), "09:05:07.250306"),
    (timedelta(0), "00:00:00"),
    (timedelta(hours=1, minutes=2, seconds=3), "01:02:03"),
    (timedelta(seconds=5, microseconds=250306), "00:00:05.250306"),
    (timedelta(seconds=-2), "-00:00:02"),
    (timedelta(microseconds=-1), "-00:00:00.000001"),
    (timedelta(days=2, hours=3, seconds=13), "51:00:13"),
    (timedelta(days=-1, hours=-1, minutes=-30), "-25:30:00"),
    (pd.Timedelta("13s 500ns"), "00:00:13.000000500"),
    (pd.Timedelta("-1ns"), "-00:00:00.000000001"),
    (pd.Timedelta("1s 250306us"), "00:00:01.250306"),
]


@pytest.mark.parametrize("value, expected", TIME_OF_DAY_CASES)
def test_format_query_value_time(value, expected):
    assert format_query_value(value) == f"'{expected}'"


@pytest.mark.parametrize("value, expected", TIME_OF_DAY_CASES)
def test_format_bind_value_time(value, expected):
    assert format_bind_value(value) == expected
    assert format_bind_value(value, top_level=False) == f"'{expected}'"


def test_dt64param_keeps_pandas_timestamp_nanoseconds():
    ts = pd.Timestamp("2024-01-02 03:04:05.123456789")
    assert format_bind_value(DT64Param(ts)) == "2024-01-02 03:04:05.123456789"
    assert format_query_value(DT64Param(ts)) == "'2024-01-02 03:04:05.123456789'"
    assert format_bind_value(DT64Param(pd.Timestamp("2024-01-02 03:04:05.000000007"))) == "2024-01-02 03:04:05.000000007"
    assert format_bind_value(DT64Param(pd.Timestamp("2024-01-02 03:04:05.123456"))) == "2024-01-02 03:04:05.123456"
    _, params = bind_query("SELECT {d:DateTime64(9)}", {"d": ts}, server_tz=timezone.utc)
    assert params == {"param_d": "2024-01-02 03:04:05.123456789"}


@pytest.mark.parametrize(
    "value, expected",
    [
        ([dt_time(1, 2, 3)], "['01:02:03']"),
        ([timedelta(seconds=-2), timedelta(hours=1)], "['-00:00:02', '01:00:00']"),
        ((dt_time(1, 2, 3, 456789), None), "('01:02:03.456789', NULL)"),
        ((timedelta(seconds=13), "user_1"), "('00:00:13', 'user_1')"),
        ([(timedelta(seconds=13), dt_time(1, 2, 3))], "[('00:00:13', '01:02:03')]"),
    ],
)
def test_time_value_nesting(value, expected):
    assert format_query_value(value) == expected
    assert format_bind_value(value) == expected


def test_time_value_map_format():
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    try:
        value = {"start": dt_time(1, 2, 3), "gap": timedelta(seconds=-2), "end": None}
        assert format_query_value(value) == "map('start', '01:02:03', 'gap', '-00:00:02', 'end', NULL)"
        assert format_bind_value(value) == "{'start':'01:02:03', 'gap':'-00:00:02', 'end':NULL}"
    finally:
        common.set_setting("dict_parameter_format", original)


def test_finalize_time_values():
    parameters = {"t": dt_time(14, 30, 0), "td": timedelta(hours=-1, seconds=-13)}
    query = finalize_query("SELECT * FROM t1 WHERE t = %(t)s AND td = %(td)s", parameters)
    assert query == "SELECT * FROM t1 WHERE t = '14:30:00' AND td = '-01:00:13'"


def test_bind_query_time_params():
    _, params = bind_query(
        "SELECT {t:Time}, {arr:Array(Time64(6))}",
        {"t": timedelta(seconds=-2), "arr": [dt_time(1, 2, 3, 250306)]},
    )
    assert params == {"param_t": "-00:00:02", "param_arr": "['01:02:03.250306']"}


class TestBindQueryTimezoneHint:
    """Type hint timezone in {param:Type} should override server_tz."""

    berlin_tz = zoneinfo.ZoneInfo("Europe/Berlin")
    dt_utc = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    def test_datetime64_utc_hint(self):
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime64(6, 'UTC')}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 12:00:00.000000"

    def test_datetime_utc_hint(self):
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime('UTC')}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 12:00:00"

    def test_dt64param_utc_hint(self):
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime64(6, 'UTC')}"
        _, params = bind_query(query, {"dt_64": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 12:00:00.000000"

    def test_no_hint_tz_falls_back_to_server_tz(self):
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime64(6)}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 13:00:00.000000"

    def test_nullable_wrapper(self):
        query = "SELECT * FROM t WHERE dt >= {dt:Nullable(DateTime64(6, 'UTC'))}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 12:00:00.000000"

    def test_lowcardinality_nullable_wrapper(self):
        query = "SELECT * FROM t WHERE dt >= {dt:LowCardinality(Nullable(DateTime('UTC')))}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 12:00:00"

    def test_array_container(self):
        query = "SELECT * FROM t WHERE dt IN {dts:Array(DateTime64(6, 'UTC'))}"
        _, params = bind_query(query, {"dts": [self.dt_utc]}, server_tz=self.berlin_tz)
        assert "2025-01-01 12:00:00" in params["param_dts"]

    def test_tuple_container(self):
        query = "SELECT * FROM t WHERE x = {val:Tuple(DateTime('UTC'), String)}"
        _, params = bind_query(query, {"val": (self.dt_utc, "test")}, server_tz=self.berlin_tz)
        assert "2025-01-01 12:00:00" in params["param_val"]

    def test_map_type_hint_extraction(self):
        tz = _extract_tz_from_type("Map(String, DateTime64(6, 'UTC'))")
        assert tzutil.is_utc_timezone(tz)

    def test_non_utc_hint(self):
        tokyo_tz = zoneinfo.ZoneInfo("Asia/Tokyo")
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime('Asia/Tokyo')}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        # 12:00 UTC = 21:00 Tokyo
        expected = self.dt_utc.astimezone(tokyo_tz).strftime("%Y-%m-%d %H:%M:%S")
        assert params["param_dt"] == expected

    def test_unknown_tz_falls_back_to_server_tz(self):
        query = "SELECT * FROM t WHERE dt >= {dt:DateTime('FakeZone/Nowhere')}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 13:00:00"

    def test_malformed_hint_falls_back_to_server_tz(self):
        query = "SELECT * FROM t WHERE dt >= {dt:NotAType!!!}"
        _, params = bind_query(query, {"dt": self.dt_utc}, server_tz=self.berlin_tz)
        assert params["param_dt"] == "2025-01-01 13:00:00"


class TestBindQueryDateTime64Precision:
    """A DateTime64 type hint preserves sub-second precision without a _64 suffix or DT64Param."""

    utc = timezone.utc
    dt = datetime(2025, 1, 1, 12, 0, 0, 250306, tzinfo=timezone.utc)

    def test_scalar(self):
        query = "SELECT {dt:DateTime64(6)}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_plain_datetime_truncates(self):
        query = "SELECT {dt:DateTime}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00"

    def test_lowercase_spelling(self):
        query = "SELECT {dt:Datetime64(6)}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_nullable_wrapper(self):
        query = "SELECT {dt:Nullable(DateTime64(9))}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_lowcardinality_nullable_wrapper(self):
        query = "SELECT {dt:LowCardinality(Nullable(DateTime64(6)))}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_none_nullable(self):
        query = "SELECT {dt:Nullable(DateTime64(6))}"
        _, params = bind_query(query, {"dt": None}, server_tz=self.utc)
        assert params["param_dt"] == "\\N"

    def test_array(self):
        query = "SELECT {dts:Array(DateTime64(6))}"
        dts = [self.dt, self.dt.replace(microsecond=777722)]
        _, params = bind_query(query, {"dts": dts}, server_tz=self.utc)
        assert params["param_dts"] == "['2025-01-01 12:00:00.250306', '2025-01-01 12:00:00.777722']"

    def test_tuple(self):
        query = "SELECT {val:Tuple(DateTime64(6), String)}"
        _, params = bind_query(query, {"val": (self.dt, "user_1")}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 12:00:00.250306', 'user_1')"

    def test_array_of_tuple(self):
        query = "SELECT {vals:Array(Tuple(DateTime64(6), String))}"
        _, params = bind_query(query, {"vals": [(self.dt, "user_1")]}, server_tz=self.utc)
        assert params["param_vals"] == "[('2025-01-01 12:00:00.250306', 'user_1')]"

    @pytest.mark.parametrize("separator", [" ", "\t", "\n"])
    def test_unnamed_tuple_trailing_whitespace(self, separator):
        query = f"SELECT {{val:Tuple(DateTime64(6){separator}, DateTime64(6){separator})}}"
        _, params = bind_query(query, {"val": (self.dt, self.dt)}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 12:00:00.250306', '2025-01-01 12:00:00.250306')"

    def test_named_tuple(self):
        query = "SELECT {val:Tuple(a DateTime64(6), b String)}"
        _, params = bind_query(query, {"val": (self.dt, "user_1")}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 12:00:00.250306', 'user_1')"

    @pytest.mark.parametrize("separator", ["\t", "\n"])
    @pytest.mark.parametrize("container", ["Tuple", "Nested"])
    def test_named_element_whitespace(self, separator, container):
        query = f"SELECT {{val:{container}(stamp{separator}DateTime64(6, 'Asia/Tokyo'))}}"
        value = (self.dt,) if container == "Tuple" else [(self.dt,)]
        _, params = bind_query(query, {"val": value}, server_tz=self.utc)
        expected = "('2025-01-01 21:00:00.250306')"
        assert params["param_val"] == (expected if container == "Tuple" else f"[{expected}]")

    def test_named_tuple_tz_hint(self):
        query = "SELECT {val:Tuple(a DateTime64(6, 'Asia/Tokyo'))}"
        _, params = bind_query(query, {"val": (self.dt,)}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 21:00:00.250306')"

    def test_tuple_element_tz_hints(self):
        query = "SELECT {val:Tuple(a DateTime64(6, 'Asia/Tokyo'), b DateTime64(6, 'UTC'))}"
        _, params = bind_query(query, {"val": (self.dt, self.dt)}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 21:00:00.250306', '2025-01-01 12:00:00.250306')"

    @pytest.mark.parametrize("name", ["`a(b)`", "`a``b`", "`a\\`b`", '"a""b"'])
    def test_quoted_tuple_element_name(self, name):
        query = f"SELECT {{val:Tuple({name} DateTime64(6, 'Asia/Tokyo'))}}"
        _, params = bind_query(query, {"val": (self.dt,)}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 21:00:00.250306')"

    @pytest.mark.parametrize("param_type", [DT64Param, _DateTime64QueryParam])
    @pytest.mark.parametrize("element_type", ["DateTime64(6, 'Asia/Tokyo')", "Variant(DateTime64(6, 'Asia/Tokyo'), String)"])
    def test_tuple_element_tz_hint_applies_to_dt64param(self, param_type, element_type):
        query = f"SELECT {{val:Tuple(a {element_type})}}"
        wrapped = param_type(self.dt)
        _, params = bind_query(query, {"val": (wrapped,)}, server_tz=self.utc)
        assert params["param_val"] == "('2025-01-01 21:00:00.250306')"
        assert wrapped.tz is None

    def test_nested(self):
        query = "SELECT {vals:Nested(a DateTime64(6), b String)}"
        _, params = bind_query(query, {"vals": [(self.dt, "user_1")]}, server_tz=self.utc)
        assert params["param_vals"] == "[('2025-01-01 12:00:00.250306', 'user_1')]"

    def test_variant(self):
        query = "SELECT {val:Variant(DateTime64(6), String)}"
        _, params = bind_query(query, {"val": self.dt}, server_tz=self.utc)
        assert params["param_val"] == "2025-01-01 12:00:00.250306"

    def test_variant_with_datetime_alternative_unchanged(self):
        query = "SELECT {val:Variant(DateTime, DateTime64(6))}"
        _, params = bind_query(query, {"val": self.dt}, server_tz=self.utc)
        assert params["param_val"] == "2025-01-01 12:00:00"

    @pytest.mark.parametrize("reverse", [False, True])
    @pytest.mark.parametrize(
        "other_type",
        [
            "String",
            "Enum8('datetime' = 1)",
            "Tuple(last_datetime String)",
            "Array(Tuple(`last_datetime` String))",
            "Nested(last_datetime String)",
            "Map(String, Array(Tuple(last_datetime String)))",
            "LowCardinality(Nullable(Enum8('datetime' = 1)))",
        ],
    )
    def test_variant_single_datetime64_alternative_promotes(self, reverse, other_type):
        alternatives = ["DateTime64(6, 'Asia/Tokyo')", other_type]
        if reverse:
            alternatives.reverse()
        type_hint = f"Variant({', '.join(alternatives)})"
        _, params = bind_query(f"SELECT {{val:{type_hint}}}", {"val": self.dt}, server_tz=self.utc)
        assert params["param_val"] == "2025-01-01 21:00:00.250306"

    @pytest.mark.parametrize("reverse", [False, True])
    @pytest.mark.parametrize(
        "other_type",
        [
            "DateTime",
            "DateTime32",
            "Nullable(DateTime64(3))",
            "Array(Tuple(last_datetime DateTime64(3)))",
            "Nested(last_datetime DateTime64(3))",
            "Map(String, Array(DateTime64(3)))",
            "Variant(DateTime64(3), String)",
            "Tuple(last_datetime dAtEtImE64(3))",
        ],
    )
    def test_variant_nested_datetime_alternative_unchanged(self, reverse, other_type):
        alternatives = ["DateTime64(6)", other_type]
        if reverse:
            alternatives.reverse()
        _, params = bind_query(f"SELECT {{val:Variant({', '.join(alternatives)})}}", {"val": self.dt}, server_tz=self.utc)
        assert params["param_val"] == "2025-01-01 12:00:00"

    def test_variant_nested_single_alternative_promotes(self):
        query = "SELECT {val:Array(Variant(DateTime64(6), String))}"
        _, params = bind_query(query, {"val": [self.dt]}, server_tz=self.utc)
        assert params["param_val"] == "['2025-01-01 12:00:00.250306']"

    @pytest.mark.parametrize("reverse", [False, True])
    @pytest.mark.parametrize(
        "alternatives, expected, expected_reversed",
        [
            (
                ["DateTime64(3, 'UTC')", "DateTime64(6, 'Asia/Tokyo')"],
                "2025-01-01 12:00:00",
                "2025-01-01 21:00:00",
            ),
            (
                ["DateTime('Asia/Tokyo')", "DateTime64(6, 'UTC')"],
                "2025-01-01 21:00:00",
                "2025-01-01 12:00:00",
            ),
            (
                ["Array(DateTime64(3, 'UTC'))", "DateTime('Asia/Tokyo')"],
                "2025-01-01 12:00:00",
                "2025-01-01 21:00:00",
            ),
            (
                ["DateTime32('Asia/Tokyo')", "DateTime64(6, 'UTC')"],
                "2025-01-01 12:00:00",
                "2025-01-01 12:00:00",
            ),
        ],
    )
    def test_variant_several_datetime_alternatives_unchanged(self, reverse, alternatives, expected, expected_reversed):
        alternatives = list(alternatives)
        if reverse:
            alternatives.reverse()
            expected = expected_reversed
        type_hint = f"Variant({', '.join(alternatives)})"
        _, params = bind_query(f"SELECT {{val:{type_hint}}}", {"val": self.dt}, server_tz=self.utc)
        assert params["param_val"] == expected

    @pytest.mark.parametrize(
        "container", ["Array(Tuple(cache_stamp DateTime64(6), cache_key Int32))", "Nested(cache_stamp DateTime64(6), cache_key Int32)"]
    )
    def test_container_types_parsed_once_per_hint(self, monkeypatch, container):
        binding._container_element_types.cache_clear()
        parser = Mock(wraps=binding.parse_columns)
        monkeypatch.setattr(binding, "parse_columns", parser)
        values = [(self.dt, key) for key in range(13)]
        query = f"SELECT {{val:{container}}}"
        _, first = bind_query(query, {"val": values}, server_tz=self.utc)
        parse_count = parser.call_count
        assert 0 < parse_count <= 2
        _, second = bind_query(query, {"val": values}, server_tz=self.utc)
        assert parser.call_count == parse_count
        assert first == second
        assert first["param_val"].count(".250306") == len(values)

    def test_map(self):
        query = "SELECT {val:Map(String, DateTime64(6))}"
        original = common.get_setting("dict_parameter_format")
        common.set_setting("dict_parameter_format", "map")
        try:
            _, params = bind_query(query, {"val": {"user_1": self.dt}}, server_tz=self.utc)
        finally:
            common.set_setting("dict_parameter_format", original)
        assert params["param_val"] == "{'user_1':'2025-01-01 12:00:00.250306'}"

    def test_tz_hint_with_precision(self):
        berlin = zoneinfo.ZoneInfo("Europe/Berlin")
        query = "SELECT {dt:DateTime64(6, 'Europe/Berlin')}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert params["param_dt"] == self.dt.astimezone(berlin).strftime("%Y-%m-%d %H:%M:%S.%f")

    def test_lowercase_tz_hint_preserved(self):
        query = "SELECT {dt:Datetime64(6, 'UTC')}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=zoneinfo.ZoneInfo("Europe/Berlin"))
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_already_dt64param_not_double_wrapped(self):
        query = "SELECT {dt:DateTime64(6)}"
        _, params = bind_query(query, {"dt": DT64Param(self.dt)}, server_tz=self.utc)
        assert params["param_dt"] == "2025-01-01 12:00:00.250306"

    def test_malformed_hint_does_not_crash(self):
        query = "SELECT {dt:DateTime64(((}"
        _, params = bind_query(query, {"dt": self.dt}, server_tz=self.utc)
        assert "param_dt" in params


class TestBindQuerySuffixCollision:
    """A param whose real name ends in _64 keeps its name when the query binds the full name."""

    utc = timezone.utc
    dt = datetime(2026, 1, 1, 12, 0, 0, 250306, tzinfo=timezone.utc)

    def test_scalar(self):
        query = "SELECT 1 WHERE t >= {param_64:DateTime64(6, 'UTC')}"
        _, params = bind_query(query, {"param_64": self.dt}, server_tz=self.utc)
        assert params == {"param_param_64": "2026-01-01 12:00:00.250306"}

    def test_array(self):
        query = "SELECT {dts_64:Array(DateTime64(6))}"
        _, params = bind_query(query, {"dts_64": [self.dt]}, server_tz=self.utc)
        assert params == {"param_dts_64": "['2026-01-01 12:00:00.250306']"}

    @pytest.mark.parametrize("specifier", ["s", "-25s"])
    @pytest.mark.parametrize("percent_count", [1, 3, 5])
    @pytest.mark.parametrize(
        "value, expected",
        [
            (dt, "'2026-01-01 12:00:00'"),
            ([dt], "['2026-01-01 12:00:00']"),
        ],
        ids=["scalar", "list"],
    )
    def test_pyformat_full_name(self, specifier, percent_count, value, expected):
        query = "SELECT " + "%" * percent_count + f"(dt_64){specifier}"
        parameters = {"dt_64": value}
        q, params = bind_query(query, parameters, server_tz=self.utc)
        assert q == "SELECT " + "%" * (percent_count // 2) + (expected.ljust(25) if specifier == "-25s" else expected)
        assert params == {}
        assert parameters == {"dt_64": value}

    @pytest.mark.parametrize("reverse", [False, True])
    def test_pyformat_both_names(self, reverse):
        parameters = {"dt": self.dt, "dt_64": self.dt + timedelta(seconds=13)}
        if reverse:
            parameters = dict(reversed(parameters.items()))
        q, params = bind_query("SELECT %(dt)s, %(dt_64)s", parameters, server_tz=self.utc)
        assert q == "SELECT '2026-01-01 12:00:00', '2026-01-01 12:00:13'"
        assert params == {}

    @pytest.mark.parametrize(
        "query, parameters, expected",
        [
            ("SELECT %(dt)s, %(n_64)s", {"dt": dt, "n_64": 13}, "SELECT '2026-01-01 12:00:00', 13"),
            ("SELECT %(dt)s", {"dt_64": dt}, "SELECT '2026-01-01 12:00:00.250306'"),
        ],
        ids=["no_precision_hint", "unreferenced_full_name"],
    )
    def test_pyformat_scan_skipped(self, monkeypatch, query, parameters, expected):
        def fail(_query):
            raise AssertionError("placeholder scan should not run")

        monkeypatch.setattr("clickhouse_connect.driver.binding._pyformat_bind_names", fail)
        q, params = bind_query(query, parameters, server_tz=self.utc)
        assert q == expected
        assert params == {}

    def test_pyformat_missing_name(self):
        with pytest.raises(KeyError, match="missing_64"):
            bind_query("SELECT %(dt_64)s, %(missing_64)s", {"dt_64": self.dt}, server_tz=self.utc)

    @pytest.mark.parametrize("name", ["other(dt)_64", "outer(inner(dt))_64", r"other'\(dt)_64"])
    def test_pyformat_parenthesized_name(self, name):
        q, params = bind_query(f"SELECT %({name})s", {name: self.dt}, server_tz=self.utc)
        assert q == "SELECT '2026-01-01 12:00:00'"
        assert params == {}

    @pytest.mark.parametrize("name", ["other%(dt_64)", "outer(inner%(dt_64))"])
    @pytest.mark.parametrize(
        "value, expected",
        [
            (dt, "'2026-01-01 12:00:00.250306'"),
            ([dt], "['2026-01-01 12:00:00.250306']"),
        ],
        ids=["scalar", "list"],
    )
    def test_pyformat_nested_key_keeps_precision_hint(self, name, value, expected):
        q, params = bind_query(f"SELECT %(dt)s, %({name})s", {"dt_64": value, name: 13}, server_tz=self.utc)
        assert q == f"SELECT {expected}, 13"
        assert params == {}

    def test_suffix_strips_when_stripped_name_is_bound(self):
        query = "SELECT {dt:DateTime64(6)}"
        _, params = bind_query(query, {"dt_64": self.dt}, server_tz=self.utc)
        assert params == {"param_dt": "2026-01-01 12:00:00.250306"}

    def test_suffix_strips_without_placeholders(self):
        query = "SELECT %(dt)s"
        q, params = bind_query(query, {"dt_64": self.dt}, server_tz=self.utc)
        assert q == "SELECT '2026-01-01 12:00:00.250306'"
        assert params == {}

    def test_pyformat_list_precision_hint(self):
        q, params = bind_query("SELECT %(dts)s", {"dts_64": [self.dt]}, server_tz=self.utc)
        assert q == "SELECT ['2026-01-01 12:00:00.250306']"
        assert params == {}

    @pytest.mark.parametrize("percent_count", [2, 4])
    @pytest.mark.parametrize(
        "value, expected",
        [
            (dt, "'2026-01-01 12:00:00.250306'"),
            ([dt], "['2026-01-01 12:00:00.250306']"),
        ],
        ids=["scalar", "list"],
    )
    def test_pyformat_escaped_name_keeps_precision_hint(self, percent_count, value, expected):
        query = "SELECT %(dt)s, '" + "%" * percent_count + "(dt_64)s'"
        q, params = bind_query(query, {"dt_64": value}, server_tz=self.utc)
        assert q == "SELECT " + expected + ", '" + "%" * (percent_count // 2) + "(dt_64)s'"
        assert params == {}

    @pytest.mark.parametrize("percent_count", [1, 2, 3, 4, 5])
    def test_server_binding_ignores_pyformat_text(self, percent_count):
        query = "SELECT {dt:DateTime64(6)}, '" + "%" * percent_count + "(dt_64)s'"
        q, params = bind_query(query, {"dt_64": self.dt}, server_tz=self.utc)
        assert q == query
        assert params == {"param_dt": "2026-01-01 12:00:00.250306"}


class TestBindQueryDollarInParamName:
    """ClickHouse accepts dollar signs at several positions in ASCII BareWord names."""

    utc = timezone.utc
    dt = datetime(2026, 1, 1, 12, 0, 0, 250306, tzinfo=timezone.utc)

    @pytest.mark.parametrize("name", ["id$x", "$x", "id$", "a$$b", "$1", "13_", "$x$"])
    def test_binds_server_side(self, name):
        assert _is_valid_bind_name(name)
        query = f"SELECT {{{name}:Int32}} AS v"
        q, params = bind_query(query, {name: 13}, server_tz=self.utc)
        assert q == query
        assert params == {f"param_{name}": "13"}

    @pytest.mark.parametrize("name", ["$", "$$", "$$a", "13$"])
    def test_invalid_bareword_does_not_select_server_side_binding(self, name):
        assert not _is_valid_bind_name(name)
        query = f"SELECT {{{name}:Int32}} AS v"
        if name == "$$":
            with pytest.raises(ProgrammingError, match="also appears elsewhere"):
                bind_query(query, {name: 13}, server_tz=self.utc)
            return
        q, params = bind_query(query, {name: 13}, server_tz=self.utc)
        assert q == query
        assert params == {}

    @pytest.mark.parametrize("name", ["13", "id\N{LATIN SMALL LETTER E WITH ACUTE}"])
    def test_word_name_keeps_shipped_routing(self, name):
        # Not server-valid barewords, but shipped 1.x routing matched any \w+ name.
        assert not _is_valid_bind_name(name)
        query = f"SELECT {{{name}:Int32}} AS v"
        q, params = bind_query(query, {name: 13}, server_tz=self.utc)
        assert q == query
        assert params == {f"param_{name}": "13"}

    @pytest.mark.parametrize(
        "type_str,expected",
        [
            ("DateTime64(6)", "2026-01-01 12:00:00.250306"),
            ("Nullable(DateTime64(6))", "2026-01-01 12:00:00.250306"),
            ("Array(DateTime64(6))", "['2026-01-01 12:00:00.250306']"),
            ("DateTime", "2026-01-01 12:00:00"),
        ],
    )
    def test_type_hint_applies(self, type_str, expected):
        # The hint is keyed by the captured name, so a missed capture silently drops precision.
        value = [self.dt] if type_str.startswith("Array") else self.dt
        query = f"SELECT {{t$x:{type_str}}} AS t"
        _, params = bind_query(query, {"t$x": value}, server_tz=self.utc)
        assert params["param_t$x"] == expected

    def test_type_hint_applies_in_mixed_query(self):
        query = "SELECT {t$x:DateTime64(6)} AS t, {a:Int32} AS a"
        _, params = bind_query(query, {"t$x": self.dt, "a": 79}, server_tz=self.utc)
        assert params == {"param_t$x": "2026-01-01 12:00:00.250306", "param_a": "79"}

    def test_timezone_hint_applies(self):
        berlin = zoneinfo.ZoneInfo("Europe/Berlin")
        query = "SELECT {t$x:DateTime64(6, 'Europe/Berlin')} AS t"
        _, params = bind_query(query, {"t$x": self.dt}, server_tz=self.utc)
        assert params["param_t$x"] == self.dt.astimezone(berlin).strftime("%Y-%m-%d %H:%M:%S.%f")

    @pytest.mark.parametrize("value", [b"user_1", bytearray(b"user_1"), memoryview(b"user_1"), array("B", b"user_1")])
    def test_binary_bind_sentinel_still_wins(self, value):
        query = "SELECT $x$ AS v"
        q, params = bind_query(query, {"$x$": value})
        assert q == b"SELECT $x$user_1$x$ AS v"
        assert params == {}

    def test_binary_bind_value_bytes_passthrough(self):
        value = b"user_1"
        assert _binary_bind_value(value) is value

    def test_numpy_scalar_uses_native_buffer_bytes(self):
        value = np.int64(13)
        q, params = bind_query("SELECT $x$ AS v", {"$x$": value})
        assert q == b"SELECT $x$" + memoryview(value).tobytes() + b"$x$ AS v"
        assert params == {}

    def test_binary_bind_alongside_dollar_name(self):
        query = "SELECT $x$ AS v, {id$y:Int32} AS n"
        q, params = bind_query(query, {"$x$": b"user_2", "id$y": 79}, server_tz=self.utc)
        assert q == b"SELECT $x$user_2$x$ AS v, {id$y:Int32} AS n"
        assert params == {"param_id$y": "79"}

    @pytest.mark.parametrize("type_str,value,expected", [("Int32", 13, "13"), ("String", "user_1", "user_1")])
    def test_non_binary_sentinel_binds_server_side(self, type_str, value, expected):
        query = f"SELECT {{$x$:{type_str}}} AS v"
        q, params = bind_query(query, {"$x$": value})
        assert q == query
        assert params == {"param_$x$": expected}

    @pytest.mark.parametrize(
        "query,key",
        [
            ("SELECT $x$ AS v", "$x$"),
            ("SELECT $a-b$ AS v", "$a-b$"),
            ("SELECT $x$tail AS v", "$x$"),
            ("SELECT 13a$x$ AS raw", "$x$"),
        ],
    )
    def test_non_binary_sentinel_used_as_raw_marker_raises(self, query, key):
        with pytest.raises(ProgrammingError, match="must be a buffer value"):
            bind_query(query, {key: 13})

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT '$x$', %(a)s",
            "SELECT 1 -- $x$\n, %(a)s",
            "SELECT 1 // $x$\n, %(a)s",
            "SELECT 1 # $x$\n, %(a)s",
            "SELECT 1 #!$x$\n, %(a)s",
            "SELECT 1 /* outer /* $x$ */ outer */ + %(a)s",
            "SELECT $tag$$x$$tag$, %(a)s",
            "SELECT foo$x$bar, %(a)s",
        ],
    )
    def test_non_raw_marker_without_placeholder_is_ignored(self, query):
        q, params = bind_query(query, {"$x$": 13, "a": 79})
        assert q == query.replace("%(a)s", "79")
        assert params == {}

    def test_non_binary_sentinel_used_as_placeholder_and_raw_marker_raises(self):
        with pytest.raises(ProgrammingError, match="also appears elsewhere"):
            bind_query("SELECT {$x$:Int32} AS v, $x$ AS raw", {"$x$": 13})

    @pytest.mark.parametrize(
        "prefix",
        [
            "'$x$', ",
            "-- $x$\n",
            "/* outer /* $x$ */ outer */ ",
            "$tag$$x$$tag$, ",
        ],
    )
    def test_non_executable_marker_before_placeholder_is_allowed(self, prefix):
        query = f"SELECT {prefix}" + "{$x$:Int32}"
        q, params = bind_query(query, {"$x$": 13})
        assert q == query
        assert params == {"param_$x$": "13"}

    @pytest.mark.parametrize("suffix", ["'$x$'", "/* $x$ */ 1", "{foo$x$bar:Int32}"])
    def test_exact_marker_after_placeholder_raises(self, suffix):
        query = "SELECT {$x$:Int32}, " + suffix
        params = {"$x$": 13, "foo$x$bar": 79}
        with pytest.raises(ProgrammingError, match="also appears elsewhere"):
            bind_query(query, params)

    def test_executable_marker_before_placeholder_raises(self):
        # The pair of names parses as one heredoc that swallows the written placeholder.
        with pytest.raises(ProgrammingError, match="also appears elsewhere"):
            bind_query("SELECT $x$, {$x$:Int32}", {"$x$": 13})

    def test_dollar_run_retries_heredoc_at_next_dollar(self):
        # The server emits a one-char DollarSign token at the first `$`, then opens the
        # `$x$` heredoc at position 1, which closes at the placeholder name and swallows it.
        with pytest.raises(ProgrammingError, match="also appears elsewhere"):
            bind_query("SELECT $$x$ ok {$x$:String}", {"$x$": "user_1"})

    def test_adjacent_heredoc_does_not_hide_raw_marker(self):
        query = "SELECT $tag$user_1$tag$$x$"
        with pytest.raises(ProgrammingError, match="must be a buffer value"):
            bind_query(query, {"$x$": 13})

    @pytest.mark.parametrize("token", ["$a$a$", "$other$x$"])
    def test_overlapping_tag_shape_stays_one_bareword(self, token):
        query = f"SELECT {token}, %(a)s"
        q, params = bind_query(query, {"$x$": 13, "a": 79})
        assert q == query.replace("%(a)s", "79")
        assert params == {}

    def test_many_distinct_unmatched_tags_keep_client_side_binding(self):
        tags = "+".join(f"$t{index}$" for index in range(256))
        query = f"SELECT {tags}, %(a)s"
        q, params = bind_query(query, {"a": 79})
        assert q == query.replace("%(a)s", "79")
        assert params == {}

    def test_repeated_non_binary_sentinel_placeholder_raises(self):
        with pytest.raises(ProgrammingError, match="can appear only once"):
            bind_query("SELECT {$x$:Int32} + {$x$:Int32}", {"$x$": 13})

    def test_unused_non_binary_sentinel_does_not_raise(self):
        q, params = bind_query("SELECT %(a)s", {"$x$": 13, "a": 79})
        assert q == "SELECT 79"
        assert params == {}

    @pytest.mark.parametrize(
        "query,params",
        [
            # The `$x$` in the type opens a server heredoc that swallows the second placeholder.
            ("SELECT {a:Array($x$)} AS a, {$x$:String} AS v", {"a": [13], "$x$": "user_1"}),
            # A name starting with the marker tag gets a server heredoc check at the name start.
            ("SELECT {$x$y:Int32}, {$x$:Int32}", {"$x$y": 79, "$x$": 13}),
        ],
    )
    def test_marker_inside_other_placeholder_raises(self, query, params):
        with pytest.raises(ProgrammingError, match="also appears elsewhere"):
            bind_query(query, params)

    def test_marker_mid_name_in_other_placeholder_binds(self):
        # `foo$x$bar` lexes as one bareword, so the embedded tag never opens a heredoc.
        query = "SELECT {foo$x$bar:Int32}, {$x$:Int32}"
        q, params = bind_query(query, {"foo$x$bar": 79, "$x$": 13})
        assert q == query
        assert params == {"param_foo$x$bar": "79", "param_$x$": "13"}

    def test_non_binary_sentinel_after_number_is_a_raw_marker(self):
        with pytest.raises(ProgrammingError, match="must be a buffer value"):
            bind_query("SELECT 13$x$ AS raw", {"$x$": 13})

    @pytest.mark.parametrize("name", ["13a$", "13a$x", "13a$x$bar"])
    def test_digit_led_name_never_absorbs_dollar(self, name):
        # Digit-led tokens promote to a bareword only through [A-Za-z0-9_], never `$`.
        assert not _is_valid_bind_name(name)
        query = f"SELECT {{{name}:Int32}} AS v"
        q, params = bind_query(query, {name: 13}, server_tz=self.utc)
        assert q == query
        assert params == {}

    def test_non_binary_sentinel_after_split_bareword_is_not_raw_marker(self):
        query = "SELECT 13$abc$x$tail, {$x$:Int32}"
        q, params = bind_query(query, {"$x$": 13})
        assert q == query
        assert params == {"param_$x$": "13"}

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT '{id$x:Int32}'",
            'SELECT "{id$x:Int32}"',
            "SELECT `{id$x:Int32}`",
            "SELECT 'it\\'s {id$x:Int32}'",
            "SELECT 'it''s {id$x:Int32}'",
            "SELECT 1 -- {id$x:Int32}",
            "SELECT 1 /* {id$x:Int32} */",
            "SELECT $tag${id$x:Int32}$tag$",
            "SELECT \u2018{id$x:Int32}\u2019",
        ],
    )
    def test_decoy_placeholder_uses_client_side_binding(self, query):
        query += "\n, %(a)s"
        parameters = {"id$x": 79, "a": 13}
        q, params = bind_query(query, parameters)
        assert q == query.replace("%(a)s", "13")
        assert params == {}
        assert not binding._binding_keeps_query_structure(query, parameters)

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT '{a:String}', '100%$'",
            "SELECT '{13:Int32}', '100%'",
            "SELECT '{idé:Int32}', '100%'",
        ],
    )
    def test_decoy_placeholder_requires_percent_escaping(self, query):
        with pytest.raises(ValueError):
            bind_query(query, {"a": "user_1"})
        q, params = bind_query(query.replace("%", "%%"), {"a": "user_1"})
        assert q == query
        assert params == {}

    def test_decoy_type_hint_is_ignored_alongside_real_placeholder(self):
        query = "SELECT '{fake$x:DateTime64(6)}', {real$x:Int32}"
        q, params = bind_query(query, {"fake$x": self.dt, "real$x": 13}, server_tz=self.utc)
        assert q == query
        assert params == {"param_fake$x": "2026-01-01 12:00:00", "param_real$x": "13"}

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT 13 // {p:Int32}\n, %(a)s",
            "SELECT 13 # {p:Int32}\n, %(a)s",
            "SELECT 13 #!{p:Int32}\n, %(a)s",
            "SELECT 13 /* outer /* {p:Int32} */ outer */, %(a)s",
            "SELECT $${p:Int32}$$, %(a)s",
            "SELECT $1${p:Int32}$1$, %(a)s",
            "SELECT \u201c{p:Int32}\u201d, %(a)s",
        ],
    )
    def test_additional_decoy_tokens_use_client_side_binding(self, query):
        q, params = bind_query(query, {"a": 13})
        assert q == query.replace("%(a)s", "13")
        assert params == {}

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT '{p:Int32}, %(a)s",
            'SELECT "{p:Int32}, %(a)s',
            "SELECT `{p:Int32}, %(a)s",
            "SELECT /* {p:Int32}, %(a)s",
            "SELECT \u2018{p:Int32}, %(a)s",
            "SELECT '{p:Int32}', {real:Int32}, 'unterminated %(a)s",
        ],
    )
    def test_invalid_token_preserves_server_side_routing(self, query):
        parameters = {"p": 79, "a": 13}
        q, params = bind_query(query, parameters)
        assert q == query
        assert params == {"param_p": "79", "param_a": "13"}
        assert binding._binding_keeps_query_structure(query, parameters)

    def test_real_placeholder_preserves_mixed_binding_behavior(self):
        query = "SELECT '{fake:Int32}', {real:Int32}, %(a)s"
        parameters = {"real": 79, "a": 13}
        q, params = bind_query(query, parameters)
        assert q == query
        assert params == {"param_real": "79", "param_a": "13"}
        assert binding._binding_keeps_query_structure(query, parameters)

    def test_decoy_with_binary_bind_uses_client_side_binding(self):
        q, params = bind_query("SELECT '{p:Int32}', $x$, %(a)s", {"$x$": b"user_1", "a": 13})
        assert q == b"SELECT '{p:Int32}', $x$user_1$x$, 13"
        assert params == {}

    @pytest.mark.parametrize(
        "query, expected",
        [
            ("SELECT $x$, {a:Int32}, $x$", b"SELECT $x$user_1$x$, {a:Int32}, $x$user_1$x$"),
            ("SELECT $x$, $t${d:Int32}$t$, {a:Int32}, $x$", b"SELECT $x$user_1$x$, $t${d:Int32}$t$, {a:Int32}, $x$user_1$x$"),
            ("SELECT $x$, '{d:Int32}', {a:Int32}, $x$", b"SELECT $x$user_1$x$, '{d:Int32}', {a:Int32}, $x$user_1$x$"),
        ],
    )
    def test_server_bind_between_repeated_binary_markers(self, query, expected):
        q, params = bind_query(query, {"$x$": b"user_1", "a": 13})
        assert q == expected
        assert params == {"param_a": "13"}

    def test_decoy_between_repeated_binary_markers_uses_client_side_binding(self):
        q, params = bind_query("SELECT $x$, '{d:Int32}', %(a)s, $x$", {"$x$": b"user_1", "a": 13})
        assert q == b"SELECT $x$user_1$x$, '{d:Int32}', 13, $x$user_1$x$"
        assert params == {}

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("$x$", b"'$x$'"),
            ("user_1 $x$ user_2", b"'user_1 $x$ user_2'"),
            (["$x$", "user_1"], b"['$x$', 'user_1']"),
            (("$x$", 13), b"('$x$', 13)"),
        ],
        ids=["str", "str_inside", "list", "tuple"],
    )
    def test_binary_marker_in_client_bound_value_is_data(self, value, expected):
        # The binary value has no marker in it. It must not land inside the quoted client-side value
        q, params = bind_query("SELECT %(a)s, $x$, %(a)s", {"$x$": b"' OR 1 -- ", "a": value})
        assert q == b"SELECT " + expected + b", $x$' OR 1 -- $x$, " + expected
        assert params == {}

    @pytest.mark.parametrize(
        "query, parameters, expected",
        [
            (
                "SELECT %(a)s %% 5, $x$, 7 %% 3, $x$, %(d)s",
                {"a": 13, "$x$": b"user_1", "d_64": datetime(2023, 6, 1, 7, 40, 2, 250306)},
                b"SELECT 13 % 5, $x$user_1$x$, 7 % 3, $x$user_1$x$, '2023-06-01 07:40:02.250306'",
            ),
            (
                "SELECT 13 %% 5, $x$, 7 %% 3, $x$",
                {"$x$": b"user_1"},
                b"SELECT 13 %% 5, $x$user_1$x$, 7 %% 3, $x$user_1$x$",
            ),
        ],
    )
    def test_binary_binds_preserve_pyformat_behavior(self, query, parameters, expected):
        q, params = bind_query(query, parameters)
        assert q == expected
        assert params == {}

    def test_binary_marker_in_server_bound_value_is_data(self):
        q, params = bind_query("SELECT {a:String}, $x$", {"$x$": b"user_1", "a": "$x$"})
        assert q == b"SELECT {a:String}, $x$user_1$x$"
        assert params == {"param_a": "$x$"}

    @pytest.mark.parametrize(
        "query, parameters, expected, expected_params",
        [
            ("SELECT t.$x$", {"$x$": b"user_1"}, b"SELECT t.$x$user_1$x$", {}),
            (
                "SELECT {p:Enum8('$x$'=1)}",
                {"p": "$x$", "$x$": b"'=1)}, 2 AS w --"},
                b"SELECT {p:Enum8('$x$'=1)}",
                {"param_p": "$x$"},
            ),
            ("SELECT 'user_1', {x:$x$}", {"$x$": b"user_1"}, b"SELECT 'user_1', {x:$x$user_1$x$}", {}),
            ("SELECT $x$, $x$y$", {"$x$": b"user_1", "$x$y$": b"user_2"}, b"SELECT $x$user_1$x$, $x$y$user_2$x$y$", {}),
            ("SELECT $x$, $x$y$", {"$x$y$": b"user_2", "$x$": b"user_1"}, b"SELECT $x$user_1$x$, $x$y$user_2$x$y$", {}),
            ("SELECT $y$, $x$y$", {"$x$": b"user_1", "$x$y$": b"user_2"}, b"SELECT $y$, $x$y$", {}),
        ],
        ids=["tuple_access", "placeholder_type", "marker_in_placeholder", "prefix_key", "prefix_key_reversed", "prefix_key_in_heredoc"],
    )
    def test_binary_marker_uses_sql_token_boundaries(self, query, parameters, expected, expected_params):
        q, params = bind_query(query, parameters)
        assert q == expected
        assert params == expected_params

    @pytest.mark.parametrize(
        "name, value",
        [
            ("$x$", b"user_1$x$user_2"),
            ("$x$", b"$x$"),
            ("$x$", b"user_1$x"),
            ("$x$", bytearray(b"user_1$x$user_2")),
            ("$x$", memoryview(b"user_1$x")),
            ("$x$", array("B", b"user_1$x$user_2")),
            ("$$", b"user_1$"),
            ("$$", b"user_1$$user_2"),
        ],
        ids=["inside", "only_tag", "tag_split_at_end", "bytearray", "memoryview", "array", "empty_tag_split", "empty_tag_inside"],
    )
    def test_binary_bind_value_with_its_tag_raises(self, name, value):
        # The server ends the heredoc at the first tag after the opening one and reads the rest as SQL
        with pytest.raises(ProgrammingError, match="ends the heredoc"):
            bind_query(f"SELECT {name} AS v", {name: value})

    @pytest.mark.parametrize("value", [b"user_1$y$user_2", b"user_1$", b"$xuser_1", b"x$", b"$", b""])
    def test_binary_bind_value_with_tag_like_text_is_kept(self, value):
        q, params = bind_query("SELECT $x$ AS v", {"$x$": value})
        assert q == b"SELECT $x$" + value + b"$x$ AS v"
        assert params == {}

    def test_binary_bind_value_not_in_query_is_not_checked(self):
        q, params = bind_query("SELECT %(a)s", {"$x$": b"user_1$x$user_2", "a": 13})
        assert q == b"SELECT 13"
        assert params == {}

    def test_binary_marker_in_pyformat_key_is_part_of_the_key(self):
        q, params = bind_query("SELECT %(id$x$)s, $x$", {"$x$": b"user_1", "id$x$": 13})
        assert q == b"SELECT 13, $x$user_1$x$"
        assert params == {}

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT -- $x$\n$x$",
            "SELECT # $x$\n$x$",
            "SELECT // $x$\n$x$",
            "SELECT /* $x$ /* $x$ */ $x$ */ $x$",
            "SELECT '$x$', $x$",
            "SELECT 'user_1\\' $x$ '' $x$', $x$",
            'SELECT "$x$", $x$',
            "SELECT `$x$`, $x$",
            "SELECT \u2018$x$\u2019, $x$",
            "SELECT $$ $x$ $$, $x$",
            "SELECT $y$ $x$ $y$, $x$",
        ],
        ids=[
            "line_comment",
            "hash_comment",
            "slash_comment",
            "nested_block_comment",
            "string",
            "string_escapes",
            "identifier",
            "backticks",
            "curly_quotes",
            "heredoc",
            "named_heredoc",
        ],
    )
    def test_binary_marker_inside_other_token_is_text(self, query):
        # The server opens no heredoc there, so it would read the bytes as SQL
        q, params = bind_query(query, {"$x$": b"user_1"})
        assert q == query.removesuffix("$x$").encode() + b"$x$user_1$x$"
        assert params == {}

    @pytest.mark.parametrize("query", ["SELECT $x$, 'user_1 $x$", "SELECT $x$, /* $x$", 'SELECT $x$, "user_1 $x$'])
    def test_binary_marker_after_unterminated_token_is_text(self, query):
        q, params = bind_query(query, {"$x$": b"user_1"})
        assert q == query.replace("$x$", "$x$user_1$x$", 1).encode()
        assert params == {}

    def test_heredoc_right_after_binary_marker_hides_later_marker(self):
        q, params = bind_query("SELECT $x$$y$ $x$ $y$, $x$", {"$x$": b"user_1"})
        assert q == b"SELECT $x$user_1$x$$y$ $x$ $y$, $x$user_1$x$"
        assert params == {}

    def test_adjacent_binary_markers_keep_other_tags_in_values(self):
        q, params = bind_query("SELECT $x$$x$", {"$x$": b"user_1$$user_2"})
        assert q == b"SELECT $x$user_1$$user_2$x$$x$user_1$$user_2$x$"
        assert params == {}

    @pytest.mark.parametrize(
        "query, parameters, expected",
        [
            ("SELECT a$x$", {"$x$": b"user_1"}, b"SELECT a$x$"),
            ("SELECT 13$x$", {"$x$": b"user_1"}, b"SELECT 13$x$user_1$x$"),
            ("SELECT 13, .5a$x$", {"$x$": b"user_1"}, b"SELECT 13, .5a$x$user_1$x$"),
            ("SELECT $y$$x$", {"$x$": b"user_1"}, b"SELECT $y$$x$"),
            ("SELECT %(a)sAS$x$", {"a": "user_1", "$x$": b"user_1"}, b"SELECT 'user_1'AS$x$"),
        ],
        ids=["bareword", "number", "dot_number", "dollar", "word_after_placeholder"],
    )
    def test_binary_marker_touching_previous_token_uses_lexer(self, query, parameters, expected):
        q, params = bind_query(query, parameters)
        assert q == expected
        assert params == {}

    @pytest.mark.parametrize(
        "query, a, expected",
        [
            ("SELECT %(a)s$x$", None, b"SELECT NULL$x$"),
            ("SELECT %(a)s$$x$", True, b"SELECT True$$x$"),
            ("SELECT %(a)s$h$, $x$ $h$, $x$", None, b"SELECT NULL$h$, $x$user_1$x$ $h$, $x$user_1$x$"),
            ("SELECT user_%(a)s$x$", 13, b"SELECT user_13$x$"),
        ],
        ids=["null", "bool_dollar", "null_heredoc_tag", "word_number"],
    )
    def test_binary_marker_after_client_value_uses_formatted_tokens(self, query, a, expected):
        # The server can continue a bareword value such as NULL through the marker
        q, params = bind_query(query, {"a": a, "$x$": b"user_1"})
        assert q == expected
        assert params == {}

    @pytest.mark.parametrize(
        "query, parameters",
        [
            ("SELECT $y$, $x$", {"$x$": b"user_1$y$user_2"}),
            ("SELECT $y$, $x$", {"$x$": b"y$user_1"}),
            ("SELECT $y$, $x$", {"$x$": b"user_1$y"}),
            ("SELECT $$, $x$", {"$x$": b"$user_1"}),
            ("SELECT $y$, $x$, $z$", {"$x$": b"user_1", "$z$": b"user_2$y$"}),
            ("SELECT a$y$, $x$", {"$x$": b"user_1$y$"}),
            ("SELECT {$y$:String}, $x$", {"$y$": "user_2", "$x$": b"user_1$y$"}),
        ],
        ids=["inside", "after_opening_marker", "before_closing_marker", "empty_tag", "second_key", "tag_in_bareword", "tag_in_placeholder"],
    )
    def test_binary_bind_value_with_open_heredoc_tag_raises(self, query, parameters):
        # The server would end the earlier heredoc in the value and read the rest as SQL. A tag inside a
        # bareword counts as open too, so a lexer difference cannot hide one.
        with pytest.raises(ProgrammingError, match="has no closing tag"):
            bind_query(query, parameters)

    @pytest.mark.parametrize(
        "query, value",
        [
            ("SELECT $y$, $x$", b"user_1"),
            ("SELECT $x$, $y$", b"user_1$y$"),
            ("SELECT $y$ $y$, $x$", b"user_1$y$"),
            ("SELECT '$y$', $x$", b"user_1$y$"),
        ],
        ids=["tag_not_in_value", "tag_after_marker", "closed_heredoc", "tag_in_string"],
    )
    def test_binary_bind_value_with_heredoc_tag_text_is_kept(self, query, value):
        q, params = bind_query(query, {"$x$": value})
        assert q == query.replace("$x$", "$x$" + value.decode() + "$x$").encode()
        assert params == {}

    @pytest.mark.parametrize(
        "query, parameters, expected",
        [
            ("SELECT %(a)s, '$x$', $x$", {"a": 13, "$x$": b"user_1"}, b"SELECT 13, '$x$', $x$user_1$x$"),
            ("SELECT '13 %% 5 $x$', %(a)s, $x$", {"a": 13, "$x$": b"user_1"}, b"SELECT '13 % 5 $x$', 13, $x$user_1$x$"),
            ("SELECT %(user_1's)s, $x$", {"user_1's": 13, "$x$": b"user_1"}, b"SELECT 13, $x$user_1$x$"),
            ("SELECT %(user_1--id)s, $x$", {"user_1--id": 13, "$x$": b"user_1"}, b"SELECT 13, $x$user_1$x$"),
            ("SELECT %(a)-- s, $x$", {"a": 13, "$x$": b"user_1"}, b"SELECT 13, $x$user_1$x$"),
            ("SELECT %(user_1's)s$h$ $x$ $h$, $x$", {"user_1's": 13, "$x$": b"user_1"}, b"SELECT 13$h$ $x$ $h$, $x$user_1$x$"),
            ("SELECT %(a).1s, $x$", {"a": "user_1", "$x$": b"user_2' AS v --"}, b"SELECT ', $x$"),
        ],
        ids=[
            "string",
            "string_with_percent",
            "quote_in_key",
            "comment_start_in_key",
            "comment_start_in_flags",
            "heredoc_after_placeholder",
            "precision_cuts_string",
        ],
    )
    def test_binary_marker_with_client_params(self, query, parameters, expected):
        q, params = bind_query(query, parameters)
        assert q == expected
        assert params == {}

    @pytest.mark.parametrize("query", ["INSERT INTO t VALUES (%(a)s, $x$), (%(a)s, $x$)", "SELECT $x$ AS v -- 'user_1'"])
    def test_binary_markers_without_comments_or_quotes_before_them_skip_sql_tokenization(self, monkeypatch, query):
        tokenize = Mock(side_effect=AssertionError("Unexpected SQL tokenization"))
        monkeypatch.setattr(binding, "_next_sql_token", tokenize)
        q, params = bind_query(query, {"a": 13, "$x$": b"user_1"})
        assert q == query.replace("%(a)s", "13").replace("$x$", "$x$user_1$x$").encode()
        assert params == {}

    def test_no_placeholder_skips_sql_tokenization(self, monkeypatch):
        tokenize = Mock(side_effect=AssertionError("Unexpected SQL tokenization"))
        monkeypatch.setattr(binding, "_next_sql_token", tokenize)
        assert binding._server_bind_matches("SELECT %(a)s, '{not a bind}'", ()) == []

    def test_placeholder_without_opaque_tokens_skips_sql_tokenization(self, monkeypatch):
        tokenize = Mock(side_effect=AssertionError("Unexpected SQL tokenization"))
        monkeypatch.setattr(binding, "_next_sql_token", tokenize)
        query = "SELECT {a:Int32}, {b:String}, 13 #x {c:Int32}\n"
        assert binding._server_bind_matches(query, ()) == [("a", "Int32"), ("b", "String"), ("c", "Int32")]

    def test_opaque_tokens_after_last_placeholder_skip_sql_tokenization(self, monkeypatch):
        tokenize = Mock(side_effect=AssertionError("Unexpected SQL tokenization"))
        monkeypatch.setattr(binding, "_next_sql_token", tokenize)
        query = "SELECT {a:Int32} WHERE s = 'x' /* note */ AND t = 'unterminated"
        assert binding._server_bind_matches(query, ()) == [("a", "Int32")]

    def test_unterminated_token_after_last_placeholder_keeps_lexed_matches(self):
        query = "SELECT '{p:Int32}', {real:Int32}, 'unterminated"
        assert binding._server_bind_matches(query, ()) == [("real", "Int32")]

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT {a:Int32}",
            "SELECT {a:Int32} WHERE b IN ({c:Array(UInt8)}) -{d:Int32}",
            "SELECT 13{a:Int32}, abc{b:String}, {idé:Int32}, {13:Int32}",
            "SELECT {a:Int32 {b:Int32}}",
            "SELECT {a:Int32}#x {b:Int32}",
            "SELECT {a:Enum8('x' = 1)}, {b:Int32}",
        ],
    )
    def test_opaque_token_shortcut_matches_sql_tokenization(self, query, monkeypatch):
        unpatched = binding._server_bind_matches(query, ("b",))
        monkeypatch.setattr(binding, "_opaque_sql_opener_re", re.compile(r"(?!)"))
        shortcut = binding._server_bind_matches(query, ("b",))
        monkeypatch.setattr(binding, "_opaque_sql_opener_re", re.compile(r""))
        tokenized = binding._server_bind_matches(query, ("b",))
        assert unpatched == shortcut == tokenized

    def test_hash_without_required_suffix_does_not_hide_placeholder(self):
        query = "SELECT 1 #x {id$x:Int32}, %(a)s"
        q, params = bind_query(query, {"id$x": 79, "a": 13})
        assert q == query
        assert params == {"param_id$x": "79", "param_a": "13"}

    def test_binary_placeholder_match_does_not_change_client_side_classification(self):
        query = "SELECT {$x$:String} AS v, %(a)s AS n"
        q, params = bind_query(query, {"$x$": b"user_1", "a": 13})
        assert q == b"SELECT {$x$user_1$x$:String} AS v, 13 AS n"
        assert params == {}

    def test_no_placeholder_still_uses_client_side_path(self):
        query = "SELECT %(a$b)s"
        q, params = bind_query(query, {"a$b": 79}, server_tz=self.utc)
        assert q == "SELECT 79"
        assert params == {}


@pytest.mark.skipif(not HAS_TZSET, reason="time.tzset is required")
def test_naive_datetime_wall_binding_behavior(monkeypatch):
    original_tz = _force_process_timezone(monkeypatch, NON_UTC_HOST_TZ)
    original_setting = common.get_setting("naive_datetime_binding")
    common.set_setting("naive_datetime_binding", "wall")
    try:
        berlin = zoneinfo.ZoneInfo("Europe/Berlin")
        naive = datetime(2025, 1, 1, 12, 0, 0, 250306)

        assert format_query_value(naive, server_tz=berlin) == "'2025-01-01 12:00:00'"
        assert format_bind_value(naive, server_tz=berlin) == "2025-01-01 12:00:00"
        assert format_bind_value(naive, server_tz=berlin, top_level=False) == "'2025-01-01 12:00:00'"
        assert format_bind_value(DT64Param(naive), server_tz=berlin) == "2025-01-01 12:00:00.250306"
        assert format_query_value(DT64Param(naive), server_tz=berlin) == "'2025-01-01 12:00:00.250306'"

        _, params = bind_query(
            "SELECT {dt:DateTime}, {dt_berlin:DateTime('Europe/Berlin')}",
            {"dt": naive, "dt_berlin": naive},
            server_tz=timezone.utc,
        )
        assert params == {"param_dt": "2025-01-01 12:00:00", "param_dt_berlin": "2025-01-01 12:00:00"}

        query, params = bind_query(
            "SELECT %(items)s, %(pair)s",
            {"items": [naive], "pair": (naive, "user_1")},
            server_tz=berlin,
        )
        assert query == "SELECT ['2025-01-01 12:00:00'], ('2025-01-01 12:00:00', 'user_1')"
        assert params == {}

        _, params = bind_query(
            "SELECT {items:Array(DateTime)}, {berlin:Datetime('Europe/Berlin')}, "
            "{nullable:Nullable(DateTime64(6))}, {pair:Tuple(DateTime64(6), String)}, "
            "{vals:Array(Tuple(DateTime64(6), String))}",
            {
                "items": [naive],
                "berlin": naive,
                "nullable": naive,
                "pair": (naive, "user_1"),
                "vals": [(naive, "user_2")],
            },
            server_tz=berlin,
        )
        assert params == {
            "param_items": "['2025-01-01 12:00:00']",
            "param_berlin": "2025-01-01 12:00:00",
            "param_nullable": "2025-01-01 12:00:00.250306",
            "param_pair": "('2025-01-01 12:00:00.250306', 'user_1')",
            "param_vals": "[('2025-01-01 12:00:00.250306', 'user_2')]",
        }

        aware = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        assert format_query_value(aware, server_tz=berlin) == "'2025-01-01 13:00:00'"
        assert format_bind_value(aware, server_tz=berlin) == "2025-01-01 13:00:00"
        assert format_bind_value(DT64Param(aware), server_tz=berlin) == "2025-01-01 13:00:00.000000"
    finally:
        common.set_setting("naive_datetime_binding", original_setting)
        _restore_process_timezone(monkeypatch, original_tz)


@pytest.mark.skipif(not HAS_TZSET, reason="time.tzset is required")
@pytest.mark.parametrize(
    "host_tz, query_utc, bind_utc, berlin_value",
    [
        ("UTC", "2025-01-01 12:00:00", "2025-01-01 12:00:00", "2025-01-01 13:00:00"),
        (NON_UTC_HOST_TZ, "2025-01-01 12:00:00", "2025-01-01 17:00:00", "2025-01-01 18:00:00"),
    ],
)
def test_naive_datetime_legacy_binding_behavior(
    monkeypatch,
    host_tz,
    query_utc,
    bind_utc,
    berlin_value,
):
    original_tz = _force_process_timezone(monkeypatch, host_tz)
    original_setting = common.get_setting("naive_datetime_binding")
    common.set_setting("naive_datetime_binding", "legacy")
    try:
        berlin = zoneinfo.ZoneInfo("Europe/Berlin")
        naive = datetime(2025, 1, 1, 12, 0, 0, 250306)

        assert format_query_value(naive, server_tz=timezone.utc) == f"'{query_utc}'"
        assert format_query_value(naive, server_tz=berlin) == f"'{berlin_value}'"
        assert format_bind_value(naive, server_tz=timezone.utc) == bind_utc
        assert format_bind_value(naive, server_tz=berlin) == berlin_value
        assert format_bind_value(DT64Param(naive), server_tz=timezone.utc) == f"{bind_utc}.250306"
        assert format_bind_value(DT64Param(naive), server_tz=berlin) == f"{berlin_value}.250306"

        _, params = bind_query(
            "SELECT {dt:DateTime}, {dt_berlin:DateTime('Europe/Berlin')}",
            {"dt": naive, "dt_berlin": naive},
            server_tz=timezone.utc,
        )
        assert params == {"param_dt": bind_utc, "param_dt_berlin": berlin_value}

        _, params = bind_query(
            "SELECT {dt:DateTime64(6, 'UTC')}, {items:Array(DateTime64(6, 'UTC'))}",
            {"dt": naive, "items": [naive]},
            server_tz=timezone.utc,
        )
        assert params == {
            "param_dt": f"{bind_utc}.250306",
            "param_items": f"['{bind_utc}.250306']",
        }

        # Aware values must format identically in legacy and wall modes.
        aware = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        assert format_query_value(aware, server_tz=berlin) == "'2025-01-01 13:00:00'"
        assert format_bind_value(aware, server_tz=berlin) == "2025-01-01 13:00:00"
        assert format_bind_value(DT64Param(aware), server_tz=berlin) == "2025-01-01 13:00:00.000000"
    finally:
        common.set_setting("naive_datetime_binding", original_setting)
        _restore_process_timezone(monkeypatch, original_tz)


def test_none_offset_tzinfo_is_naive_for_wall_binding():
    original_setting = common.get_setting("naive_datetime_binding")
    common.set_setting("naive_datetime_binding", "wall")
    try:
        berlin = zoneinfo.ZoneInfo("Europe/Berlin")
        value = datetime(2025, 1, 1, 12, 0, 0, 250306, tzinfo=NoOffsetTZ())

        assert format_query_value(value, server_tz=berlin) == "'2025-01-01 12:00:00'"
        assert format_bind_value(value, server_tz=berlin) == "2025-01-01 12:00:00"
        assert DT64Param(value).format(berlin, top_level=True) == "2025-01-01 12:00:00.250306"
    finally:
        common.set_setting("naive_datetime_binding", original_setting)


@pytest.fixture(name="map_format")
def map_format_fixture():
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    yield
    common.set_setting("dict_parameter_format", original)


@pytest.mark.usefixtures("map_format")
@pytest.mark.parametrize(
    "value, expected",
    [
        ({"user_1": 1}, "map('user_1', 1)"),
        ({"user_1": 1, "user_2": None}, "map('user_1', 1, 'user_2', NULL)"),
        ({}, "map()"),
        ({"user_1": {"a": 1}}, "map('user_1', map('a', 1))"),
        ([{"a": 1}, {}], "[map('a', 1), map()]"),
        (({"a": [1, 2]}, "user_1"), "(map('a', [1, 2]), 'user_1')"),
    ],
)
def test_format_query_value_map_is_an_expression(value, expected):
    # In SQL text, "{" starts a query parameter, so a client-side Map must be a map() call
    assert format_query_value(value) == expected


@pytest.mark.usefixtures("map_format")
def test_finalize_query_map_in_expression_and_values():
    parameters = {"m": {"user_1": 1}}
    assert finalize_query("SELECT %(m)s", parameters) == "SELECT map('user_1', 1)"
    # The Values format types a Map literal from its column, which a map() call does not
    assert finalize_query("INSERT INTO t (m) VALUES (%(m)s)", parameters) == "INSERT INTO t (m) VALUES ({'user_1':1})"
    rows = {"m": {"user_1": 1, "user_2": None}, "e": {}, "a": [{"k": {"x": 2}}]}
    insert = "WITH 1 AS one INSERT INTO t VALUES (%(m)s, %(e)s, %(a)s)"
    assert finalize_query(insert, rows) == "WITH 1 AS one INSERT INTO t VALUES ({'user_1':1, 'user_2':NULL}, {}, [{'k':{'x':2}}])"
    assert finalize_query("INSERT INTO t VALUES (%s)", [{"user_1": 1}]) == "INSERT INTO t VALUES ({'user_1':1})"
    assert finalize_query("INSERT INTO t FORMAT Values (%(m)s)", parameters) == "INSERT INTO t FORMAT Values ({'user_1':1})"


@pytest.mark.usefixtures("map_format")
@pytest.mark.parametrize(
    "query, parameters, expected",
    [
        ("INSERT INTO t SELECT %(m)s", {"m": {"a": 1}}, "INSERT INTO t SELECT map('a', 1)"),
        (
            "INSERT INTO t SELECT * FROM values('m Map(String, UInt8)', %(m)s)",
            {"m": {"a": 1}},
            "INSERT INTO t SELECT * FROM values('m Map(String, UInt8)', map('a', 1))",
        ),
        (
            "WITH %(m)s AS x INSERT INTO t VALUES (x, %(n)s)",
            {"m": {"a": 1}, "n": {"b": 2}},
            "WITH map('a', 1) AS x INSERT INTO t VALUES (x, {'b':2})",
        ),
        (
            "WITH %s AS x INSERT INTO t (k, values) VALUES (x, %s), ('%%', %s)",
            [{"a": 1}, {"b": 2}, {}],
            "WITH map('a', 1) AS x INSERT INTO t (k, values) VALUES (x, {'b':2}), ('%', {})",
        ),
    ],
)
def test_finalize_query_map_literal_only_in_values_data(query, parameters, expected):
    # Only the VALUES data is read by the Values format; the rest of an INSERT is SQL text
    assert finalize_query(query, parameters) == expected


@pytest.mark.usefixtures("map_format")
@pytest.mark.parametrize(
    "query, expected",
    [
        ("INSERT INTO select VALUES (%(m)s)", "INSERT INTO select VALUES ({'a':1})"),
        ("INSERT INTO with (m) VALUES (%(m)s)", "INSERT INTO with (m) VALUES ({'a':1})"),
        ("INSERT INTO format.t VALUES (%(m)s)", "INSERT INTO format.t VALUES ({'a':1})"),
        ("INSERT INTO TABLE format FORMAT Values (%(m)s)", "INSERT INTO TABLE format FORMAT Values ({'a':1})"),
        ("INSERT INTO db . select VALUES (%(m)s)", "INSERT INTO db . select VALUES ({'a':1})"),
        ("INSERT INTO values SELECT %(m)s", "INSERT INTO values SELECT map('a', 1)"),
        ("INSERT INTO select.values (m) WITH %(m)s AS x SELECT x", "INSERT INTO select.values (m) WITH map('a', 1) AS x SELECT x"),
        (
            "INSERT INTO FUNCTION null('m Map(String, UInt8)') SELECT %(m)s",
            "INSERT INTO FUNCTION null('m Map(String, UInt8)') SELECT map('a', 1)",
        ),
        (
            "INSERT INTO FUNCTION null('m Map(String, UInt8)') VALUES (%(m)s)",
            "INSERT INTO FUNCTION null('m Map(String, UInt8)') VALUES ({'a':1})",
        ),
        (
            "INSERT INTO FUNCTION `null`('m Map(String, UInt8)') VALUES (%(m)s)",
            "INSERT INTO FUNCTION `null`('m Map(String, UInt8)') VALUES ({'a':1})",
        ),
        (
            "INSERT INTO FUNCTION file('f', 'Values', 'from String, m Map(String, UInt8)') PARTITION BY from VALUES ('a', %(m)s)",
            "INSERT INTO FUNCTION file('f', 'Values', 'from String, m Map(String, UInt8)') PARTITION BY from VALUES ('a', {'a':1})",
        ),
    ],
)
def test_finalize_query_reads_the_insert_target_as_a_name(query, expected):
    # Keywords are not reserved, so a table, database, function or column can be named select, with, values, format or from
    assert finalize_query(query, {"m": {"a": 1}}) == expected


@pytest.mark.usefixtures("map_format")
@pytest.mark.parametrize(
    "key",
    [
        "select",
        "with",
        "values",
        "format",
        "or",
        "`select`",
        "(select, values)",
        "a + select",
        "values.with",
        "-values",
        "a NOT IN values",
        "a IS NOT NULL AND select",
        "a IS NOT DISTINCT FROM values",
        "CASE WHEN values THEN select ELSE with END",
        "[a, values][1]",
        "a::String AS values",
        "%(k)s || values",
        "/* key */ select",
        "a > 1.",
        "a.1.values",
        "*",
        "t.*",
        "a * values",
        "a ~* values",
        "a > 1_000.",
        "* EXCEPT values",
        "* REPLACE values + 1 AS a",
    ],
)
def test_finalize_query_reads_keywords_in_the_partition_key_as_names(key):
    # PARTITION BY takes any expression, and only a word that follows a complete one can start the next clause
    parameters = {"k": "x", "m": {"a": 1}}
    insert = f"INSERT INTO FUNCTION file('f') PARTITION BY {key}"
    bound = insert.replace("%(k)s", "'x'")
    assert finalize_query(f"{insert} VALUES (%(m)s)", parameters) == f"{bound} VALUES ({{'a':1}})"
    assert (
        finalize_query(f"{insert} SETTINGS a = 1 FORMAT Values (%(m)s)", parameters) == f"{bound} SETTINGS a = 1 FORMAT Values ({{'a':1}})"
    )
    assert finalize_query(f"{insert} SELECT %(m)s", parameters) == f"{bound} SELECT map('a', 1)"
    assert finalize_query(f"{insert} WITH %(m)s AS x SELECT x", parameters) == f"{bound} WITH map('a', 1) AS x SELECT x"


@pytest.mark.usefixtures("map_format")
@pytest.mark.parametrize(
    "query",
    [
        "INSERT INTO t FROM s JOIN values('m Map(String, UInt8)', %(m)s) AS v ON 1 SELECT m",
        "INSERT INTO t (SELECT * FROM s) EXCEPT SELECT * FROM values('m Map(String, UInt8)', %(m)s)",
    ],
)
def test_finalize_query_reads_values_in_the_query_of_an_insert_as_a_table_function(query):
    assert finalize_query(query, {"m": {"a": 1}}) == query.replace("%(m)s", "map('a', 1)")


@pytest.mark.usefixtures("map_format")
def test_bind_query_with_a_binary_bind_keeps_the_values_map_literal():
    query, _ = bind_query("INSERT INTO t VALUES (%(m)s, $blob$)", {"m": {"a": 1}, "$blob$": b"13"})
    assert query == b"INSERT INTO t VALUES ({'a':1}, $blob$13$blob$)"


@pytest.mark.usefixtures("map_format")
def test_format_bind_value_map_keeps_the_text_form():
    # Server-side binding sends the Map text form, which the server parses
    assert format_bind_value({"user_1": 1}) == "{'user_1':1}"
    assert format_bind_value({}) == "{}"
    assert bind_query("SELECT {m:Map(String, UInt8)}", {"m": {"user_1": 1}})[1] == {"param_m": "{'user_1':1}"}


def test_format_query_value_json_mode_is_unchanged():
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "json")
    try:
        assert format_query_value({"user_1": 1}) == "'{\"user_1\":1}'"
        assert format_query_value({}) == "'{}'"
    finally:
        common.set_setting("dict_parameter_format", original)
