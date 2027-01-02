import os
import time
from collections.abc import Callable
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import PureWindowsPath
from zoneinfo import ZoneInfo

import pytest

from clickhouse_connect import common
from clickhouse_connect.driver import Client
from clickhouse_connect.driver._tcpasyncclient import TcpAsyncClient
from clickhouse_connect.driver._tcpclient import TcpClient
from clickhouse_connect.driver.binding import DT64Param
from clickhouse_connect.driver.exceptions import ProgrammingError

HAS_TZSET = hasattr(time, "tzset")
NON_UTC_HOST_TZ = "America/New_York"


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


def test_params(param_client: Client, call, table_context: Callable):
    result = call(param_client.query, "SELECT name, database FROM system.tables WHERE database = {db:String}", parameters={"db": "system"})
    assert result.first_item["database"] == "system"
    result = call(
        param_client.query,
        "SELECT name, {col:String} FROM system.tables WHERE table ILIKE {t:String}",
        parameters={"t": "%rr%", "col": "database"},
    )
    assert "rr" in result.first_item["name"]

    first_date = datetime.strptime("Jun 1 2005  1:33PM", "%b %d %Y %I:%M%p").replace(tzinfo=param_client.server_tz)
    second_date = datetime.strptime("Dec 25 2022  5:00AM", "%b %d %Y %I:%M%p").replace(tzinfo=param_client.server_tz)
    with table_context("test_bind_params", ["key UInt64", "dt DateTime", "value String", "t Tuple(String, String)"]):
        call(
            param_client.insert,
            "test_bind_params",
            [
                [1, first_date, "v11", ("one", "two")],
                [2, second_date, "v21", ("t1", "t2")],
                [3, datetime.now(), "v31", ("str1", "str2")],
            ],
        )
        result = call(param_client.query, "SELECT * FROM test_bind_params WHERE dt = {dt:DateTime}", parameters={"dt": second_date})
        assert result.first_item["key"] == 2
        result = call(param_client.query, "SELECT * FROM test_bind_params WHERE dt = %(dt)s", parameters={"dt": first_date})
        assert result.first_item["key"] == 1
        result = call(
            param_client.query, "SELECT * FROM test_bind_params WHERE value != %(v)s AND value like '%%1'", parameters={"v": "v11"}
        )
        assert result.row_count == 2
        result = call(param_client.query, "SELECT * FROM test_bind_params WHERE value IN %(tp)s", parameters={"tp": ("v18", "v31")})
        assert result.first_item["key"] == 3

    result = call(
        param_client.query, "SELECT number FROM numbers(10) WHERE {n:Nullable(String)} IS NULL", parameters={"n": None}
    ).result_rows
    assert len(result) == 10

    date_params = [date(2023, 6, 1), date(2023, 8, 5)]
    result = call(param_client.query, "SELECT {l:Array(Date)}", parameters={"l": date_params}).first_row
    assert date_params == result[0]

    dt_params = [datetime(2023, 6, 1, 7, 40, 2), datetime(2023, 8, 17, 20, 0, 10)]
    result = call(param_client.query, "SELECT {l:Array(DateTime)}", parameters={"l": dt_params}).first_row
    assert dt_params == result[0]

    num_array_params = [2.5, 5.3, 7.4]
    result = call(param_client.query, "SELECT {l:Array(Float64)}", parameters={"l": num_array_params}).first_row
    assert num_array_params == result[0]
    result = call(param_client.query, "SELECT %(l)s", parameters={"l": num_array_params}).first_row
    assert num_array_params == result[0]

    tp_params = ("str1", "str2")
    result = call(param_client.query, "SELECT %(tp)s", parameters={"tp": tp_params}).first_row
    assert tp_params == result[0]

    num_params = {"p_0": 2, "p_1": 100523.55}
    result = call(param_client.query, "SELECT %(p_0)d < %(p_1)f", parameters=num_params)
    assert result.first_row[0] == 1


def test_path_params(param_client: Client, call):
    path = PureWindowsPath("C:\\tmp\\user_1's dir")
    assert call(param_client.query, "SELECT %s", parameters=[path]).first_row[0] == str(path)
    assert call(param_client.query, "SELECT {v:String}", parameters={"v": path}).first_row[0] == str(path)


def test_datetime_64_params(param_client: Client, call):
    dt_values = [datetime(2023, 6, 1, 7, 40, 2, 250306), datetime(2023, 8, 17, 20, 0, 10, 777722)]
    dt_params = {f"d{ix}": DT64Param(v) for ix, v in enumerate(dt_values)}
    result = call(param_client.query, "SELECT {d0:DateTime64(3)}, {d1:Datetime64(9)}", parameters=dt_params).first_row
    assert result[0] == dt_values[0].replace(microsecond=250000)
    assert result[1] == dt_values[1]

    result = call(param_client.query, "SELECT {a1:Array(DateTime64(6))}", parameters={"a1": [dt_params["d0"], dt_params["d1"]]}).first_row
    assert result[0] == dt_values

    dt_params = {f"d{ix}_64": v for ix, v in enumerate(dt_values)}
    result = call(param_client.query, "SELECT {d0:DateTime64(3)}, {d1:Datetime64(9)}", parameters=dt_params).first_row
    assert result[0] == dt_values[0].replace(microsecond=250000)
    assert result[1] == dt_values[1]

    result = call(param_client.query, "SELECT {a1:Array(DateTime64(6))}", parameters={"a1_64": dt_values}).first_row
    assert result[0] == dt_values

    dt_params = [DT64Param(v) for v in dt_values]
    result = call(param_client.query, "SELECT %s as string, toDateTime64(%s,6) as dateTime", parameters=dt_params).first_row
    assert result == ("2023-06-01 07:40:02.250306", dt_values[1])

    result = call(
        param_client.query, "SELECT {d0:DateTime64(6)}, {d1:DateTime64(9)}", parameters={"d0": dt_values[0], "d1": dt_values[1]}
    ).first_row
    assert result[0] == dt_values[0]
    assert result[1] == dt_values[1]

    result = call(param_client.query, "SELECT {a1:Array(DateTime64(6))}", parameters={"a1": dt_values}).first_row
    assert result[0] == dt_values


@pytest.mark.parametrize(
    "type_hint, value, expected",
    [
        ("Tuple(a DateTime64(6), b Int32)", (datetime(2024, 1, 2, 3, 4, 5, 123456), 1), "('2024-01-02 03:04:05.123456',1)"),
        (
            "Tuple(a DateTime64(6, 'Asia/Tokyo'))",
            (datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc),),
            "('2024-01-02 12:04:05.123456')",
        ),
        (
            "Tuple(a DateTime64(6, 'Asia/Tokyo'))",
            (DT64Param(datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc)),),
            "('2024-01-02 12:04:05.123456')",
        ),
        (
            "Tuple(a DateTime64(6, 'Asia/Tokyo'), b DateTime64(6, 'UTC'))",
            (datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc),) * 2,
            "('2024-01-02 12:04:05.123456','2024-01-02 03:04:05.123456')",
        ),
        ("Nested(a DateTime64(6))", [(datetime(2024, 1, 2, 3, 4, 5, 123456),)], "[('2024-01-02 03:04:05.123456')]"),
        ("Variant(DateTime64(6), String)", datetime(2024, 1, 2, 3, 4, 5, 123456), "2024-01-02 03:04:05.123456"),
    ],
)
def test_datetime64_params_in_containers(param_client: Client, call, type_hint, value, expected):
    result = call(param_client.query, f"SELECT toString({{p:{type_hint}}})", parameters={"p": value})
    assert result.first_row[0] == expected


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other_type", ["String", "Enum8('datetime' = 1)", "Tuple(last_datetime String)"])
def test_datetime64_variant_single_alternative(param_client: Client, call, reverse, other_type):
    alternatives = ["DateTime64(6, 'Asia/Tokyo')", other_type]
    if reverse:
        alternatives.reverse()
    type_hint = f"Variant({', '.join(alternatives)})"
    value = datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc)
    query = (
        "SELECT variantType(v), toUnixTimestamp64Micro(variantElement(v, 'DateTime64(6, \\'Asia/Tokyo\\')')) "
        f"FROM (SELECT {{p:{type_hint}}} AS v)"
    )
    result = call(param_client.query, query, parameters={"p": value})
    assert result.first_row == ("DateTime64(6, 'Asia/Tokyo')", 1704164645123456)


def test_datetime64_params_in_map(param_client: Client, call):
    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    try:
        value = {"k": datetime(2024, 1, 2, 3, 4, 5, 123456)}
        result = call(param_client.query, "SELECT toString({p:Map(String, DateTime64(6))})", parameters={"p": value})
    finally:
        common.set_setting("dict_parameter_format", original)
    assert result.first_row[0] == "{'k':'2024-01-02 03:04:05.123456'}"


def test_pyformat_64_datetime_params(param_client: Client, call):
    parameters = {f"stamp_{index}": datetime(2026, 1, 1, 12, 0, index % 60, 250306) for index in range(1, 65)}
    query = "SELECT " + ", ".join(f"%({name})s" for name in parameters)
    result = call(param_client.query, query, parameters=parameters)
    assert result.first_row == tuple(value.strftime("%Y-%m-%d %H:%M:%S") for value in parameters.values())


@pytest.mark.parametrize(
    "query",
    [
        "SELECT %(dt)s, '%%(dt_64)s'",
        "SELECT toString({dt:DateTime64(6)}), '%(dt_64)s'",
    ],
    ids=["client-side", "server-side"],
)
def test_datetime_precision_hint_with_pyformat_literal(param_client: Client, call, query):
    stamp = datetime(2026, 1, 1, 12, 0, 0, 250306)
    result = call(param_client.query, query, parameters={"dt_64": stamp})
    assert result.first_row == ("2026-01-01 12:00:00.250306", "%(dt_64)s")


@pytest.mark.skipif(not HAS_TZSET, reason="time.tzset is required")
def test_naive_datetime_wall_binding_live(param_client: Client, call, monkeypatch):
    original_tz = _force_process_timezone(monkeypatch, NON_UTC_HOST_TZ)
    original_setting = common.get_setting("naive_datetime_binding")
    common.set_setting("naive_datetime_binding", "wall")
    try:
        naive = datetime(2025, 1, 1, 12, 0, 0, 250306)
        dt = naive.replace(microsecond=0)
        query = "SELECT {dt:DateTime('UTC')}, {dt64:DateTime64(6, 'UTC')}, {items:Array(Tuple(DateTime('UTC'), DateTime64(6, 'UTC')))}"
        row = call(
            param_client.query,
            query,
            parameters={"dt": dt, "dt64": naive, "items": [(dt, naive)]},
            query_tz="UTC",
        ).first_row
        assert row == (dt, naive, [(dt, naive)])

        row = call(
            param_client.query,
            "SELECT toString({dt:DateTime}), formatDateTime({dt_berlin:DateTime('Europe/Berlin')}, '%F %T', 'Europe/Berlin')",
            parameters={"dt": dt, "dt_berlin": dt},
            query_tz="UTC",
        ).first_row
        assert row == ("2025-01-01 12:00:00", "2025-01-01 12:00:00")
    finally:
        common.set_setting("naive_datetime_binding", original_setting)
        _restore_process_timezone(monkeypatch, original_tz)


@pytest.mark.parametrize("name", ["id$x", "$x", "id$", "a$$b", "$1", "13_", "$x$", "foo$x$bar"])
def test_dollar_in_param_name(param_client: Client, call, name):
    # These names each lex as one ASCII BareWord when used once in the query.
    result = call(param_client.query, f"SELECT {{{name}:Int32}} AS v", parameters={name: 13}).first_row
    assert result[0] == 13


def test_dollar_in_param_name_keeps_datetime64_precision(param_client: Client, call):
    # The type hint is keyed by the captured placeholder name, so a missed capture drops precision.
    dt = datetime(2023, 6, 1, 7, 40, 2, 250306)
    result = call(
        param_client.query,
        "SELECT {t$x:DateTime64(6)} AS t, {a:Int32} AS a",
        parameters={"t$x": dt, "a": 79},
    ).first_row
    assert result == (dt, 79)


def test_dollar_delimited_param_name_uses_form_encoding(param_client: Client, call):
    value = "x" * 5000
    result = call(param_client.query, "SELECT length({$x$:String})", parameters={"$x$": value}).first_row[0]
    assert result == len(value)


def test_non_binary_value_for_raw_binary_marker_raises(param_client: Client, call):
    with pytest.raises(ProgrammingError, match="must be a buffer value"):
        call(param_client.query, "SELECT $x$ AS v", parameters={"$x$": 13})


def test_server_bind_between_repeated_binary_markers(param_client: Client, call):
    row = call(
        param_client.query,
        "SELECT $x$ AS v1, {a:Int32} AS a, $x$ AS v2",
        parameters={"$x$": b"user_1", "a": 13},
    ).first_row
    assert row == ("user_1", 13, "user_1")


def test_binary_marker_in_client_bound_value_is_data(param_client: Client, call):
    row = call(
        param_client.query,
        "SELECT %(a)s AS a, $x$ AS v",
        parameters={"a": "$x$", "$x$": b"user_2's"},
    ).first_row
    assert row == ("$x$", "user_2's")


@pytest.mark.parametrize(
    "query, parameters, expected",
    [
        (
            "SELECT t.$x$ FROM (SELECT CAST(tuple(13), 'Tuple(user_1 Int32)') AS t)",
            {"$x$": b"user_1"},
            [(13,)],
        ),
        (
            "SELECT {p:Enum8('$x$'=1)}",
            {"p": "$x$", "$x$": b"'=1)}, 2 AS w --"},
            [("$x$",)],
        ),
    ],
    ids=["tuple_access", "placeholder_type"],
)
def test_binary_marker_uses_sql_token_boundaries(param_client: Client, call, query, parameters, expected):
    assert call(param_client.query, query, parameters=parameters).result_rows == expected


@pytest.mark.parametrize(
    "name, value",
    [
        ("$x$", b"user_1$x$user_2"),
        ("$x$", b"user_1$x$"),
        ("$x$", b"user_1$x"),
        ("$$", b"user_1$$user_2"),
        ("$$", b"user_1$"),
    ],
)
def test_binary_bind_value_with_its_tag_raises(param_client: Client, call, name, value):
    with pytest.raises(ProgrammingError, match="ends the heredoc"):
        call(param_client.query, f"SELECT {name} AS v", parameters={name: value})


@pytest.mark.parametrize("value", [b"user_1$", b"$xuser_1", b"a$y$b", b"user_1'\\\x00user_2"])
def test_binary_bind_value_with_tag_like_text_is_kept(param_client: Client, call, value):
    row = call(param_client.query, "SELECT $x$ AS v", parameters={"$x$": value}).first_row
    assert row == (value.decode(),)


@pytest.mark.parametrize(
    "query, text",
    [
        ("SELECT $x$ AS v -- $x$\n", ()),
        ("SELECT $x$ AS v /* $x$ */", ()),
        ("SELECT '$x$' AS n, $x$ AS v", ("$x$",)),
        ("SELECT $$ $x$ $$ AS n, $x$ AS v", (" $x$ ",)),
        ("SELECT 13 AS $y$, $x$ AS v", (13,)),
    ],
    ids=["line_comment", "block_comment", "string", "heredoc", "after_open_heredoc_tag"],
)
def test_binary_marker_inside_other_token_is_text(param_client: Client, call, query, text):
    value = b"user_2's $$ */\n"
    row = call(param_client.query, query, parameters={"$x$": value}).first_row
    assert row == (*text, value.decode())


@pytest.mark.parametrize(
    "query, parameters, name, row",
    [
        ("SELECT 13 AS a$x$", {"$x$": b"user_2"}, "a$x$", (13,)),
        ("SELECT %(a)sAS$x$", {"a": "user_1", "$x$": b"user_2"}, "AS$x$", ("user_1",)),
    ],
    ids=["bareword", "word_after_placeholder"],
)
def test_binary_marker_inside_bareword_is_text(param_client: Client, call, query, parameters, name, row):
    result = call(param_client.query, query, parameters=parameters)
    assert result.column_names == (name,)
    assert result.result_rows == [row]


class ParamEnum(Enum):
    LABEL = "user_1's"
    CODE = 13
    DAY = date(2023, 6, 1)


def test_server_bind_enum_values(param_client: Client, call):
    query = "SELECT {s:String}, {e:Enum8('user_1''s' = 1)}, {i:Int32}, {d:Date}, {a:Array(String)}, {t:Tuple(Date, Int32)}"
    values = {
        "s": ParamEnum.LABEL,
        "e": ParamEnum.LABEL,
        "i": ParamEnum.CODE,
        "d": ParamEnum.DAY,
        "a": [ParamEnum.LABEL],
        "t": (ParamEnum.DAY, ParamEnum.CODE),
    }
    expected = ("user_1's", "user_1's", 13, date(2023, 6, 1), ["user_1's"], (date(2023, 6, 1), 13))
    assert call(param_client.query, query, parameters=values).first_row == expected
    # The same values without the Enum wrapper give the same result
    plain = dict(zip(values, expected))
    assert call(param_client.query, query, parameters=plain).first_row == expected


def test_decoy_placeholder_with_escaped_percent_literal(param_client: Client, call):
    row = call(param_client.query, "SELECT '{a:String}', '100%%$'", parameters={"a": "user_1"}).first_row
    assert row == ("{a:String}", "100%$")


@pytest.mark.parametrize(
    "query",
    [
        "WITH '{p:String}' AS unused SELECT %(a)s",
        r"WITH 'it\'s {p:String}' AS unused SELECT %(a)s",
        "WITH 'it''s {p:String}' AS unused SELECT %(a)s",
        "SELECT %(a)s AS `{p:String}`",
        'SELECT %(a)s AS "{p:String}"',
        "SELECT /* {p:String} */ %(a)s",
        "SELECT /* outer /* {p:String} */ outer */ %(a)s",
        "SELECT -- {p:String}\n %(a)s",
        "SELECT // {p:String}\n %(a)s",
        "SELECT # {p:String}\n %(a)s",
        "SELECT #!{p:String}\n %(a)s",
        "WITH $${p:String}$$ AS unused SELECT %(a)s",
        "WITH $tag${p:String}$tag$ AS unused SELECT %(a)s",
        "WITH $1${p:String}$1$ AS unused SELECT %(a)s",
    ],
)
@pytest.mark.parametrize("method", ["query", "command", "raw_query"])
def test_decoy_placeholder_with_client_side_binding(param_client: Client, call, query, method):
    if method == "raw_query" and isinstance(param_client, (TcpClient, TcpAsyncClient)):
        pytest.skip("Raw queries are unavailable over TCP")
    kwargs = {"fmt": "TabSeparated"} if method == "raw_query" else {}
    result = call(getattr(param_client, method), query, parameters={"a": 13}, **kwargs)
    if method == "query":
        assert result.first_row == (13,)
    elif method == "command":
        assert result == 13
    else:
        assert result == b"13\n"


def test_dollar_delimited_str_param_binds(param_client: Client, call):
    result = call(param_client.query, "SELECT {$x$:String} AS v", parameters={"$x$": "user_1"}).first_row
    assert result[0] == "user_1"


def test_repeated_dollar_delimited_placeholder_raises(param_client: Client, call):
    with pytest.raises(ProgrammingError, match="can appear only once"):
        call(param_client.query, "SELECT {$x$:Int32} + {$x$:Int32}", parameters={"$x$": 13})


def test_dollar_delimited_substring_does_not_conflict(param_client: Client, call):
    row = call(
        param_client.query,
        "SELECT {foo$x$bar:Int32}, {$x$:Int32}",
        parameters={"foo$x$bar": 79, "$x$": 13},
    ).first_row
    assert row == (79, 13)


def test_null_in_containers(param_client: Client, call):
    result = call(
        param_client.query,
        "SELECT {t:Tuple(String, Nullable(String), Int32)}",
        parameters={"t": ("user_1", None, 79)},
    ).first_row
    assert result[0] == ("user_1", None, 79)

    result = call(
        param_client.query,
        "SELECT {a:Array(Nullable(String))}",
        parameters={"a": ["user_1", None]},
    ).first_row
    assert result[0] == ["user_1", None]

    result = call(
        param_client.query,
        "SELECT {a:Array(Tuple(String, Nullable(String)))}",
        parameters={"a": [("user_1", None)]},
    ).first_row
    assert result[0] == [("user_1", None)]

    original = common.get_setting("dict_parameter_format")
    common.set_setting("dict_parameter_format", "map")
    try:
        result = call(
            param_client.query,
            "SELECT {m:Map(String, Nullable(String))}",
            parameters={"m": {"user_1": None}},
        ).first_row
        assert result[0] == {"user_1": None}
    finally:
        common.set_setting("dict_parameter_format", original)


# The two instants of the wall clock 2024-10-27 02:30 in Europe/Berlin (+02:00, then +01:00).
BERLIN_REPEATED_HOUR = (datetime(2024, 10, 27, 0, 30, tzinfo=timezone.utc), datetime(2024, 10, 27, 1, 30, tzinfo=timezone.utc))
BERLIN_REPEATED_HOUR_UNIX = [1729989000, 1729992600]


@pytest.mark.parametrize(
    "type_hint",
    [
        "DateTime('Europe/Berlin')",
        "Nullable(DateTime('Europe/Berlin'))",
        "DateTime64(3, 'Europe/Berlin')",
    ],
)
def test_datetime_params_in_repeated_hour(param_client: Client, call, type_hint):
    query = f"SELECT toUnixTimestamp({{p:{type_hint}}})"
    got = [call(param_client.query, query, parameters={"p": value}).first_row[0] for value in BERLIN_REPEATED_HOUR]
    assert got == BERLIN_REPEATED_HOUR_UNIX


def test_datetime_array_param_in_repeated_hour(param_client: Client, call):
    query = "SELECT arrayMap(x -> toUnixTimestamp(x), {p:Array(DateTime('Europe/Berlin'))})"
    result = call(param_client.query, query, parameters={"p": list(BERLIN_REPEATED_HOUR)})
    assert result.first_row[0] == BERLIN_REPEATED_HOUR_UNIX


def test_datetime64_param_in_repeated_hour_keeps_fraction(param_client: Client, call):
    value = BERLIN_REPEATED_HOUR[1].replace(microsecond=250000)
    result = call(param_client.query, "SELECT toUnixTimestamp64Milli({p:DateTime64(3, 'Europe/Berlin')})", parameters={"p": value})
    assert result.first_row[0] == 1729992600250


def test_datetime_param_in_new_york_repeated_hour(param_client: Client, call):
    # The two instants of the wall clock 2024-11-03 01:30 in America/New_York.
    values = (datetime(2024, 11, 3, 5, 30, tzinfo=timezone.utc), datetime(2024, 11, 3, 6, 30, tzinfo=timezone.utc))
    query = "SELECT toUnixTimestamp({p:DateTime('America/New_York')})"
    got = [call(param_client.query, query, parameters={"p": value}).first_row[0] for value in values]
    assert got == [1730611800, 1730615400]


def test_datetime_command_param_in_repeated_hour(param_client: Client, call):
    query = "SELECT toUnixTimestamp({p:DateTime('Europe/Berlin')})"
    got = [int(call(param_client.command, query, parameters={"p": value})) for value in BERLIN_REPEATED_HOUR]
    assert got == BERLIN_REPEATED_HOUR_UNIX


def test_insert_values_param_in_repeated_hour(param_client: Client, call, table_context: Callable):
    with table_context("test_repeated_hour_params", ["key UInt32", "dt DateTime('Europe/Berlin')"]):
        for key, value in zip((13, 79), BERLIN_REPEATED_HOUR):
            call(
                param_client.command,
                "INSERT INTO test_repeated_hour_params VALUES ({key:UInt32}, {dt:DateTime('Europe/Berlin')})",
                parameters={"key": key, "dt": value},
            )
        result = call(param_client.query, "SELECT key, toUnixTimestamp(dt) FROM test_repeated_hour_params ORDER BY key")
        assert result.result_rows == [(13, 1729989000), (79, 1729992600)]


def test_datetime64_param_in_repeated_hour_before_1970(param_client: Client, call):
    # 1960-10-30 01:30:00.5 EST, the second instant of that wall clock in America/New_York.
    value = datetime(1960, 10, 30, 1, 30, 0, 500000, tzinfo=ZoneInfo("America/New_York"), fold=1)
    query = "SELECT toUnixTimestamp64Micro({p:DateTime64(6, 'America/New_York')})"
    result = call(param_client.query, query, parameters={"p": value})
    assert result.first_row[0] == -289416599500000
