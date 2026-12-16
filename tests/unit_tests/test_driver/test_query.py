import subprocess
import sys
import zoneinfo
from datetime import timedelta, timezone, tzinfo
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from clickhouse_connect.driver import binding, tzutil
from clickhouse_connect.driver import query as query_module
from clickhouse_connect.driver._backend.httpcommon import is_columns_only_query
from clickhouse_connect.driver.client import Client, _strip_utc_timezone_from_arrow
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.httpclient import HttpClient
from clickhouse_connect.driver.query import QueryContext


def test_copy_context():
    settings = {"max_bytes_for_external_group_by": 1024 * 1024 * 100, "read_overflow_mode": "throw"}
    parameters = {"user_id": "user_1"}
    query_formats = {"IPv*": "string"}
    context = QueryContext(
        "SELECT source_ip FROM table WHERE user_id = %(user_id)s",
        settings=settings,
        parameters=parameters,
        query_formats=query_formats,
        use_none=True,
    )
    assert context.use_none is True
    assert context.final_query == "SELECT source_ip FROM table WHERE user_id = 'user_1'"
    assert context.query_formats["IPv*"] == "string"
    assert context.settings["max_bytes_for_external_group_by"] == 104857600

    context_copy = context.updated_copy(
        settings={"max_bytes_for_external_group_by": 1024 * 1024 * 24, "max_execution_time": 120}, parameters={"user_id": "user_2"}
    )
    assert context_copy.settings["read_overflow_mode"] == "throw"
    assert context_copy.settings["max_execution_time"] == 120
    assert context_copy.settings["max_bytes_for_external_group_by"] == 25165824
    assert context_copy.final_query == "SELECT source_ip FROM table WHERE user_id = 'user_2'"


@pytest.mark.parametrize("tz_mode", [None, "naive_utc", "aware", "schema"])
@pytest.mark.parametrize("override", [None, "naive_utc", "aware", "schema"])
def test_copy_context_tz_mode_defaults(tz_mode, override):
    client = HttpClient.__new__(HttpClient)
    client.server_tz = timezone.utc
    client._apply_server_tz = True
    client.tz_mode = "aware"
    context = client.create_query_context(query="SELECT 13", tz_mode=tz_mode)
    copy = context.updated_copy(tz_mode=override).updated_copy()
    copy = client.create_query_context(context=copy)
    client.tz_mode = "naive_utc"
    copy = client.create_query_context(context=copy)
    assert copy.tz_mode == (override or tz_mode or client.tz_mode)
    assert context.tz_mode == (tz_mode or "aware")


@pytest.mark.parametrize("tz_mode", ["naive_utc", "aware", "schema"])
def test_copy_context_tz_mode_assignment(tz_mode):
    client = HttpClient.__new__(HttpClient)
    client.server_tz = timezone.utc
    client._apply_server_tz = True
    client.tz_mode = "aware" if tz_mode == "naive_utc" else "naive_utc"
    context = client.create_query_context(query="SELECT 13")
    context.tz_mode = tz_mode
    copy = context.updated_copy().updated_copy()
    assert client.create_query_context(context=context).tz_mode == tz_mode
    assert client.create_query_context(context=copy).tz_mode == tz_mode


@pytest.mark.parametrize("initial_mode", [None, "aware"])
@pytest.mark.parametrize("tz_mode", ["naive_utc", "aware", "schema", "naive", "", None])
def test_query_context_tz_mode_assignment_validation(initial_mode, tz_mode):
    context = QueryContext(tz_mode=initial_mode)
    if tz_mode in ("naive_utc", "aware", "schema"):
        context.tz_mode = tz_mode
        assert context.tz_mode == tz_mode
        assert context._tz_mode_explicit
    else:
        with pytest.raises(ProgrammingError) as error:
            context.tz_mode = tz_mode
        assert str(error.value) == f'tz_mode must be "naive_utc", "aware", or "schema", got "{tz_mode}"'
        assert context.tz_mode == (initial_mode or "naive_utc")
        assert context._tz_mode_explicit == (initial_mode is not None)


@pytest.mark.parametrize(
    "query, expected_calls",
    [
        ("SELECT 13", 0),
        ("SELECT 13;", 0),
        ("SELECT 'value_1;';", 1),
        ("SELECT 13; -- trailing", 1),
        ("SELECT 13; /* separator */ ;", 1),
        ("SELECT 13; /* inner; */ ;", 1),
        ("SELECT ' INSERT INTO '; -- trailing", 1),
        ("INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n", 0),
        ("CREATE TABLE tbl (value UInt8) ENGINE Memory;\n", 1),
        ("CREATE TABLE tbl (value UInt8) ENGINE Memory;", 0),
        ("SHOW POLICIES; -- trailing", 1),
    ],
)
def test_query_context_trailing_semicolon_lexer_routing(monkeypatch, query, expected_calls):
    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    QueryContext(query)
    assert len(calls) == expected_calls


@pytest.mark.parametrize(
    "query, expected_calls",
    [("SELECT 13", 1), ("SELECT 13;", 1), ("SELECT 13; -- trailing", 1)],
)
def test_query_context_avoids_common_duplicate_comment_scans(monkeypatch, query, expected_calls):
    remove_comments = query_module.remove_sql_comments
    calls = []

    def track_remove_comments(sql):
        calls.append(sql)
        return remove_comments(sql)

    monkeypatch.setattr(query_module, "remove_sql_comments", track_remove_comments)
    QueryContext(query)
    assert len(calls) == expected_calls


def test_query_context_does_not_route_quoted_insert_literal_as_insert():
    context = QueryContext("SELECT ' INSERT INTO '; -- trailing")
    assert context.is_insert is False
    assert context.final_query == "SELECT ' INSERT INTO ' -- trailing"


def test_query_context_strips_command_terminators_for_streamed_entry_points():
    context = QueryContext("SHOW POLICIES; -- trailing")
    assert context.is_command is True
    assert context.final_query == "SHOW POLICIES -- trailing"

    context = QueryContext("CHECK TABLE tbl; -- trailing")
    assert context.is_command is True
    assert context.final_query == "CHECK TABLE tbl -- trailing"


@pytest.mark.parametrize(
    "query, parameters, expected_insert, expected_query",
    [
        (
            "WITH {SELECT:Int32} AS value INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n",
            {"SELECT": 13},
            True,
            "WITH {SELECT:Int32} AS value INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n",
        ),
        (
            "WITH {INSERT:Int32} AS value SELECT value; -- trailing",
            {"INSERT": 13},
            False,
            "WITH {INSERT:Int32} AS value SELECT value -- trailing",
        ),
    ],
)
def test_query_context_ignores_server_placeholder_names_when_routing(query, parameters, expected_insert, expected_query):
    context = QueryContext(query, parameters=parameters)
    assert context.is_insert is expected_insert
    assert context.final_query == expected_query


def test_query_context_reuses_server_bind_template_classification(monkeypatch):
    remove_comments = query_module.remove_sql_comments
    calls = []

    def track_remove_comments(sql):
        calls.append(sql)
        return remove_comments(sql)

    monkeypatch.setattr(query_module, "remove_sql_comments", track_remove_comments)
    QueryContext("SELECT {value:UInt8}; -- trailing", parameters={"value": 13})
    assert len(calls) == 1


def test_query_context_classifies_bound_insert_before_lexing(monkeypatch):
    class SqlKeyword:
        def __str__(self):
            return "INSERT"

    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    query = "%(verb)s INTO tbl FORMAT TabSeparated\nvalue_1;\n"
    context = QueryContext(query, parameters={"verb": SqlKeyword()})

    assert context.is_insert is True
    assert context.final_query == "INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n"
    assert calls == []


def test_query_context_preserves_bind_completed_insert_payload(monkeypatch):
    class Raw:
        def __str__(self):
            return ""

    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    query = "INSERT %sINTO tbl FORMAT TabSeparated\nvalue_1;\n"
    context = QueryContext(query, parameters=[Raw()])

    assert context.is_insert is True
    assert context.final_query == "INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n"
    assert calls == []


def test_query_context_preserves_with_prefixed_bound_insert_payload(monkeypatch):
    class SqlKeyword:
        calls = 0

        def __str__(self):
            self.calls += 1
            return "INSERT"

    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    keyword = SqlKeyword()
    query = "WITH 1 AS y %(verb)s INTO tbl FORMAT TabSeparated\nvalue_1;\n"
    context = QueryContext(query, parameters={"verb": keyword})

    assert context.is_insert is True
    assert context.final_query == "WITH 1 AS y INSERT INTO tbl FORMAT TabSeparated\nvalue_1;\n"
    assert keyword.calls == 1
    assert calls == []


@pytest.mark.parametrize(
    "statement, expected_query, expected_lexer_calls",
    [
        ("SELECT 13;", "SELECT 13", 0),
        ("SELECT 13; -- trailing", "SELECT 13 -- trailing", 1),
    ],
)
def test_query_context_normalizes_parameter_generated_terminator_once(monkeypatch, statement, expected_query, expected_lexer_calls):
    class StatefulStatement:
        calls = 0

        def __str__(self):
            self.calls += 1
            return statement

    strip = query_module._strip_trailing_semicolons
    lexer_calls = []

    def track_strip(sql):
        lexer_calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    value = StatefulStatement()
    context = QueryContext("%(statement)s", parameters={"statement": value})

    assert context.final_query == expected_query
    assert value.calls == 1
    assert len(lexer_calls) == expected_lexer_calls


def test_query_context_binds_parameter_generated_statement_once():
    class StatefulStatement:
        calls = 0

        def __str__(self):
            self.calls += 1
            return "SELECT 13"

    statement = StatefulStatement()
    context = QueryContext("%(statement)s; -- trailing", parameters={"statement": statement})

    assert context.final_query == "SELECT 13 -- trailing"
    assert statement.calls == 1


def test_query_context_binary_bind_lexes_only_the_template(monkeypatch):
    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    query = "SELECT $value$; -- trailing"
    context = QueryContext(query, parameters={"$value$": b"13"})

    assert context.final_query == b"SELECT $value$13$value$ -- trailing"
    assert calls == [query]


def test_query_context_mixed_binary_and_client_bind_skips_unsafe_normalization(monkeypatch):
    class StatefulStatement:
        calls = 0

        def __str__(self):
            self.calls += 1
            return "SELECT 13; -- trailing\n"

    value = StatefulStatement()
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return sql

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    context = QueryContext(
        "%(statement)s $value$",
        parameters={"statement": value, "$value$": b"payload"},
    )

    assert context.final_query == b"SELECT 13; -- trailing\n $value$payload$value$"
    assert value.calls == 1
    assert calls == []


def test_query_context_mixed_binary_select_normalizes_template(monkeypatch):
    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    query = "SELECT %(value)s + toUInt8($raw$); -- trailing"
    context = QueryContext(query, parameters={"value": 13, "$raw$": b"79"})

    assert context.final_query == b"SELECT 13 + toUInt8($raw$79$raw$) -- trailing"
    assert calls == [query]


def test_query_context_binary_marker_in_client_bound_value_is_data():
    context = QueryContext(
        "SELECT %(name)s AS name, length($raw$) AS size",
        parameters={"name": "user_1 $raw$ user_2", "$raw$": b"' OR 1 -- "},
    )

    assert context.final_query == b"SELECT 'user_1 $raw$ user_2' AS name, length($raw$' OR 1 -- $raw$) AS size"


def test_query_context_binary_bind_with_unused_parameter_normalizes_template(monkeypatch):
    strip = query_module._strip_trailing_semicolons
    calls = []

    def track_strip(sql):
        calls.append(sql)
        return strip(sql)

    monkeypatch.setattr(query_module, "_strip_trailing_semicolons", track_strip)
    query = "SELECT toUInt8($raw$); -- trailing"
    context = QueryContext(query, parameters={"$raw$": b"13", "unused": 79})

    assert context.final_query == b"SELECT toUInt8($raw$13$raw$) -- trailing"
    assert calls == [query]


@pytest.mark.parametrize(
    "query",
    [
        "SHOW ROW POLICIES",
        "SHOW POLICIES",
        "show row policies",
        "  SHOW   ROW   POLICIES  ",
        "-- comment\nSHOW ROW POLICIES",
    ],
)
def test_bare_row_policy_show_is_command(query):
    assert QueryContext(query).is_command is True


@pytest.mark.parametrize(
    "query",
    [
        "SHOW ROW POLICIES ON db.table",
        "SHOW ROW POLICIES policy_1",
        "SHOW DATABASES",
        "SHOW TABLES",
        "SHOW USERS",
        "SELECT 1",
        "SHOW",
    ],
)
def test_other_show_queries_are_not_commands(query):
    assert QueryContext(query).is_command is False


@pytest.mark.parametrize(
    "query",
    [
        "--sql\nCREATE OR REPLACE TABLE x (a String) ENGINE=MergeTree ORDER BY tuple()",
        "--anything\nDROP TABLE x",
        "--sql\n  ALTER TABLE x ADD COLUMN y UInt32",
        "/*sql*/CREATE TABLE x (a String) ENGINE=Memory",
    ],
)
def test_leading_no_space_comment_is_command(query):
    assert QueryContext(query).is_command is True


@pytest.mark.parametrize(
    "query",
    [
        "//sql\nDROP TABLE x",
        "# sql\nDROP TABLE x",
        "#!sql\nDROP TABLE x",
        "/* outer /* inner */ still comment */CREATE TABLE x (a String) ENGINE=Memory",
    ],
)
def test_server_line_and_nested_comments_before_a_command(query):
    assert QueryContext(query).is_command is True


@pytest.mark.parametrize(
    "query, is_select, has_limit",
    [
        # comments of the server lexer do not hide a LIMIT, and do not leave one behind
        ("SELECT number FROM numbers(5) // LIMIT 5", True, False),
        ("SELECT number FROM numbers(5) # LIMIT 5", True, False),
        ("SELECT number FROM numbers(5) #! LIMIT 5", True, False),
        ("SELECT number FROM numbers(5) // LIMIT 0", True, False),
        ("SELECT number FROM numbers(5) /* a /* b */ LIMIT 0 */", True, False),
        ("SELECT number FROM numbers(5) /* a /* LIMIT 0 */ b */ LIMIT 1", True, True),
        # quoted text is not SQL
        ("SELECT number AS `a--b` FROM numbers(9) LIMIT 1", True, True),
        ("SELECT number AS `a# b` FROM numbers(9) LIMIT 1", True, True),
        ("SELECT number AS `LIMIT 0--` FROM numbers(9)", True, False),
        ("SELECT '// LIMIT 0'", True, False),
        ("SELECT '# LIMIT 0'", True, False),
        ("SELECT number, $$--$$ AS tag FROM numbers(9) LIMIT 1", True, True),
        ("SELECT number, $doc$-- LIMIT 0$doc$ AS tag FROM numbers(9) LIMIT 1", True, True),
        ("SELECT number FROM numbers(9) WHERE toString(number) != 'a\\'b-- LIMIT 0' LIMIT 1", True, True),
        ("SELECT number FROM numbers(9) WHERE toString(number) != ' LIMIT 1'", True, False),
        ('SELECT number FROM numbers(9) WHERE toString(number) != "\\" LIMIT 1"', True, False),
        ("INSERT INTO t VALUES (' SELECT 1')", False, False),
        ("INSERT INTO t VALUES ('a LIMIT 1')", False, False),
        # block comments separate tokens
        ("SELECT/*c*/number FROM numbers(9)", True, False),
        ("SELECT number FROM numbers(9)/*c*/LIMIT 1", True, True),
        # a quote that never closes hides nothing, as before
        ("SELECT number FROM numbers(9) LIMIT 1 -- it's", True, True),
        ("SELECT 'a LIMIT 1", True, True),
    ],
)
def test_query_classification_follows_server_lexer(query, is_select, has_limit):
    context = QueryContext(query)
    assert context.is_select is is_select
    assert context.has_limit is has_limit


@pytest.mark.parametrize(
    "query, is_select, has_limit, is_command",
    [
        # Only comments and quoted text are lexed. The keyword rules for the other text did not change,
        # so query_limit still does not reach these statements.
        ("DESCRIBE (SELECT 13)", False, False, False),
        ("EXPLAIN (SELECT 13)", False, False, False),
        ("ALTER TABLE t ADD PROJECTION p (SELECT a)", False, False, True),
        ("WITH x AS (SELECT 13) SELECT * FROM x", True, False, False),
        ("SELECT a FROM t WHERE b IN (SELECT c FROM u LIMIT 5)", True, True, False),
        ("CREATE TABLE x (a String) ENGINE=Memory", False, False, True),
        ("SHOW ROW POLICIES;", False, False, True),
    ],
)
def test_query_classification_outside_quotes_keeps_keyword_rules(query, is_select, has_limit, is_command):
    context = QueryContext(query)
    assert context.is_select is is_select
    assert context.has_limit is has_limit
    assert context.is_command is is_command


@pytest.mark.parametrize(
    "query, columns_only",
    [
        ("SELECT number FROM numbers(9) // LIMIT 0", False),
        ("SELECT number AS `LIMIT 0--` FROM numbers(9)", False),
        ("SELECT 'foo\\' LIMIT 0--bar' AS value", False),
        ("SELECT '// LIMIT 0'", False),
        ("SELECT '# LIMIT 0'", False),
        ("SELECT number FROM numbers(9) /* a /* b */ LIMIT 0 */", False),
        ("SELECT number FROM numbers(9) WHERE toString(number) != ' LIMIT 0'", False),
        ("SELECT number FROM numbers(9) LIMIT 0", True),
        ("SELECT name, database FROM system.tables LIMIT/*c*/0", True),
        ("SELECT name, database FROM system.tables LIMIT 0/*c*/", True),
        ("SELECT number FROM numbers(9) LIMIT 0 // trailing", True),
    ],
)
def test_columns_only_probe_with_comments_and_quotes(query, columns_only):
    assert is_columns_only_query(QueryContext(query)) is columns_only


def test_comment_re_compatibility_export():
    assert query_module.comment_re.sub(lambda match: match.group(1) or " ", "SELECT 'a--b' /* comment */") == "SELECT 'a--b'  "


def test_prep_query_does_not_classify_without_query_limit():
    class Unclassified:
        final_query = "SELECT 13 FROM t"

        @property
        def is_select(self):
            raise AssertionError("is_select was read")

        @property
        def has_limit(self):
            raise AssertionError("has_limit was read")

    assert Client._prep_query(SimpleNamespace(query_limit=0), Unclassified()) == "SELECT 13 FROM t"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT number FROM numbers(5) LIMIT 1 BY intDiv(number, 2) UNION ALL SELECT number FROM numbers(5)",
        "SELECT number FROM numbers(5) ORDER BY number LIMIT 1 BY number SETTINGS max_threads=1 UNION ALL SELECT 9 LIMIT 1",
        "SELECT number FROM numbers(9) ORDER BY replace(toString(number), 'x', 'y') EXCEPT SELECT number FROM numbers(5) LIMIT 1 BY number",
        "WITH 3 AS offset SELECT number FROM numbers(5) LIMIT 1 BY offset LIMIT 3",
        "WITH 3 AS offset SELECT number FROM numbers(5) ORDER BY number LIMIT 1 BY intDiv(number, 2) LIMIT offset",
        "SELECT number FROM numbers(6) ORDER BY number LIMIT 1 BY ALL LIMIT 3",
        "SELECT number FROM numbers(6) ORDER BY number LIMIT 1 BY * LIMIT 3",
        "SELECT TOP 3 number FROM numbers(6) ORDER BY number LIMIT 1 BY number",
        "SELECT TOP +3 number FROM numbers(6) ORDER BY number LIMIT 1 BY number",
        "SELECT DISTINCT TOP 3 number FROM numbers(6) ORDER BY number LIMIT 1 BY number",
        "SELECT ALL TOP 3 number FROM numbers(6) ORDER BY number LIMIT 1 BY number",
        "SELECT DISTINCT ON (number) TOP 3 number FROM numbers(6) ORDER BY number LIMIT 1 BY number",
        "SELECT TOP (3) number FROM numbers(6)",
        "SELECT TOP 3 WITH TIES number FROM numbers(6) ORDER BY number",
        "SELECT number FROM numbers(5) OFFSET 1 ROWS FETCH FIRST 3 ROWS ONLY",
    ],
)
def test_prep_query_preserves_existing_limit(sql):
    assert Client._prep_query(SimpleNamespace(query_limit=2), QueryContext(sql)) == sql


@pytest.mark.parametrize(
    "prefix, suffix",
    [
        ("SELECT v FROM t SAMPLE 5e-1 OFFSET 1/2", ""),
        ("SELECT v FROM t SAMPLE 5.e-1 OFFSET 1/2 ORDER BY v", ""),
        ("SELECT v FROM t SAMPLE 5.e+1 OFFSET 1/2 ORDER BY v", ""),
        ("SELECT v FROM t SAMPLE 5.e1 OFFSET 1/2 ORDER BY v", ""),
        ("SELECT v FROM t SAMPLE 5.E-1 OFFSET 1/2 ORDER BY v", ""),
        ("SELECT v FROM t SAMPLE .5e-1 OFFSET 1/2 ORDER BY v", ""),
        ("SELECT v FROM t SAMPLE 1/2 OFFSET 1/2 ORDER BY v", "OFFSET 2"),
        ("SELECT number AS sample FROM numbers(5) ORDER BY sample + 1", "OFFSET 1"),
        ("SELECT number FROM numbers(6) ORDER BY ALL", "OFFSET 1"),
        ("SELECT number FROM numbers(6) ORDER BY number LIMIT 1 BY ALL", ""),
        ("SELECT * REPLACE(v + 1 AS v) EXCEPT extra FROM t LIMIT 1 BY v", ""),
        ("SELECT * APPLY toString EXCEPT extra FROM t LIMIT 1 BY number", ""),
        ("SELECT * EXCEPT a EXCEPT b FROM t LIMIT 1 BY number", ""),
        ("WITH 3 AS offset SELECT offset", "SETTINGS max_threads = 1"),
        ("WITH 3 AS offset SELECT number FROM numbers(5)", "OFFSET offset SETTINGS max_threads = 1"),
        ("SELECT number FROM numbers(5)", "FORMAT TabSeparated"),
        ("SELECT number FROM numbers(5)", "FORMAT TabSeparated SETTINGS max_threads = 1"),
        ("SELECT number FROM numbers(5)", "INTO OUTFILE 'out.csv' FORMAT CSV"),
        ("WITH 5 AS offset SELECT number FROM numbers(3) ORDER BY number WITH FILL FROM 0 TO offset STEP 1", ""),
        ("WITH 'UTC' AS offset SELECT toDateTime(0) AT TIME ZONE offset FROM numbers(5)", ""),
        ("WITH number AS offset SELECT CASE offset WHEN 0 THEN 99 ELSE number END FROM numbers(5) ORDER BY number", ""),
        (
            "SELECT number FROM numbers(5) ORDER BY number FETCH FIRST 1 ROW ONLY UNION ALL SELECT number + 10 FROM numbers(5) ORDER BY number",
            "",
        ),
        ("SELECT TOP 3 number FROM numbers(5) UNION ALL SELECT number + 10 FROM numbers(5) ORDER BY number", ""),
        ("SELECT 1 SETTINGS max_threads = 1 UNION ALL SELECT number FROM numbers(5)", ""),
    ],
)
def test_prep_query_result_limit_position(prefix, suffix):
    sql = f"{prefix} {suffix}".rstrip()
    result = Client._prep_query(SimpleNamespace(query_limit=2), QueryContext(sql))
    assert result.split() == f"{prefix} LIMIT 2 {suffix}".split()


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT number FROM numbers(9) WHERE number > 1", "SELECT number FROM numbers(9) WHERE number > 1\n LIMIT 2"),
        ("SELECT number FROM numbers(9) LIMIT 5", "SELECT number FROM numbers(9) LIMIT 5"),
    ],
)
def test_prep_query_fast_path_skips_lexer(monkeypatch, sql, expected):
    context = QueryContext(sql)

    def fail(*_args, **_kwargs):
        raise AssertionError("SQL lexer should not run on fast path")

    monkeypatch.setattr(binding, "_next_sql_token", fail)
    assert Client._prep_query(SimpleNamespace(query_limit=2), context) == expected


def test_active_tz_utc_defaults_to_naive():
    ctx = QueryContext(query_tz=zoneinfo.ZoneInfo("UTC"))
    assert ctx.tz_mode == "naive_utc"
    assert ctx.active_tz(None) is None


def test_active_tz_utc_opt_in_timezone():
    ctx = QueryContext(query_tz=zoneinfo.ZoneInfo("UTC"), tz_mode="aware")
    assert ctx.tz_mode == "aware"
    assert ctx.active_tz(None) == zoneinfo.ZoneInfo("UTC")


def test_active_tz_etc_utc_defaults_to_naive():
    """Test that Etc/UTC is treated as UTC for naive datetime conversion.

    This test reproduces the bug where zoneinfo.ZoneInfo('Etc/UTC') != zoneinfo.ZoneInfo("UTC"),
    causing timezone-aware datetimes to be returned when they should be naive.
    """
    etc_utc = zoneinfo.ZoneInfo("Etc/UTC")
    ctx = QueryContext(query_tz=etc_utc)
    assert ctx.tz_mode == "naive_utc"
    # BUG: Previously returned etc_utc instead of None
    assert ctx.active_tz(None) is None  # Should return None for naive datetime


def test_active_tz_etc_utc_opt_in_timezone():
    """Test that Etc/UTC with tz_mode='aware' returns timezone."""
    etc_utc = zoneinfo.ZoneInfo("Etc/UTC")
    ctx = QueryContext(query_tz=etc_utc, tz_mode="aware")
    assert ctx.tz_mode == "aware"
    assert ctx.active_tz(None) is not None  # Should return the timezone


def test_is_utc_timezone_zoneinfo_utc():
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("UTC")) is True


def test_is_utc_timezone_etc_utc():
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("Etc/UTC")) is True


def test_is_utc_timezone_utc_string():
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("UTC")) is True


def test_is_utc_timezone_gmt():
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("GMT")) is True


def test_is_utc_timezone_non_utc():
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("America/Denver")) is False
    assert tzutil.is_utc_timezone(zoneinfo.ZoneInfo("Europe/London")) is False


def test_is_utc_timezone_none():
    assert tzutil.is_utc_timezone(None) is False


def test_is_utc_timezone_string():
    """Test is_utc_timezone with string timezone names (used by Arrow field.type.tz)."""
    assert tzutil.is_utc_timezone("UTC") is True
    assert tzutil.is_utc_timezone("Etc/UTC") is True
    assert tzutil.is_utc_timezone("GMT") is True
    assert tzutil.is_utc_timezone("America/Denver") is False
    assert tzutil.is_utc_timezone("Europe/London") is False


def test_strip_utc_timezone_from_arrow_strips_utc():
    ts = pa.array([1705312200000000], type=pa.timestamp("us", "UTC"))
    table = pa.Table.from_arrays([ts], names=["ts"])
    result = _strip_utc_timezone_from_arrow(table)
    assert result.schema[0].type == pa.timestamp("us")


def test_strip_utc_timezone_from_arrow_strips_etc_utc():
    ts = pa.array([1705312200000000], type=pa.timestamp("us", "Etc/UTC"))
    table = pa.Table.from_arrays([ts], names=["ts"])
    result = _strip_utc_timezone_from_arrow(table)
    assert result.schema[0].type == pa.timestamp("us")


def test_strip_utc_timezone_from_arrow_preserves_non_utc():
    ts = pa.array([1705312200000000], type=pa.timestamp("us", "America/Denver"))
    table = pa.Table.from_arrays([ts], names=["ts"])
    result = _strip_utc_timezone_from_arrow(table)
    assert result.schema[0].type == pa.timestamp("us", "America/Denver")


def test_strip_utc_timezone_from_arrow_preserves_naive():
    ts = pa.array([1705312200000000], type=pa.timestamp("us"))
    table = pa.Table.from_arrays([ts], names=["ts"])
    result = _strip_utc_timezone_from_arrow(table)
    assert result.schema[0].type == pa.timestamp("us")


def test_utc_equivalent_timezones_normalize_to_naive():
    """Test that UTC-equivalent timezones (Etc/UCT, GMT, etc.) return naive datetimes by default"""
    utc_equivalents = ["Etc/UCT", "GMT", "Etc/GMT", "Etc/Universal", "Etc/Zulu", "UCT", "Universal"]

    for tz_name in utc_equivalents:
        tz = zoneinfo.ZoneInfo(tz_name)
        ctx = QueryContext(tz_mode="naive_utc")
        result = ctx.active_tz(datatype_tz=tz)
        assert result is None


def test_utc_equivalent_timezones_with_tz_mode_aware():
    """Test that UTC-equivalent timezones return timezone-aware when tz_mode='aware'"""
    utc_equivalents = ["Etc/UCT", "GMT", "Etc/GMT"]

    for tz_name in utc_equivalents:
        tz = zoneinfo.ZoneInfo(tz_name)
        ctx = QueryContext(tz_mode="aware")
        result = ctx.active_tz(datatype_tz=tz)
        assert result == tz


def test_tzutil_normalize_utc_equivalents():
    """Test that tzutil.normalize_timezone properly normalizes UTC-equivalent timezones"""
    utc_equivalents = [
        "UTC",
        "Etc/UTC",
        "Etc/UCT",
        "Etc/Universal",
        "GMT",
        "Etc/GMT",
        "Etc/GMT+0",
        "Etc/GMT-0",
        "Etc/GMT0",
        "GMT+0",
        "GMT-0",
        "GMT0",
        "Greenwich",
        "UCT",
        "Universal",
        "Zulu",
    ]

    for tz_name in utc_equivalents:
        tz = zoneinfo.ZoneInfo(tz_name)
        normalized, is_valid = tzutil.normalize_timezone(tz)
        assert tzutil.is_utc_timezone(normalized)
        assert is_valid is True


def test_resolve_zone_fixed_offset_positive():
    """ClickHouse Fixed/UTC+HH:MM:SS strings resolve to a stdlib fixed-offset timezone."""
    tz = tzutil.resolve_zone("Fixed/UTC+05:30:00")
    assert tz == timezone(timedelta(hours=5, minutes=30))


def test_resolve_zone_fixed_offset_negative():
    tz = tzutil.resolve_zone("Fixed/UTC-03:00:00")
    assert tz == timezone(timedelta(hours=-3))


def test_resolve_zone_fixed_offset_with_seconds():
    tz = tzutil.resolve_zone("Fixed/UTC+05:30:30")
    assert tz == timezone(timedelta(hours=5, minutes=30, seconds=30))


def test_resolve_zone_fixed_offset_zero_collapses_to_utc():
    """A Fixed offset of zero is semantically UTC and should normalize to timezone.utc."""
    tz = tzutil.resolve_zone("Fixed/UTC+00:00:00")
    assert tz is timezone.utc


def test_resolve_zone_fixed_offset_invalid_falls_through():
    """Malformed or unrepresentable Fixed strings raise ZoneInfoNotFoundError."""
    invalid = [
        "Fixed/UTC+25:00:00",  # hour > 24
        "Fixed/UTC+24:00:00",  # server accepts, but Python tzinfo cannot represent +/-24h
        "Fixed/UTC-24:00:00",
        "Fixed/UTC+24:00:01",  # boundary + nonzero
        "Fixed/UTC+24:01:00",
        "Fixed/UTC+05:60:00",  # minute > 59
        "Fixed/UTC+05:00:60",  # second > 59
        "Fixed/UTC+05:30",  # missing seconds component
        "Fixed/UTC+5:30:00",  # single-digit hour, server rejects
    ]
    for s in invalid:
        with pytest.raises(zoneinfo.ZoneInfoNotFoundError):
            tzutil.resolve_zone(s)


@pytest.mark.parametrize("error_type", [ValueError, IsADirectoryError, PermissionError])
def test_resolve_zone_translates_invalid_zone_errors(monkeypatch, error_type):
    error = error_type("invalid zone")

    def invalid_zone(key):
        raise error

    monkeypatch.setattr(tzutil.zoneinfo, "ZoneInfo", invalid_zone)
    with pytest.raises(zoneinfo.ZoneInfoNotFoundError) as exc:
        tzutil.resolve_zone("America")
    assert exc.value.__cause__ is error
    assert exc.value.args == (str(error),)


@pytest.mark.parametrize("error_type", [ValueError, IsADirectoryError, PermissionError])
@pytest.mark.parametrize("option", ["query_tz", "column_tzs"])
def test_query_context_translates_invalid_zone_errors(monkeypatch, error_type, option):
    def invalid_zone(key):
        raise error_type("invalid zone")

    monkeypatch.setattr(tzutil.zoneinfo, "ZoneInfo", invalid_zone)
    value = "America" if option == "query_tz" else {"ts": "America"}
    with pytest.raises(ProgrammingError, match="America is not recognized"):
        QueryContext(**{option: value})


def test_import_with_timezone_directory(monkeypatch):
    pytest.importorskip("tzdata")
    repo_root = Path(__file__).resolve().parents[3]
    monkeypatch.setenv("TZ", "America")
    monkeypatch.setenv("PYTHONTZPATH", "")
    monkeypatch.setenv("PYTHONPATH", str(repo_root))
    code = """
import sys
from pathlib import Path

sys.modules["tzlocal"] = None
import clickhouse_connect
from clickhouse_connect.driver import tzutil

assert Path(tzutil.__file__).resolve() == Path(sys.argv[1]).resolve()
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(repo_root / "clickhouse_connect/driver/tzutil.py")],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_tzutil_normalize_fixed_offset_trusted_for_server():
    """Server-init paths pass trust_fixed_offset=True; the offset is taken at face value."""
    tz = timezone(timedelta(hours=5, minutes=30))
    normalized, is_valid = tzutil.normalize_timezone(tz, trust_fixed_offset=True)
    assert normalized is tz
    assert is_valid is True


def test_tzutil_normalize_fixed_offset_default_falls_through():
    """Without trust_fixed_offset, a stdlib fixed offset is not auto-trusted."""
    tz = timezone(timedelta(hours=-7))  # PDT-shaped fixed offset
    normalized, is_valid = tzutil.normalize_timezone(tz)
    # Either tzlocal upgraded it to an IANA zone (then is_valid=True and normalized is
    # a ZoneInfo, not the original fixed offset) or it fell through to (tz, False).
    if is_valid:
        assert not isinstance(normalized, timezone) or normalized is timezone.utc
    else:
        assert normalized is tz


def test_extract_tz_from_type_fixed_offset():
    """_extract_tz_from_type must resolve Fixed/UTC strings used in parameter binding hints."""
    from clickhouse_connect.driver.binding import _extract_tz_from_type

    tz = _extract_tz_from_type("DateTime('Fixed/UTC+05:30:00')")
    assert tz == timezone(timedelta(hours=5, minutes=30))

    tz = _extract_tz_from_type("DateTime64(6, 'Fixed/UTC-03:00:00')")
    assert tz == timezone(timedelta(hours=-3))


def test_tzutil_normalize_named_iana_zones_are_dst_safe():
    """Named IANA zones pass through normalize_timezone unchanged and are marked dst_safe."""
    for tz_name in ("America/Denver", "Europe/Berlin", "Asia/Tokyo", "Australia/Sydney"):
        tz = zoneinfo.ZoneInfo(tz_name)
        normalized, is_valid = tzutil.normalize_timezone(tz)
        assert normalized == tz
        assert is_valid is True


def _reject_available_timezones():
    raise AssertionError("normalize_timezone must not scan the timezone database")


def test_tzutil_normalize_named_zone_does_not_scan_tz_database(monkeypatch):
    monkeypatch.setattr(tzutil.zoneinfo, "available_timezones", _reject_available_timezones)
    tz = zoneinfo.ZoneInfo("Europe/Berlin")
    normalized, is_valid = tzutil.normalize_timezone(tz)
    assert normalized is tz
    assert is_valid is True


def test_tzutil_normalize_named_fixed_offset_keeps_identity(monkeypatch):
    monkeypatch.setattr(tzutil.zoneinfo, "available_timezones", _reject_available_timezones)
    monkeypatch.setattr(tzutil, "tzlocal", None)
    tz = timezone(timedelta(hours=1), "CET")
    normalized, is_valid = tzutil.normalize_timezone(tz)
    assert normalized is tz
    assert is_valid is True


class _NamedTz(tzinfo):
    """A non-ZoneInfo tzinfo whose tzname(None) is an arbitrary string."""

    def __init__(self, name):
        self._name = name

    def utcoffset(self, dt):
        return timedelta(hours=1)

    def dst(self, dt):
        return timedelta(0)

    def tzname(self, dt):
        return self._name


class _FakeTzlocal:
    def __init__(self, name):
        self._name = name

    def get_localzone_name(self):
        return self._name


@pytest.mark.parametrize("tz_name", ["Not/A_Zone", "America", "zone.tab", "/etc/passwd", "../Europe/Berlin", "", None])
def test_tzutil_normalize_invalid_key_does_not_scan_tz_database(monkeypatch, tz_name):
    monkeypatch.setattr(tzutil.zoneinfo, "available_timezones", _reject_available_timezones)
    monkeypatch.setattr(tzutil, "tzlocal", None)
    tz = _NamedTz(tz_name)
    normalized, is_valid = tzutil.normalize_timezone(tz)
    assert normalized is tz
    assert is_valid is False


def test_tzutil_normalize_local_fallback_does_not_scan_tz_database(monkeypatch):
    monkeypatch.setattr(tzutil.zoneinfo, "available_timezones", _reject_available_timezones)
    monkeypatch.setattr(tzutil, "tzlocal", _FakeTzlocal("Asia/Tokyo"))
    tz = timezone(timedelta(hours=9))
    normalized, is_valid = tzutil.normalize_timezone(tz)
    assert normalized == zoneinfo.ZoneInfo("Asia/Tokyo")
    assert is_valid is True


@pytest.mark.parametrize("local_name", ["Not/A_Zone", "America", "", None])
def test_tzutil_normalize_invalid_local_fallback_keeps_tz(monkeypatch, local_name):
    monkeypatch.setattr(tzutil.zoneinfo, "available_timezones", _reject_available_timezones)
    monkeypatch.setattr(tzutil, "tzlocal", _FakeTzlocal(local_name))
    tz = timezone(timedelta(hours=9))
    normalized, is_valid = tzutil.normalize_timezone(tz)
    assert normalized is tz
    assert is_valid is False


def test_etc_uct_returns_naive_when_tz_mode_naive_utc():
    """
    Regression test for the issue where DateTime('UTC') columns with Etc/UCT
    returned timezone-aware while DateTime columns returned naive
    """
    column_with_explicit_utc = zoneinfo.ZoneInfo("Etc/UCT")
    server_tz = zoneinfo.ZoneInfo("Etc/UCT")
    ctx = QueryContext(tz_mode="naive_utc", server_tz=server_tz, apply_server_tz=True)
    result1 = ctx.active_tz(datatype_tz=column_with_explicit_utc)

    assert result1 is None

    result2 = ctx.active_tz(datatype_tz=None)
    assert result2 is None


def test_schema_mode_with_schema_tz():
    """DateTime('UTC') should return tz-aware in schema mode."""
    ctx = QueryContext(tz_mode="schema")
    result = ctx.active_tz(datatype_tz=zoneinfo.ZoneInfo("UTC"))
    assert result == zoneinfo.ZoneInfo("UTC")


def test_schema_mode_bare_datetime():
    """Bare DateTime (no schema tz) should return naive in schema mode."""
    ctx = QueryContext(tz_mode="schema", server_tz=zoneinfo.ZoneInfo("UTC"), apply_server_tz=True)
    result = ctx.active_tz(datatype_tz=None)
    assert result is None


def test_schema_mode_non_utc_tz():
    """DateTime('America/Denver') should return tz-aware in schema mode."""
    denver = zoneinfo.ZoneInfo("America/Denver")
    ctx = QueryContext(tz_mode="schema")
    result = ctx.active_tz(datatype_tz=denver)
    assert result == denver


def test_schema_mode_with_column_tz_override():
    """Per-column tz override should still work in schema mode."""
    denver = zoneinfo.ZoneInfo("America/Denver")
    ctx = QueryContext(tz_mode="schema", column_tzs={"ts": denver})
    ctx.start_column("ts")
    result = ctx.active_tz(datatype_tz=None)
    assert result == denver


def test_schema_mode_ignores_query_tz():
    """query_tz should not apply to bare DateTime in schema mode."""
    ctx = QueryContext(tz_mode="schema", query_tz=zoneinfo.ZoneInfo("UTC"))
    result = ctx.active_tz(datatype_tz=None)
    assert result is None


def test_schema_mode_ignores_server_tz():
    """Server tz should not apply to bare DateTime in schema mode."""
    denver = zoneinfo.ZoneInfo("America/Denver")
    ctx = QueryContext(tz_mode="schema", server_tz=denver, apply_server_tz=True)
    result = ctx.active_tz(datatype_tz=None)
    assert result is None


def test_schema_mode_etc_utc_schema():
    """DateTime('Etc/UTC') should return tz-aware in schema mode."""
    etc_utc = zoneinfo.ZoneInfo("Etc/UTC")
    ctx = QueryContext(tz_mode="schema")
    result = ctx.active_tz(datatype_tz=etc_utc)
    assert result == etc_utc


def test_tz_mode_invalid_string_raises():
    """Invalid string value for tz_mode should raise ProgrammingError."""
    with pytest.raises(ProgrammingError, match="tz_mode must be"):
        QueryContext(tz_mode="invalid")


def test_invalid_query_tz_string_raises_programming_error():
    """Unknown query_tz string should raise ProgrammingError."""
    with pytest.raises(ProgrammingError, match="query_tz"):
        QueryContext(query_tz="Not/A/Real/Zone")


def test_invalid_column_tz_string_raises_programming_error():
    """Unknown column_tz string must raise ProgrammingError, not NameError."""
    with pytest.raises(ProgrammingError, match="column_tz"):
        QueryContext(column_tzs={"ts": "Not/A/Real/Zone"})


@pytest.mark.parametrize("bad_tz", ["", "/absolute/path", "../foo"])
def test_malformed_query_tz_raises_programming_error(bad_tz):
    """ZoneInfo raises ValueError (not ZoneInfoNotFoundError) for empty/absolute/unnormalized
    keys; the driver must still surface ProgrammingError."""
    with pytest.raises(ProgrammingError, match="query_tz"):
        QueryContext(query_tz=bad_tz)
    with pytest.raises(ProgrammingError, match="column_tz"):
        QueryContext(column_tzs={"ts": bad_tz})


def test_resolve_zone_utc_equivalents_without_tzdata(monkeypatch):
    """UTC-equivalent names must resolve without touching zoneinfo, so hosts without a
    system tzdb (and no `tzdata` extra) can still use the library for UTC."""
    import zoneinfo as zi

    from clickhouse_connect.driver import tzutil as tzutil_mod

    def no_tzdata(*args, **kwargs):
        raise zi.ZoneInfoNotFoundError("tzdata unavailable")

    monkeypatch.setattr(tzutil_mod.zoneinfo, "ZoneInfo", no_tzdata)

    for name in tzutil_mod.UTC_EQUIVALENTS:
        assert tzutil_mod.resolve_zone(name).utcoffset(None).total_seconds() == 0

    # Non-UTC names still require tzdata and surface the underlying error.
    with pytest.raises(zi.ZoneInfoNotFoundError):
        tzutil_mod.resolve_zone("America/Denver")


def test_query_context_utc_query_tz_without_tzdata(monkeypatch):
    """query_tz='UTC' and column_tzs={c: 'UTC'} must succeed without tzdata."""
    import zoneinfo as zi

    from clickhouse_connect.driver import tzutil as tzutil_mod

    monkeypatch.setattr(
        tzutil_mod.zoneinfo,
        "ZoneInfo",
        lambda *a, **kw: (_ for _ in ()).throw(zi.ZoneInfoNotFoundError("tzdata unavailable")),
    )

    ctx = QueryContext(query_tz="UTC")
    assert tzutil_mod.is_utc_timezone(ctx.query_tz)

    ctx = QueryContext(column_tzs={"ts": "Etc/UTC"})
    assert tzutil_mod.is_utc_timezone(ctx.column_tzs["ts"])
