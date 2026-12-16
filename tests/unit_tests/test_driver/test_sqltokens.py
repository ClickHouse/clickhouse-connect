import re
from itertools import accumulate, pairwise
from time import process_time
from timeit import Timer

import pytest

from clickhouse_connect.driver.binding import _sql_opaque_regions
from clickhouse_connect.driver.sqltokens import SqlToken, SqlTokenKind, scan_sql


@pytest.mark.parametrize(
    "parts",
    [
        pytest.param([], id="empty"),
        pytest.param([("WORD", "t$$"), ("WHITESPACE", " "), ("WORD", "t$"), ("WHITESPACE", " "), ("WORD", "t$$$")], id="bareword-dollars"),
        pytest.param(
            [("WORD", "c$a$"), ("WHITESPACE", " "), ("WORD", "c$a$b"), ("WHITESPACE", " "), ("WORD", "_a$x")], id="tag-like-barewords"
        ),
        pytest.param(
            [("WORD", "$a$b"), ("WHITESPACE", " "), ("WORD", "SELECT$$x$$"), ("WHITESPACE", " "), ("WORD", "WHERE$$x$$")],
            id="dollar-words-and-keywords",
        ),
        pytest.param(
            [("WORD", "1a"), ("HEREDOC", "$$x$$"), ("PUNCTUATION", ","), ("WORD", "0x1F"), ("WHITESPACE", " "), ("WORD", "13")],
            id="digit-led",
        ),
        pytest.param([("HEREDOC", "$a_1$ $A_1$ $a_1$"), ("PUNCTUATION", ","), ("HEREDOC", "$a_1$next$a_1$")], id="heredoc-tags"),
        pytest.param([("WORD", "$a$"), ("WHITESPACE", " "), ("PUNCTUATION", "$")], id="unmatched-tag"),
        pytest.param(
            [("PUNCTUATION", "$"), ("PUNCTUATION", "\u00e9"), ("WORD", "$body$"), ("PUNCTUATION", "\u00e9"), ("PUNCTUATION", "$")],
            id="non-ascii-tag",
        ),
        pytest.param([("COMMENT", prefix + "sample\n") for prefix in ("--", "//", "# ", "#!")], id="line-comments"),
        pytest.param(
            [("PUNCTUATION", "#"), ("WORD", "name"), ("COMMENT", "/* one /* two */ three */"), ("COMMENT", "-- tail")], id="nested-comment"
        ),
        pytest.param(
            [("WHITESPACE", " \t\u0085\u200b\u2028\ufeff"), ("STRING", "\u2018sample\u2019"), ("QUOTED_IDENTIFIER", "\u201clabel\u201d")],
            id="unicode-whitespace-and-quotes",
        ),
        pytest.param([("STRING", "'\U0001f642'"), ("WHITESPACE", " "), ("WORD", "label")], id="astral-offsets"),
        pytest.param([("STRING", "'a''b\\'c'"), ("QUOTED_IDENTIFIER", '"a""b"'), ("QUOTED_IDENTIFIER", "`a``b`")], id="escaped-quotes"),
        pytest.param(
            [("PUNCTUATION", "("), ("PLACEHOLDER", "{name:Array(UInt32)}"), ("PUNCTUATION", ")"), ("PUNCTUATION", ";")], id="placeholder"
        ),
        pytest.param(
            [("PLACEHOLDER", "{13:UInt32}"), ("PLACEHOLDER", "{id\u00e9:String}"), ("PUNCTUATION", "{"), ("WORD", "x")],
            id="legacy-placeholder-names",
        ),
        pytest.param(
            [
                ("PUNCTUATION", "{"),
                ("WORD", "a"),
                ("PUNCTUATION", ":"),
                ("PUNCTUATION", "}"),
                ("PUNCTUATION", "{"),
                ("WORD", "b"),
                ("PUNCTUATION", ":"),
                ("WHITESPACE", " "),
                ("PLACEHOLDER", "{c:T}"),
                ("PUNCTUATION", "}"),
            ],
            id="nested-braces",
        ),
        pytest.param([("WORD", "SELECT"), ("WHITESPACE", " "), ("INVALID", "'sample")], id="unclosed-string"),
        pytest.param([("INVALID", "/* one /* two */")], id="unclosed-comment"),
        pytest.param([("INVALID", "\u201cidentifier")], id="unclosed-identifier"),
    ],
)
def test_sql_token_spans(parts):
    sql = "".join(text for _, text in parts)
    offsets = pairwise(accumulate((len(text) for _, text in parts), initial=0))
    assert list(scan_sql(sql)) == [SqlToken(SqlTokenKind[kind], start, end) for (kind, _), (start, end) in zip(parts, offsets)]


@pytest.mark.parametrize(
    ("sql", "visible"),
    [
        ("SELECT t$$, visible", True),
        ("SELECT t$a$, visible", True),
        ("SELECT t$$$, visible", True),
        ("SELECT 1a$$--$$, visible", True),
        ("SELECT 0x1F$$--$$, visible", True),
        ("SELECT 1e5$$--$$, visible", True),
        ("SELECT 'visible'", False),
        ('SELECT "visible"', False),
        ("SELECT `visible`", False),
        ("SELECT \u2018visible\u2019", False),
        ("SELECT \u201cvisible\u201d", False),
        ("SELECT $$visible$$", False),
        ("SELECT $Tag$visible$Tag$", False),
        ("SELECT /* one /* two */ visible */ 13", False),
        ("SELECT -- visible\r\n13", False),
        ("SELECT // visible\n13", False),
        ("SELECT #! visible\n13", False),
        ("SELECT # visible\n13", False),
        ("SELECT #visible", True),
        ("SELECT {visible:UInt32}", False),
    ],
)
def test_sql_tokens_find_visible_word(sql, visible):
    assert any(kind is SqlTokenKind.WORD and sql[start:end] == "visible" for kind, start, end in scan_sql(sql)) is visible


@pytest.mark.parametrize(
    ("sql", "blocked"),
    [
        ("ALTER TABLE d.t$$ DELETE WHERE c$$ = 1", True),
        ("ALTER TABLE d.t$a$ DELETE WHERE c$a$ = 1", True),
        ("ALTER TABLE d.t$$ DROP COLUMN c$$", True),
        ("ALTER TABLE d.t$$$ DELETE WHERE c$$$ = 1", True),
        ("ALTER TABLE default.d COMMENT COLUMN IF EXISTS 1a$$--$$, DROP COLUMN b", True),
        ("ALTER TABLE default.d COMMENT COLUMN IF EXISTS 1a$$'$$, DELETE WHERE s != $$'$$", True),
        ("ALTER TABLE d COMMENT COLUMN IF EXISTS 0x1F$$--$$, DROP COLUMN b", True),
        ("ALTER TABLE d COMMENT COLUMN IF EXISTS 1e5$$--$$, DROP COLUMN b", True),
        ("ALTER TABLE d.t /* /* */ ' */ DELETE WHERE 1 -- '", True),
        ("ALTER TABLE d.t COMMENT COLUMN IF EXISTS x ‘it's’, DROP COLUMN b -- '", True),
        ("ALTER TABLE d.t // '\n DROP COLUMN c -- '", True),
        ("ALTER TABLE d.t UPDATE c = {a:Enum8('}' = 1)} WHERE 1, DROP COLUMN b -- '", True),
        ("SELECT $$drop table$$", False),
        ("SELECT $tag$DELETE FROM x$tag$", False),
        ("SELECT 1+$$DROP$$", False),
        ("SELECT 1 // drop table d.t", False),
        ("SELECT 1 /* /* drop */ table */", False),
        ("SELECT ‘DROP TABLE x’", False),
        ("SELECT “drop” FROM d.t", False),
        ("INSERT INTO d.t VALUES ('drop table')", False),
        ("SELECT {drop:UInt32}", False),
        ("SELECT {value:UInt32; DROP TABLE d.t}", True),
    ],
)
def test_sql_tokens_destructive_keyword_visibility(sql, blocked):
    hidden = {SqlTokenKind.COMMENT, SqlTokenKind.STRING, SqlTokenKind.QUOTED_IDENTIFIER, SqlTokenKind.HEREDOC}
    parts = []
    for kind, start, end in scan_sql(sql):
        text = sql[start:end]
        if kind in hidden:
            text = " " * len(text)
        elif kind is SqlTokenKind.PLACEHOLDER:
            name_end = text.index(":")
            text = "{" + " " * (name_end - 1) + text[name_end:]
        parts.append(text)
    masked = "".join(parts)
    assert len(masked) == len(sql)
    assert (re.search(r"\b(DROP|DELETE)\b", masked, re.IGNORECASE) is not None) is blocked


@pytest.mark.parametrize(
    ("sql", "inner_kind", "inner_text"),
    [
        ("{a:Enum8('}' = 1)}", SqlTokenKind.STRING, "'}'"),
        ("{a:String/*}'*/}", SqlTokenKind.COMMENT, "/*}'*/"),
        ("{a:Tuple(`}` String)}", SqlTokenKind.QUOTED_IDENTIFIER, "`}`"),
        ("{a:JSON(SKIP REGEXP '}')}", SqlTokenKind.STRING, "'}'"),
        ("{a:$$}$$}", SqlTokenKind.HEREDOC, "$$}$$"),
        ("{a:String// }\n}", SqlTokenKind.COMMENT, "// }\n"),
    ],
)
def test_sql_tokens_scan_parameter_contents(sql, inner_kind, inner_text):
    sql += ", visible, 'tail'"
    tokens = [(kind, sql[start:end]) for kind, start, end in scan_sql(sql)]
    assert tokens[0] == (SqlTokenKind.PUNCTUATION, "{")
    assert (inner_kind, inner_text) in tokens
    assert tokens[-4:] == [
        (SqlTokenKind.WORD, "visible"),
        (SqlTokenKind.PUNCTUATION, ","),
        (SqlTokenKind.WHITESPACE, " "),
        (SqlTokenKind.STRING, "'tail'"),
    ]
    assert all(kind not in (SqlTokenKind.PLACEHOLDER, SqlTokenKind.INVALID) for kind, _ in tokens)


def test_sql_tokens_require_text():
    with pytest.raises(TypeError, match="sql must be a str"):
        scan_sql(b"")


@pytest.mark.parametrize(
    ("scan", "make_sql"),
    [
        pytest.param(scan_sql, lambda n: " ".join(f"$t{i}$" for i in range(n)), id="unpaired-tags"),
        pytest.param(scan_sql, lambda n: "'" + "\\" * n + "'", id="backslashes"),
        pytest.param(scan_sql, lambda n: "/*" * n + "*/" * n, id="nested-comments"),
        pytest.param(scan_sql, lambda n: "{a:" * n, id="open-braces-public"),
        pytest.param(scan_sql, lambda n: "{a:" * n + "'}'}", id="overlapping-braces-public"),
        pytest.param(_sql_opaque_regions, lambda n: "{a:" * n, id="open-braces-python"),
        pytest.param(None, lambda n: "{a:" * n, id="open-braces-cython"),
    ],
)
def test_sql_token_scan_scaling(scan, make_sql):
    if scan is None:
        scan = pytest.importorskip("clickhouse_connect.driverc.sqlscan")._opaque_regions
    short, long = (make_sql(size) for size in (1_000, 16_000))
    short_timer = Timer(lambda: list(scan(short)), timer=process_time)
    long_timer = Timer(lambda: list(scan(long)), timer=process_time)
    number = 1
    while min(short_timer.repeat(repeat=3, number=number)) < 0.001:
        number *= 2
    short_time = min(short_timer.repeat(repeat=3, number=number))
    long_time = min(long_timer.repeat(repeat=3, number=number))
    assert long_time < 48 * short_time
