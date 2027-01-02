"""Lexical spans in ClickHouse SQL text."""

from collections.abc import Iterator
from enum import Enum
from typing import NamedTuple

from clickhouse_connect.driver.binding import (
    _SQL_TOKEN_CLOSE_PAREN,
    _SQL_TOKEN_COMMENT,
    _SQL_TOKEN_HEREDOC,
    _SQL_TOKEN_INVALID,
    _SQL_TOKEN_NON_KEYWORD_WORD,
    _SQL_TOKEN_OPEN_PAREN,
    _SQL_TOKEN_PLACEHOLDER,
    _SQL_TOKEN_PUNCTUATION,
    _SQL_TOKEN_QUOTED_IDENTIFIER,
    _SQL_TOKEN_SEMICOLON,
    _SQL_TOKEN_STRING,
    _SQL_TOKEN_WHITESPACE,
    _SQL_TOKEN_WORD,
    _next_sql_token,
    _sql_opaque_start_re,
    _SqlScanState,
)

__all__ = ["SqlToken", "SqlTokenKind", "scan_sql"]


class SqlTokenKind(Enum):
    """Kinds of lexical spans returned by :func:`scan_sql`."""

    COMMENT = "comment"
    WHITESPACE = "whitespace"
    STRING = "string"
    QUOTED_IDENTIFIER = "quoted_identifier"
    HEREDOC = "heredoc"
    WORD = "word"
    PLACEHOLDER = "placeholder"
    PUNCTUATION = "punctuation"
    INVALID = "invalid"


class SqlToken(NamedTuple):
    """The kind and half-open character span of a token."""

    kind: SqlTokenKind
    start: int
    end: int


_TOKEN_KINDS = {
    _SQL_TOKEN_COMMENT: SqlTokenKind.COMMENT,
    _SQL_TOKEN_WHITESPACE: SqlTokenKind.WHITESPACE,
    _SQL_TOKEN_STRING: SqlTokenKind.STRING,
    _SQL_TOKEN_QUOTED_IDENTIFIER: SqlTokenKind.QUOTED_IDENTIFIER,
    _SQL_TOKEN_HEREDOC: SqlTokenKind.HEREDOC,
    _SQL_TOKEN_WORD: SqlTokenKind.WORD,
    _SQL_TOKEN_NON_KEYWORD_WORD: SqlTokenKind.WORD,
    _SQL_TOKEN_PLACEHOLDER: SqlTokenKind.PLACEHOLDER,
    _SQL_TOKEN_SEMICOLON: SqlTokenKind.PUNCTUATION,
    _SQL_TOKEN_OPEN_PAREN: SqlTokenKind.PUNCTUATION,
    _SQL_TOKEN_CLOSE_PAREN: SqlTokenKind.PUNCTUATION,
    _SQL_TOKEN_PUNCTUATION: SqlTokenKind.PUNCTUATION,
    _SQL_TOKEN_INVALID: SqlTokenKind.INVALID,
}


def scan_sql(sql: str) -> Iterator[SqlToken]:
    """Yield contiguous token spans, including comments and whitespace.

    Use ``sql[token.start:token.end]`` to recover the original text. An
    unterminated quote or block comment yields an INVALID span to the end.
    An unmatched heredoc opener follows the ordinary word and punctuation rules.

    A parameter whose contents include a quote, comment, dollar sign, or
    opening brace is scanned as individual SQL tokens.
    This is a lexical scan. It does not parse SQL, check validity, or enforce security.
    """
    if not isinstance(sql, str):
        raise TypeError("sql must be a str")

    def tokens() -> Iterator[SqlToken]:
        state = _SqlScanState()
        start = 0
        stop = len(sql)
        brace_close = -1
        opaque_start = -1
        while start < stop:
            if sql[start] == "{":
                # Reuse lookahead for opening braces before the same closer.
                if start >= brace_close:
                    brace_close = sql.find("}", start + 1)
                    if brace_close == -1:
                        brace_close = stop
                    opaque_start = -1
                if brace_close < stop and start >= opaque_start:
                    match = _sql_opaque_start_re.search(sql, start + 1, brace_close)
                    opaque_start = match.start() if match is not None else brace_close
                if brace_close == stop or opaque_start < brace_close:
                    yield SqlToken(SqlTokenKind.PUNCTUATION, start, start + 1)
                    start += 1
                    continue
            kind, end = _next_sql_token(sql, start, state)
            yield SqlToken(_TOKEN_KINDS[kind], start, end)
            start = end

    return tokens()
