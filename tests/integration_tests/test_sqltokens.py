import pytest

from clickhouse_connect.driver.sqltokens import SqlTokenKind, scan_sql

pytestmark = pytest.mark.http_only("Raw EXPLAIN AST results require the HTTP interface")


@pytest.mark.parametrize(
    ("sql", "kind", "text", "nodes", "parameters"),
    [
        ("SELECT 13 AS label$$", SqlTokenKind.WORD, "label$$", ("alias label$$",), None),
        ("SELECT $tag$sample$tag$", SqlTokenKind.HEREDOC, "$tag$sample$tag$", (r"Literal \'sample\'",), None),
        ("SELECT \u2018sample\u2019", SqlTokenKind.STRING, "\u2018sample\u2019", (r"Literal \'sample\'",), None),
        ("SELECT \u201clabel\u201d", SqlTokenKind.QUOTED_IDENTIFIER, "\u201clabel\u201d", ("Identifier label",), None),
        ("SELECT /* one /* two */ three */ 13", SqlTokenKind.COMMENT, "/* one /* two */ three */", ("Literal UInt64_13",), None),
        ("SELECT // note\n13", SqlTokenKind.COMMENT, "// note\n", ("Literal UInt64_13",), None),
        ("SELECT 13 AS 1a, $$--$$", SqlTokenKind.HEREDOC, "$$--$$", ("alias 1a", r"Literal \'--\'"), None),
        ("SELECT {a:Enum8('}' = 1)}, 13 AS visible", SqlTokenKind.WORD, "visible", ("alias visible",), {"a": "}"}),
    ],
)
@pytest.mark.parametrize("client_mode", ["sync"], indirect=True)
def test_sql_tokens_explain_ast(param_client, sql, kind, text, nodes, parameters):
    assert (kind, text) in [(token.kind, sql[token.start : token.end]) for token in scan_sql(sql)]
    result = param_client.raw_query("EXPLAIN AST " + sql, parameters=parameters)
    assert all(node.encode() in result for node in nodes)
