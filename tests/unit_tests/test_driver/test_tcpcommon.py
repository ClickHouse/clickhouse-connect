import pytest

from clickhouse_connect.driver._backend.tcpcommon import _output_clause


@pytest.mark.parametrize(
    "sql,clause",
    [
        ("SELECT 13 FORMAT TSV", "FORMAT"),
        ('SELECT 13 FORMAT "JSON"', "FORMAT"),
        ("SELECT 13 FORMAT `JSON`", "FORMAT"),
        ("SELECT 13 SETTINGS max_threads = 1 FORMAT TSV", "FORMAT"),
        ("SELECT 13 WHERE 13 IN (13) FORMAT TSV", "FORMAT"),
        ("SELECT * FORMAT TSV", "FORMAT"),
        ("SELECT * FROM system.tables GROUP BY database, table FORMAT JSONEachRow", "FORMAT"),
        ("SELECT * FROM system.tables ORDER BY database, table FORMAT TSV SETTINGS max_threads = 1", "FORMAT"),
        ("SELECT 13 GROUP BY ALL FORMAT TSV", "FORMAT"),
        ("SELECT {v:UInt8} FORMAT TSV", "FORMAT"),
        ("SELECT 13 WHERE 13 = {v:UInt8} FORMAT TSV SETTINGS max_threads = 1", "FORMAT"),
        ("SELECT 13 INTO OUTFILE {p:String}", None),
        ("SELECT 13 INTO OUTFILE 'user_1.tsv'", "INTO OUTFILE"),
        ("SELECT 13 INTO OUTFILE $$user_1.tsv$$", "INTO OUTFILE"),
        ("SELECT $$ INTO OUTFILE 'user_1.tsv' $$", None),
        ("SELECT 'FORMAT TSV'", None),
        ("SELECT 13 FROM (SELECT 13 FORMAT TSV)", None),
        ("WITH 13 AS format SELECT format value", None),
        ("WITH 13 AS format SELECT DISTINCT format value", None),
        ("SELECT ALL format value FROM t", None),
        ("SELECT 13, format value FROM t", None),
        ("SELECT format FROM t ORDER BY format DESC", None),
        ("SELECT * FROM format t", None),
        ("SELECT * FROM into outfile WHERE n = 13", None),
        ("SELECT format('{}', 13)", None),
        ("ALTER TABLE t ADD COLUMN format String", None),
        ("DROP TABLE IF EXISTS format SYNC", None),
        ("FORMAT TSV", None),
    ],
)
def test_output_clause(sql, clause):
    assert _output_clause(sql) == clause
