from types import SimpleNamespace

import pytest

from clickhouse_connect.cc_sqlalchemy import inspector
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.driver.binding import quote_identifier


class _Result:
    def fetchone(self):
        return (1,)

    def scalar(self):
        return ""

    def __iter__(self):
        return iter(())


class _CompilingConnection:
    """Compiles each statement with the dialect and records the SQL and bind values."""

    def __init__(self, dialect):
        self.dialect = dialect
        self.executed = []

    def execute(self, clause):
        compiled = clause.compile(dialect=self.dialect)
        self.executed.append((compiled.string, compiled.params))
        return _Result()


@pytest.mark.parametrize("server_side_params", [False, True])
@pytest.mark.parametrize("name", [":x", "a-:b", "t:x", "a::b", "user_1:", "a\\:b"])
def test_reflection_keeps_colons_in_names(monkeypatch, server_side_params, name):
    monkeypatch.setattr(inspector, "get_table_metadata", lambda *_args: SimpleNamespace(engine="MergeTree"))
    dialect = ClickHouseDialect(server_side_params=server_side_params)
    conn = _CompilingConnection(dialect)
    quoted = quote_identifier(name)

    ClickHouseDialect.has_database(conn, name)
    dialect.has_table(conn, name)
    dialect.has_table(conn, "t", schema=name)
    dialect.get_table_names(conn, schema=name)
    inspector.get_columns(conn, name)
    inspector.get_dictionary_create_sql(conn, name)

    assert conn.executed == [
        (f"EXISTS DATABASE {quoted}", {}),
        (f"EXISTS TABLE {quoted}", {}),
        (f"EXISTS TABLE {quoted}.{quote_identifier('t')}", {}),
        (f"SHOW TABLES FROM {quoted}", {}),
        (f"DESCRIBE TABLE {quoted}", {}),
        (f"SHOW CREATE DICTIONARY {quoted}", {}),
    ]
