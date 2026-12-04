import pytest

from clickhouse_connect.datatypes.registry import get_from_name
from clickhouse_connect.driver._backend.tcpinsert import insert_statement, validate_insert_schema
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.insert import InsertContext


def test_insert_statement_quotes_columns():
    context = InsertContext("`db.with.dot`.`events`", ["user id", "has`tick", '"already quoted"'], [get_from_name("UInt64")] * 3)
    statement = insert_statement(context)
    assert statement == 'INSERT INTO `db.with.dot`.`events` (`user id`, `has\\`tick`, "already quoted") FORMAT Native'


@pytest.mark.parametrize(
    ("names", "server_names", "error"),
    [
        (["a", "b"], ["b", "a"], None),
        (["a", "b"], ["a"], "missing.*b"),
        (["a"], ["a", "b"], "unexpected.*b"),
        (["a", "b"], ["a", "c"], "missing.*b.*unexpected.*c"),
        (["a", "a"], ["a"], r"duplicate columns in context \['a'\]"),
        (["a"], ["a", "a"], r"duplicate columns in server schema \['a'\]"),
    ],
)
def test_validate_insert_schema(names, server_names, error):
    context = InsertContext("events", names, [get_from_name("UInt64")] * len(names))
    schema = [(name, "String") for name in server_names]
    if error is None:
        validate_insert_schema(context, schema)
    else:
        with pytest.raises(ProgrammingError, match=error):
            validate_insert_schema(context, schema)
