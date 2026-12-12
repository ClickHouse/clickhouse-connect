import string
from collections.abc import Callable
from datetime import date

import pytest

from clickhouse_connect.driver import Client
from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.exceptions import DatabaseError
from clickhouse_connect.driver.options import arrow

pytestmark = pytest.mark.http_only("Arrow queries and inserts are unavailable over TCP")


def test_arrow(param_client: Client, call, table_context: Callable):
    if not arrow:
        pytest.skip("PyArrow package not available")
    with table_context("test_arrow_insert", ["animal String", "legs Int64"]):
        n_legs = arrow.array([2, 4, 5, 100] * 50)
        animals = arrow.array(["Flamingo", "Horse", "Brittle stars", "Centipede"] * 50)
        names = ["legs", "animal"]
        insert_table = arrow.Table.from_arrays([n_legs, animals], names=names)
        call(param_client.insert_arrow, "test_arrow_insert", insert_table)
        result_table = call(param_client.query_arrow, "SELECT * FROM test_arrow_insert", use_strings=False)
        arrow_schema = result_table.schema
        assert arrow_schema.field(0).name == "animal"
        assert arrow_schema.field(0).type == arrow.binary()
        assert arrow_schema.field(1).name == "legs"
        assert arrow_schema.field(1).type == arrow.int64()
        assert arrow.compute.sum(result_table["legs"]).as_py() == 5550
        assert len(result_table.columns) == 2

    arrow_table = call(param_client.query_arrow, "SELECT number from system.numbers LIMIT 500", settings={"max_block_size": 50})
    arrow_schema = arrow_table.schema
    assert arrow_schema.field(0).name == "number"
    assert arrow_schema.field(0).type.id == 8
    assert arrow_table.num_rows == 500


@pytest.mark.parametrize("input_kind", ["arrow", "pandas", "polars"])
@pytest.mark.parametrize("target_kind", ["unqualified", "database", "quoted", "qualified"])
def test_arrow_insert_quoted_identifiers(param_client, call, table_context, test_db, input_kind, target_kind):
    if not arrow:
        pytest.skip("PyArrow package not available")
    data = arrow.table({"id": [13, 79]})
    insert = param_client.insert_arrow
    if input_kind == "pandas":
        pd = pytest.importorskip("pandas")
        data = data.to_pandas(types_mapper=pd.ArrowDtype)
        insert = param_client.insert_df_arrow
    elif input_kind == "polars":
        pl = pytest.importorskip("polars")
        data = pl.from_arrow(data)
        insert = param_client.insert_df_arrow

    # Use a separate database requiring quoting so the explicit database path is exercised.
    database = f"{test_db}-arrow"
    quoted_database = quote_identifier(database)
    table = "arrow insert-table"
    quoted_table = quote_identifier(table)
    call(param_client.command, f"CREATE DATABASE {quoted_database}")
    try:
        target = quoted_table if target_kind == "unqualified" else f"{quoted_database}.{quoted_table}"
        with table_context(target, ["id Int64"]):
            if target_kind == "unqualified":
                call(insert, table, data)
            elif target_kind == "database":
                call(insert, table, data, database=database)
            elif target_kind == "quoted":
                call(insert, quoted_table, data, database=quoted_database)
            else:
                # A qualified table takes precedence over the separate database argument.
                call(insert, target, data, database="unused_database")
            result = call(param_client.query, f"SELECT id FROM {target} ORDER BY id")
            assert result.result_rows == [(13,), (79,)]
    finally:
        call(param_client.command, f"DROP DATABASE {quoted_database}")


@pytest.mark.parametrize("input_kind", ["arrow", "pandas"])
def test_arrow_insert_field_names_are_exact_names(param_client, call, table_context, input_kind):
    if not arrow:
        pytest.skip("PyArrow package not available")
    pd = pytest.importorskip("pandas") if input_kind == "pandas" else None
    insert = param_client.insert_df_arrow if pd else param_client.insert_arrow

    def data(**columns):
        table = arrow.table({name: arrow.array(values, arrow.uint32()) for name, values in columns.items()})
        return table.to_pandas(types_mapper=pd.ArrowDtype) if pd else table

    # An Arrow field name is an exact column name, also when it starts and ends with a backtick.
    with table_context("test_arrow_exact_names", ["`\\`x\\`` UInt32", "x UInt32"]):
        call(insert, "test_arrow_exact_names", data(**{"`x`": [13], "x": [79]}))
        assert call(param_client.query, "SELECT `\\`x\\``, x FROM test_arrow_exact_names").result_rows == [(13, 79)]
    with table_context("test_arrow_quoted_name", ["x UInt32"]):
        with pytest.raises(DatabaseError) as error:
            call(insert, "test_arrow_quoted_name", data(**{"`x`": [13]}))
        assert error.value.code == 16
        assert call(param_client.command, "SELECT count() FROM test_arrow_quoted_name") == 0


def test_arrow_stream(param_client: Client, call, table_context, consume_stream):
    if not arrow:
        pytest.skip("PyArrow package not available")
    with table_context("test_arrow_insert", ["counter Int64", "letter String"]):
        counter = arrow.array(range(1000000))
        alphabet = string.ascii_lowercase
        letter = arrow.array([alphabet[x % 26] for x in range(1000000)])
        names = ["counter", "letter"]
        insert_table = arrow.Table.from_arrays([counter, letter], names=names)
        call(param_client.insert_arrow, "test_arrow_insert", insert_table)
        stream = call(param_client.query_arrow_stream, "SELECT * FROM test_arrow_insert", use_strings=True)
        result_tables = []

        def process(table):
            result_tables.append(table)

        consume_stream(stream, process)

        # Hopefully we made the table long enough we got multiple tables in the query
        assert len(result_tables) > 1
        total_rows = 0
        for table in result_tables:
            assert table.num_columns == 2
            arrow_schema = table.schema
            assert arrow_schema.field(0).name == "counter"
            assert arrow_schema.field(0).type == arrow.int64()
            assert arrow_schema.field(1).name == "letter"
            assert arrow_schema.field(1).type == arrow.string()
            assert table.column(1)[0].as_py() == alphabet[table.column(0)[0].as_py() % 26]
            total_rows += table.num_rows
        assert total_rows == 1000000


def test_arrow_queries_with_trailing_semicolon(param_client: Client, call, consume_stream):
    if not arrow:
        pytest.skip("PyArrow package not available")

    table = call(param_client.query_arrow, "SELECT 13;")
    assert table.column(0).to_pylist() == [13]

    batches = []
    stream = call(param_client.query_arrow_stream, "SELECT 79; -- trailing comment")
    consume_stream(stream, batches.append)
    assert [value for batch in batches for value in batch.column(0).to_pylist()] == [79]


def test_arrow_map(param_client: Client, call, table_context: Callable):
    if not arrow:
        pytest.skip("PyArrow package not available")
    with table_context(
        "test_arrow_map", ["trade_date Date, code String", "kdj Map(String, Float32)", "update_time DateTime DEFAULT now()"]
    ):
        data = [[date(2023, 10, 15), "C1", {"k": 2.5, "d": 0, "j": 0}], [date(2023, 10, 16), "C2", {"k": 3.5, "d": 0, "j": -0.372}]]
        call(
            param_client.insert,
            "test_arrow_map",
            data,
            column_names=("trade_date", "code", "kdj"),
            settings={"insert_deduplication_token": "10381"},
        )
        arrow_table = call(param_client.query_arrow, "SELECT * FROM test_arrow_map ORDER BY trade_date", use_strings=True)
        assert isinstance(arrow_table.schema, arrow.Schema)
        call(param_client.insert_arrow, "test_arrow_map", arrow_table, settings={"insert_deduplication_token": "10382"})
        assert 4 == call(param_client.command, "SELECT count() FROM test_arrow_map")
