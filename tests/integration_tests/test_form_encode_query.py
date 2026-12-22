from collections.abc import Callable

import pytest

from clickhouse_connect.driver import Client
from clickhouse_connect.driver.binding import MAX_FORM_QUERY_BYTES, MAX_URL_BIND_PARAM_LENGTH, bind_query, use_form_encoding

pytestmark = pytest.mark.http_only("HTTP form encoding")


def test_form_encode_query_basic(client_factory, call, table_context: Callable):
    """Test that form_encode_query sends parameters as form data"""
    form_client = client_factory(form_encode_query_params=True)

    with table_context("test_form_encode", ["id UInt32", "name String", "value Float64"]):
        call(
            form_client.insert,
            "test_form_encode",
            [
                [1, "test1", 10.5],
                [2, "test2", 20.3],
                [3, "test3", 30.7],
            ],
        )

        result = call(form_client.query, "SELECT * FROM test_form_encode WHERE id = {id:UInt32}", parameters={"id": 2})
        assert result.row_count == 1
        assert result.first_row[1] == "test2"

        result = call(
            form_client.query,
            "SELECT * FROM test_form_encode WHERE name = {name:String} AND value > {val:Float64}",
            parameters={"name": "test3", "val": 25.0},
        )
        assert result.row_count == 1
        assert result.first_row[0] == 3


def test_form_encode_with_arrays(client_factory, call, table_context: Callable):
    """Test form_encode_query with array parameters"""
    form_client = client_factory(form_encode_query_params=True)

    with table_context("test_form_arrays", ["id UInt32", "tags Array(String)"]):
        call(
            form_client.insert,
            "test_form_arrays",
            [
                [1, ["tag1", "tag2"]],
                [2, ["tag2", "tag3"]],
                [3, ["tag1", "tag3"]],
            ],
        )

        result = call(form_client.query, "SELECT * FROM test_form_arrays WHERE has(tags, {tag:String})", parameters={"tag": "tag3"})
        assert result.row_count == 2

        ids = [1, 3]
        result = call(form_client.query, "SELECT * FROM test_form_arrays WHERE id IN {ids:Array(UInt32)}", parameters={"ids": ids})
        assert result.row_count == 2
        assert sorted([row[0] for row in result.result_rows]) == [1, 3]


def test_form_encode_raw_query(client_factory, call):
    """Test form_encode_query with raw_query method"""
    form_client = client_factory(form_encode_query_params=True)

    result = call(form_client.raw_query, "SELECT {a:Int32} + {b:Int32} as sum", parameters={"a": 10, "b": 20})

    assert b"30" in result


def test_form_encode_vs_regular(client_factory, param_client: Client, call, table_context: Callable):
    """Verify that form_encode_query produces same results as regular parameter handling"""
    regular_client = client_factory(form_encode_query_params=False)

    form_client = client_factory(form_encode_query_params=True)

    with table_context("test_comparison", ["id UInt32", "text String", "score Float64"]):
        call(
            param_client.insert,
            "test_comparison",
            [[i, f"text_{i}", i * 1.5] for i in range(1, 11)],
        )

        query = "SELECT * FROM test_comparison WHERE id > {min_id:UInt32} AND score < {max_score:Float64} ORDER BY id"
        params = {"min_id": 3, "max_score": 12.0}

        regular_result = call(regular_client.query, query, parameters=params)
        form_result = call(form_client.query, query, parameters=params)

        assert regular_result.result_rows == form_result.result_rows
        assert regular_result.row_count == form_result.row_count


def test_form_encode_nullable_params(client_factory, call):
    """Test form_encode_query with nullable parameters"""
    form_client = client_factory(form_encode_query_params=True)

    result = call(form_client.query, "SELECT {val:Nullable(String)} IS NULL as is_null", parameters={"val": None})
    assert result.first_row[0] == 1

    result = call(form_client.query, "SELECT {val:Nullable(String)} as value", parameters={"val": "test_value"})
    assert result.first_row[0] == "test_value"


def test_form_encode_schema_probe_query(client_factory, call, table_context: Callable):
    """Test that schema-probe queries (LIMIT 0) work correctly with form_encode_query_params"""
    form_client = client_factory(form_encode_query_params=True)

    # Test with a simple LIMIT 0 query
    result = call(form_client.query, "SELECT name, database, NOW() as dt FROM system.tables LIMIT 0")
    assert result.column_names == ("name", "database", "dt")
    assert len(result.column_types) == 3
    assert len(result.result_set) == 0

    # Test with LIMIT 0 and parameters
    with table_context("test_schema_probe", ["id UInt32", "name String", "value Float64"]):
        result = call(form_client.query, "SELECT * FROM test_schema_probe WHERE id = {id:UInt32} LIMIT 0", parameters={"id": 1})
        assert result.column_names == ("id", "name", "value")
        assert len(result.column_types) == 3
        assert len(result.result_set) == 0

        # Test with complex query and parameters
        result = call(
            form_client.query,
            "SELECT id, name, value * {multiplier:Float64} as adjusted_value "
            "FROM test_schema_probe "
            "WHERE name = {filter_name:String} LIMIT 0",
            parameters={"multiplier": 2.5, "filter_name": "test"},
        )
        assert result.column_names == ("id", "name", "adjusted_value")
        assert len(result.column_types) == 3
        assert len(result.result_set) == 0


def test_auto_form_encode_large_params(client_factory, call):
    """Large parameter payloads are auto-promoted to form data without enabling the flag"""
    default_client = client_factory()
    assert default_client.form_encode_query_params is False

    ids = list(range(3000))
    query = "SELECT 1 WHERE 0 IN {ids:Array(UInt64)}"
    final_query, bind_params = bind_query(query, {"ids": ids})
    # Payload exceeds the URL budget, so the default client must route it through the body
    assert use_form_encoding(final_query, bind_params) is True

    result = call(
        default_client.query,
        "SELECT count() FROM numbers(5000) WHERE number IN {ids:Array(UInt64)}",
        parameters={"ids": ids},
    )
    assert result.first_row[0] == 3000


@pytest.mark.parametrize("header", ["Content-Type", "content-type"])
def test_form_encode_with_custom_content_type(client_factory, call, header):
    """A custom Content-Type header does not replace the multipart Content-Type of the form"""
    form_client = client_factory(form_encode_query_params=True, headers={header: "text/plain"})

    result = call(form_client.query, "SELECT {x:UInt32} + 1", parameters={"x": 12})
    assert result.first_row[0] == 13

    result = call(form_client.query, "SELECT {x:UInt32}", parameters={"x": 79}, transport_settings={header.upper(): "text/plain"})
    assert result.first_row[0] == 79


def test_auto_form_encode_large_params_with_custom_content_type(client_factory, call):
    """Large parameters move to a multipart form also when the client has a custom Content-Type header"""
    client = client_factory(headers={"Content-Type": "text/plain"})

    result = call(
        client.query,
        "SELECT count() FROM numbers(5000) WHERE number IN {ids:Array(UInt64)}",
        parameters={"ids": list(range(3000))},
    )
    assert result.first_row[0] == 3000


def test_auto_form_encode_raw_query_large_params(client_factory, call):
    """raw_query auto-promotes large parameter payloads on a default client"""
    default_client = client_factory()

    ids = list(range(3000))
    result = call(
        default_client.raw_query,
        "SELECT count() FROM numbers(5000) WHERE number IN {ids:Array(UInt64)}",
        parameters={"ids": ids},
    )
    assert b"3000" in result


def test_auto_form_encode_skipped_for_large_query(client_factory, call):
    """SQL too large for a form field stays on the body path even with large parameters"""
    default_client = client_factory()
    # Exceed the form field cap while staying below max_query_size (262144 bytes).
    query_size = MAX_FORM_QUERY_BYTES + MAX_FORM_QUERY_BYTES // 2
    big = "x" * query_size
    result = call(
        default_client.query,
        "SELECT length('" + big + "') AS n, length({p:String}) AS p",
        parameters={"p": "y" * (MAX_URL_BIND_PARAM_LENGTH + 1)},
    )
    assert result.first_row == (query_size, MAX_URL_BIND_PARAM_LENGTH + 1)


def test_auto_form_encode_query_near_field_limit(client_factory, call):
    """SQL below the field cap keeps large parameters out of the URL."""
    default_client = client_factory()
    query = "SELECT length({p_0:String}) /*"
    query += "x" * (130_500 - len(query) - len("*/")) + "*/"
    parameters = {f"p_{i}": "x" * 4000 for i in range(300)}
    result = call(default_client.query, query, parameters=parameters)
    assert result.first_row == (4000,)
