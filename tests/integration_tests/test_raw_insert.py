from collections.abc import Callable
from pathlib import Path

import pytest

from clickhouse_connect.driver import Client
from clickhouse_connect.driver.exceptions import DatabaseError

pytestmark = pytest.mark.http_only("Raw inserts are unavailable over TCP")


def test_raw_insert(param_client: Client, call, table_context: Callable):
    with table_context("test_raw_insert", ["`weir'd` String", "value String"]):
        csv = "value1\nvalue2"
        call(param_client.raw_insert, "test_raw_insert", ['"weir\'d"'], csv.encode(), fmt="CSV")
        result = call(param_client.query, "SELECT * FROM test_raw_insert")
        assert result.result_set[1][0] == "value2"

        call(param_client.command, "TRUNCATE TABLE test_raw_insert")
        tsv = "weird1\tvalue__`2\nweird2\tvalue77"
        call(param_client.raw_insert, "test_raw_insert", ["`weir'd`", "value"], tsv, fmt="TSV")
        result = call(param_client.query, "SELECT * FROM test_raw_insert")
        assert result.result_set[0][1] == "value__`2"
        assert result.result_set[1][1] == "value77"


def test_raw_insert_compression(param_client: Client, call, table_context: Callable):
    data_file = f"{Path(__file__).parent}/movies.csv.gz"
    with open(data_file, mode="rb") as movies_file:
        data = movies_file.read()
    with table_context("test_gzip_movies", ["movie String", "year UInt16", "rating Decimal32(3)"]):
        call(
            param_client.raw_insert,
            "test_gzip_movies",
            None,
            data,
            fmt="CSV",
            compression="gzip",
            settings={"input_format_allow_errors_ratio": 0.2, "input_format_allow_errors_num": 5},
        )
        res = call(param_client.query, "SELECT count() as count, sum(rating) as rating, max(year) as year FROM test_gzip_movies").first_item
        assert res["count"] == 248
        assert res["year"] == 2022


def test_raw_insert_generator_raises_server_error(param_client: Client, call, client_mode):
    def chunks():
        for start in range(0, 400000, 10000):
            yield "".join(f"{value}\n" for value in range(start, start + 10000)).encode()

    async def async_chunks():
        for chunk in chunks():
            yield chunk

    body = async_chunks() if client_mode == "async" else chunks()
    # The server answers before it has read the whole body only when it will close the connection.
    with pytest.raises(DatabaseError, match="UNKNOWN_TABLE"):
        call(param_client.raw_insert, "missing_table", ["x"], body, fmt="CSV", transport_settings={"Connection": "close"})
