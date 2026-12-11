#!/usr/bin/env python3

import argparse

import clickhouse_connect


def main() -> None:
    parser = argparse.ArgumentParser(description="Insert and query rows on a local ClickHouse server.")
    parser.add_argument("--interface", choices=("http", "tcp"), default="http")
    args = parser.parse_args()

    with clickhouse_connect.get_client(host="localhost", interface=args.interface) as client:
        client.command("CREATE TEMPORARY TABLE quickstart (key UInt32, value String, metric Float64)")
        try:
            client.insert(
                "quickstart",
                [(1000, "String Value 1000", 5.233), (2000, "String Value 2000", -107.04)],
                column_names=["key", "value", "metric"],
            )
            result = client.query("SELECT max(key), avg(metric) FROM quickstart")
            print(result.result_rows)
        finally:
            client.command("DROP TEMPORARY TABLE IF EXISTS quickstart")


if __name__ == "__main__":
    main()
