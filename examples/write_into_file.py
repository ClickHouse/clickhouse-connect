import clickhouse_connect

if __name__ == "__main__":
    query = "SELECT number, toString(number) AS number_as_str FROM system.numbers LIMIT 5"
    with (
        clickhouse_connect.get_client(interface="http") as client,
        client.raw_stream(query=query, fmt="CSVWithNames") as stream,
        open("output.csv", "wb") as file,
    ):
        for chunk in stream:
            file.write(chunk)
