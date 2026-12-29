# Migrate from clickhouse-driver to ClickHouse Connect over TCP

Keep your ClickHouse server, database, and native TCP endpoint. Update the Python connection and method calls, then compare the results your application uses. ClickHouse Connect's native TCP interface is experimental.

Install a TCP-enabled release of ClickHouse Connect with its core dependency:

```sh
pip install "clickhouse-connect[tcp]"
```

## Change the connection

| `clickhouse-driver` | ClickHouse Connect |
| --- | --- |
| `Client(host, user=..., password=...)` | `get_client(host=host, username=..., password=..., interface="tcp")` |
| `Client(host, secure=True, ...)` | `get_client(host=host, interface="tcps", ...)` |
| `Client.from_url("clickhouse://...")` | `get_client(dsn="tcp://...")` |
| `Client.from_url("clickhouses://...")` | `get_client(dsn="tcps://...")` |
| `ca_certs`, `certfile`, `keyfile` | `ca_cert`, `client_cert`, `client_cert_key` |
| `disconnect()` | `close()` or a `with` block |

Select `tcp` or `tcps` explicitly. The default ports are 9000 and 9440. Keep your explicit port if you use a custom endpoint. Use `tcps` and keep certificate verification enabled for ClickHouse Cloud or other TLS endpoints. Review DSN options individually before carrying them over. In particular, `alt_hosts` and `round_robin` need an external load balancer or application-managed routing. Compression is on by default in ClickHouse Connect TCP. Set `compress=False` if you need to preserve uncompressed traffic.

## Split `execute()` into reads, writes, and commands

These examples use the local ClickHouse default user without a password. The user needs permission to create temporary tables. Run each example independently. Both print `[(79, 'purchase')]` for the query and then the two streamed rows. [Local server setup](CONTRIBUTING.md#start-clickhouse-in-docker)

**Before**

```python
from clickhouse_driver import Client

with Client("localhost", user="default", port=9000) as client:
    client.execute("CREATE TEMPORARY TABLE migration_events (id UInt64, event String)")
    client.execute(
        "INSERT INTO migration_events (id, event) VALUES",
        [(13, "view"), (79, "purchase")],
    )
    print(client.execute(
        "SELECT id, event FROM migration_events WHERE id >= %(minimum)s ORDER BY id",
        {"minimum": 79},
    ))
    for row in client.execute_iter("SELECT id, event FROM migration_events ORDER BY id"):
        print(row)
```

**After**

```python
from clickhouse_connect import get_client

with get_client(host="localhost", username="default", interface="tcp") as client:
    client.command("CREATE TEMPORARY TABLE migration_events (id UInt64, event String)")
    client.insert("migration_events", [(13, "view"), (79, "purchase")], column_names=["id", "event"])
    result = client.query(
        "SELECT id, event FROM migration_events WHERE id >= %(minimum)s ORDER BY id",
        parameters={"minimum": 79},
    )
    print(result.result_rows)
    with client.query_rows_stream("SELECT id, event FROM migration_events ORDER BY id") as rows:
        for row in rows:
            print(row)
```

| Replace | With |
| --- | --- |
| `execute(..., with_column_types=True)` | Read `result_rows`, `column_names`, and `column_types` from `QueryResult`. The types are objects. Use `column_type.name` for the type name. |
| `execute(..., columnar=True)` | Read `result_columns` from `query(..., column_oriented=True)`. For inserts, pass `column_oriented=True` to `insert()`. |
| `execute_iter(..., chunk_size=N)` | Use `query_rows_stream()` and batch the iterator in groups of `N` if needed. `query_row_block_stream()` yields blocks with variable sizes. |
| `query_dataframe()` and `insert_dataframe()` | Use `query_df()` and `insert_df()`. Check column names and dtypes. Pass `column_names` to `insert_df()` if the DataFrame columns need to map to different table column names. |
| `execute(..., query_id=...)` | Put `query_id` in the method's `settings` dictionary. |

For bulk inserts, pass the table name and an ordered set of column names. Convert dict rows to sequences in that order. If the source is a generator, materialize it in bounded batches. `insert()` returns a `QuerySummary`. On TCP, `written_rows` counts rows sent. If an insert raises after sending data, some rows may have committed. Check the result or use an idempotent write strategy before retrying.

Existing `%(name)s` read parameters can stay. For server-side binds such as `{minimum:UInt64}`, keep the typed placeholders and pass `parameters={"minimum": 79}`. ClickHouse Connect detects them in the SQL. Remove the `clickhouse-driver` client-side option `server_side_params` from the settings dictionary.

## Update DB-API, SQLAlchemy, and concurrent workers

For DB-API, change the import and set `interface="tcp"` or `"tcps"`. `cursor.execute()`, `executemany()`, and fetch methods still apply. Check any assumptions about `rowcount`, `description`, and exception types.

```python
from clickhouse_connect import dbapi

with dbapi.connect(host="localhost", username="default", interface="tcp") as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT %(value)s", {"value": 79})
        print(cursor.fetchone())
```

`clickhouse-driver` DB-API creates a client for each cursor. ClickHouse Connect DB-API cursors share the connection's client. A TCP client runs one operation at a time, so give concurrent workers separate connections when they need parallel queries. Finish or close a stream before using its client for another operation.

For synchronous SQLAlchemy, use the `clickhousedb://` dialect and set `interface=tcp` in the URL. Install `clickhouse-connect[sqlalchemy,tcp]`. Share the engine across workers and check out a connection in each worker.

```python
from sqlalchemy import create_engine

engine = create_engine(
    "clickhousedb://default@localhost:9000/default?interface=tcp",
    pool_size=4,
    max_overflow=0,
    pool_timeout=10,
)
try:
    with engine.connect() as connection:
        print(connection.exec_driver_sql("SELECT 79").scalar_one())
finally:
    engine.dispose()
```

Each pooled TCP connection has its own server session. `SET` statements and temporary tables can persist when the pool gives you the same connection and disappear on reconnect. Prefer per-query or client settings for values that must survive a reconnect. Async SQLAlchemy uses HTTP. For async native TCP, use `get_async_client(interface="tcp")` directly.

## Check these before switching traffic

- **Types and errors.** Compare representative rows, column types, and DataFrame dtypes. Include nullable values, timezones, decimals, and any complex types you use. Test malformed input and use ClickHouse Connect's exception classes. Validate the values you insert if you relied on `types_check` or implicit conversions.
- **Special APIs.** `external_tables` has no equivalent on ClickHouse Connect TCP. If you need per-query external data, use ClickHouse Connect HTTP with `ExternalData`, or load the data into a table before querying over TCP. Review workflows that depend on `execute_with_progress()`, `last_query`, or `cancel()`. To stop consuming rows, exit the stream's `with` block. To track a query separately, assign a `query_id` and use ClickHouse's query monitoring.
- **Failure behavior.** Check that the application recovers from a timeout or disconnect, recreates needed session state, and handles uncertain insert outcomes. Compare rows and counts on a scratch table before redirecting application writes.

See the [ClickHouse Connect native TCP reference](https://clickhouse.com/docs/integrations/language-clients/python/driver-api#native-tcp-interface) for supported options and limits. The source API mappings were checked against `clickhouse-driver` 0.2.11 and the upstream [client](https://github.com/mymarilyn/clickhouse-driver/blob/b26f18bc01e1527b6e8759dbd40efd5fdc5787cd/clickhouse_driver/client.py) and [DB-API connection](https://github.com/mymarilyn/clickhouse-driver/blob/b26f18bc01e1527b6e8759dbd40efd5fdc5787cd/clickhouse_driver/dbapi/connection.py) source.
