# ClickHouse Connect ChangeLog

This changelog covers the `clickhouse-connect` driver. The independently versioned
`clickhouse-connect-core` Rust binding has a [separate changelog](rust/ch-core-py/CHANGELOG.md).

## UNRELEASED

### Bug Fixes

- Fixed `Geometry` column prefix handling over HTTP with `native_codec="python"` against ClickHouse 27.1 and later, where ClickHouse added `GeometryCollection` (`Array(Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon))`) as the eighth member of `Geometry` and added its 8-byte Variant column prefix. On ClickHouse 27.1 and later, the Python codec selects 8 alternatives (preserving 7 alternatives on ClickHouse 26.12 and earlier), decodes all 8 members (including `GeometryCollection`), and inserts the 7 existing geometry types (`GeometryCollection` inserts are not yet supported). Over HTTP with `native_codec="rust"`, `Geometry` inserts fall back to the Python codec and `native_codec="rust_strict"` raises `NotSupportedError`; Rust `Geometry` queries on 27.1+ still fail until `clickhouse-connect-core` supports the 8-member prefix, so use `native_codec="python"` over HTTP as the query workaround. On the TCP interface, `native_codec="python"` does not bypass `clickhouse-connect-core`'s block parser (`TcpConnection.feed` / `insert_data`), so TCP `Geometry` inserts on 27.1+ raise `NotSupportedError` before upload and TCP `Geometry` queries and commands still fail until `clickhouse-connect-core` is updated. Closes [#1539](https://github.com/ClickHouse/clickhouse-connect/issues/1539).
- The async HTTPS client now trusts only the CAs in `ca_cert` when set, as the sync client already did. Before, it also trusted the system CA store. Include all CAs you need in the `ca_cert` bundle.
- An `https://` DSN now selects HTTPS when no `interface` is set. Before, it used plain HTTP unless `secure` was enabled or the port was 443 or 8443. With no port specified, it now defaults to port 8443. If the server only serves plain HTTP, use an `http://` DSN or pass `interface="http"`.
- HTTP clients now log a warning when TLS options are set on the `http` interface or when `interface="http"` is used with `secure=True` or an `https://` DSN. Boolean `verify` values and `server_host_name` do not trigger the TLS option warning.
- Importing `clickhouse-connect` no longer disables urllib3's `InsecureRequestWarning` for the whole process. Synchronous HTTPS clients with `verify=False` now show it by default. To hide it, use `warnings.filterwarnings("ignore", category=urllib3.exceptions.InsecureRequestWarning)`.
- `verify` and `secure` accept booleans, integers `0` and `1`, and the strings `1`, `on`, `true`, `y`, `yes`, `0`, `off`, `false`, `n`, and `no`, ignoring case and surrounding spaces. Before, `verify=None`, `verify=1`, and `verify="on"` turned certificate checks off, and `secure=1`, `secure="1"`, and `secure="yes"` did not enable TLS. These values now enable certificate checks or TLS. `secure=None` still defaults to false. `verify="proxy"` still enables verification and defaults to proxy TLS mode. Other `secure` values and other `verify` values on TLS connections raise `ProgrammingError` instead of being treated as false. A `secure` DSN query parameter now raises a `TypeError` that points to the `secure` keyword, instead of an unexpected keyword argument error.
- Inserts could silently store a value under the wrong `Variant` member, and reads with the Python codec could return swapped members. Reads and inserts without explicit types now use the member order sent by the server. On ClickHouse before 26.5, inserts with explicit types raise `NotSupportedError` if `from` or `values` tuple field names change the member order. Over TCP, an insert block whose `Variant` member order differs from the server's insert schema raises `ProgrammingError`. Preserving server order with the Rust codec requires `clickhouse-connect-core` 0.3.0 or later. With an older core, `rust` routes these inserts to the Python codec and `rust_strict` raises `NotSupportedError`.
  For explicit `Variant` types whose member order differs between the Rust and Python codecs, `rust_strict` raises `NotSupportedError`. `rust` falls back to the Python codec, or raises `NotSupportedError` when the declared types are unsafe for it.
- `insert_df` now accepts multiple rows for `Variant` columns without raising a NumPy truth value error.
- With `clickhouse-connect-core` 0.3.0 or later, the Rust codec decodes values in Dynamic shared storage whose type contains Dynamic, such as `Array(Dynamic)`, `Map` and `Tuple` values, mixed-type JSON arrays, and JSON typed paths. Before, row and column results could contain encoded bytes.
- With `clickhouse-connect-core` 0.3.0 or later, the Rust codec decodes JSON inside Dynamic columns into dictionaries in row and column results, including JSON held in shared storage. Before, it could return the encoded bytes.
- Synchronous inserts with the Rust codec no longer hang when reading or encoding input data raises `KeyboardInterrupt` or another `BaseException`. The insert raises the original exception.
- Asynchronous inserts now raise the original exception when reading or encoding input data raises `KeyboardInterrupt` or another `BaseException`. Previously the insert could report success after storing only part of the input.
- `insert_df` now preserves missing pandas values as NULL in `SimpleAggregateFunction` columns with nullable element types. Previously it could store zeros or NaNs, or raise an error for some element types, such as integers from a float column.
- With `clickhouse-connect-core` 0.3.0 or later, the Rust codec preserves the Python codec's NumPy scalar widths, nested null values, and datetime precision in arrays, tuples, maps, Variant, Dynamic, and JSON columns returned by `query_np`, `query_df`, and their streams. Before, these cells could contain plain Python `int`, `float`, and `datetime` values, and nested `DateTime64` could lose nanoseconds. For JSON values stored in shared data, `max_str_len` now limits path names and string values. As with the Python codec, nested `DateTime64` and `Time64` values with unsupported NumPy scales now raise `ProgrammingError` where their conversion needs those scales, and pandas and NumPy conversion errors pass through unwrapped. Binding validation errors still raise `DataError`. NumPy and pandas queries fall back to Python on older core wheels, while `rust_strict` reports the missing capability when the query runs.
- The Python codec now decodes Decimal values in Dynamic and JSON shared storage, matching the Rust codec. Previously it returned the raw encoded bytes. Compound values such as Array(Decimal) and Tuple(Decimal, String) now return lists and tuples containing `decimal.Decimal` values.
- The Python codec now decodes Enum8, Enum16, FixedString, Interval, and supported geo values in Dynamic and JSON shared storage, including empty containers and NULL values with FixedString types. Geometry values still return encoded data. Dynamic can return that data as UTF-8 text. In NumPy and pandas results, shared DateTime64 and Time64 values with scales that NumPy cannot represent now return Python datetime and timedelta values. Previously these values could return raw encoded bytes or strings containing binary metadata.
- The Python codec now returns a hex string for non-UTF-8 String values in Dynamic and JSON shared storage, as it does for plain String columns. Before, it returned raw bytes that included the type prefix.
- With the Rust codec, `query_np` now returns `int64` arrays for top-level `LowCardinality(Interval*)` columns and NumPy integer cells for nullable ones, as the Python codec does.
- The compiled response buffer now raises Python exceptions for invalid read lengths or allocation failures that could previously crash the process.
- On all interfaces, the compiled response buffer now closes its source when garbage collection collects it in a reference cycle. Before, the close could be skipped or raise an unraisable `AttributeError`. For async streams the close now runs on the stream's event loop, so a collection inside an async stream queue's lock no longer deadlocks.
- The synchronous HTTP client now honors client settings for progress headers, their interval, and `wait_end_of_query`. Use query settings to override these values for one query. Closes [#1303](https://github.com/ClickHouse/clickhouse-connect/issues/1303).
- The sync client now raises client-side serialization errors from `insert`, `insert_df` and `data_insert` when `wait_for_async_insert=0` and insert compression is off. Before, the call returned success and stored no rows.
- With the Rust codec, `query_df` and `query_df_stream` now read columns such as `SimpleAggregateFunction(f, Nullable(SimpleAggregateFunction(g, Int32)))`, including integer and interval values. Before, these queries could raise `TypeError: data type 'SimpleAggregateFunction' not understood`. With `use_extended_dtypes=False`, blocks with no NULLs keep their integer width, as with the Python codec. Deeper alias chains need `clickhouse-connect-core` 0.3.0 or later.
- An async stream that is dropped before it is fully read now closes its response and releases its connection. Before, `AsyncClient.close()` could hang, and so could interpreter exit for Arrow streams.
- In earlier 1.x releases, an HTTP client with `token_provider` could retry a write automatically after ClickHouse error 516. Both HTTP clients now raise the original write error. If the response omits `X-ClickHouse-Query-Id`, the client refreshes the token for the next request. Check the outcome before retrying the write yourself. A materialized view can raise 516 after an insert has stored rows. Closes [#1239](https://github.com/ClickHouse/clickhouse-connect/issues/1239).
- The async client now reads the full insert response before it closes it, as the sync client does, so `insert`, `raw_insert` and the other insert methods can return an eligible keep-alive connection to the pool. Before, the async client read only the headers. When the client had not yet received the end of the response, it closed the connection, so later inserts could open new connections and the server could log a socket error. A connection that fails while the async client reads the insert response now raises `OperationalError`, as in the sync client. Before, the insert returned without an error. The async `ping` now also reads its response, so it keeps the connection. Closes [#1254](https://github.com/ClickHouse/clickhouse-connect/issues/1254).
- `AsyncClient` streaming queries and `raw_stream` now read the data that `aiohttp` already buffered before they raise a mid-stream read error. Before, the last rows and the server exception at the end of the body could be lost, and the query raised `Stream failed during read (connection closed by server)` instead of the real ClickHouse error. Closes [#1249](https://github.com/ClickHouse/clickhouse-connect/issues/1249).
- With `compress="lz4"`, server error messages were cut short on the sync and async clients, so the exception `name` could be `None` and the end of the message was lost. Async `raw_query` and `command` with `transport_settings={"Accept-Encoding": "lz4"}` also returned a truncated body with no error. Both now return the full body. Closes [#1251](https://github.com/ClickHouse/clickhouse-connect/issues/1251).
- Client-side and server-side query parameters now bind `pathlib` paths as escaped strings. Previously, client-side binding inserted the path text directly into SQL. Server-side binding sent the path text unescaped, so the server read backslash sequences such as `\t` and `\a` as tab and bell characters. If a query uses `'%s'` for a path, remove the quotes and use `%s`. Closes [#1185](https://github.com/ClickHouse/clickhouse-connect/issues/1185).

### Improvements

- With `clickhouse-connect-core` 0.3.0 or later, the Rust codec reads JSON columns faster in `query` results and row and column streams when no value needs shared-data decoding in Python.
- Added `clickhouse_connect.driver.sqltokens.scan_sql` to identify comments, literals, identifiers, and other lexical spans in SQL text.
- Query preparation is no longer slow on SQL with many unclosed `{name:` placeholders.
- Reduced peak memory when buffering encoded blocks for inserts.
- Native TCP uses larger socket reads, and the Rust codec decodes each TCP block in place with fewer copies.
- The Python codec inserts `IPv6Address` objects faster.
- Client creation is about 0.7 ms faster because the client reads the server settings by column instead of building a dict for each row.
- The generated HTTP User-Agent includes `protocol:http`.
- Added an experimental native TCP interface for the synchronous and asynchronous clients. Select it with `get_client(interface="tcp")`, `get_async_client(interface="tcp")`, or a `tcp://` DSN. The default port is 9000. Enable TLS with `secure=True`, `interface="tcps"`, a `tcps://` DSN, or port 9440. TLS defaults to port 9440 and accepts `verify`, `ca_cert`, `client_cert`, `client_cert_key`, `server_host_name`, and `tls_mode`. A client certificate needs a `username` unless `tls_mode` is `"strict"` or `"proxy"`, as on HTTPS. `tls_mode` has no other effect on TCP, because the server always tries the client certificate first. It needs `clickhouse-connect-core` 0.3.0 or later, installed with `pip install clickhouse-connect[tcp]`, and uses the Rust codec unless `native_codec="python"` is set. It supports queries, streaming, NumPy and Pandas results, `insert`, `insert_df`, `command`, `ping`, settings, and query parameters. Token authentication, raw and Arrow methods, `insert_file`, and external data raise `NotSupportedError` for now. An insert without `column_types`, `column_type_names` or `context` can upload without waiting for the server schema. Inserts with explicit types or a supplied insert context wait for the schema. TCP requests ZSTD responses by default. Use `compress=False` to disable TCP compression. Client settings are sent with `SET` on each new connection, and a reconnect runs the last `USE` again but loses `SET` state and temporary tables. On ClickHouse before 26.7, a query parameter name that conflicts with a server setting raises the server error and retires the connection so the next operation reconnects. On both TCP clients, `close_connections()` closes an idle connection at once, or closes it after the active operation finishes or its stream is closed. Defaults such as compression, `command()` result rendering, error naming, and reconnect behavior may change. See [Native TCP interface](docs/driver-api.mdx#native-tcp-interface).
  The native client name includes `protocol:tcp` and `mode:sync` or `mode:async`.

### Compatibility

- The `rust` extra now allows `clickhouse-connect-core` 0.3. The new `tcp` extra requires `clickhouse-connect-core>=0.3.0,<0.4`.

### Deprecations

- Python 3.10 support is deprecated and will be removed in a future release. Python 3.10 reached end of life in October 2026. Importing `clickhouse_connect` on Python 3.10 now emits a `FutureWarning`. Upgrade to Python 3.11 or later.

## 1.15.0rc2, 2026-12-16

### New Features

- Alembic now generates database creates and comment changes for `ClickHouseDatabase` declarations. Set `clickhousedb_drop_undeclared_databases=True` to drop undeclared databases when the same revision drops all their objects. Explicit migrations can use `op.create_clickhouse_database`, `op.modify_clickhouse_database_comment`, and `op.drop_clickhouse_database`.

## 1.15.0rc1, 2026-12-14

### New Features

- Alembic can autogenerate ordered create, replace, and drop operations for ordinary ClickHouse views and SQL functions registered with `register_entities`. Registering an ordinary view makes autogenerate drop undeclared views in compared schemas by default. Pass `clickhousedb_drop_undeclared_views=False` to keep them. Comparison is read-only by default, with an opt-in scratch view for SELECT definitions rewritten by the server.
- Alembic can autogenerate ordered create, modify, and drop operations for registered `ClickHouseMaterializedView` entities, including refreshable views. Registering a materialized view enables drops of undeclared materialized views in compared schemas. Pass `clickhousedb_drop_undeclared_materialized_views=False` to keep them.

### Bug Fixes

- SQLAlchemy reflection returns an empty column list for a parameterized view when ClickHouse cannot infer columns without arguments. Previously, the server error could also abort Alembic autogenerate.
- Insert type inference and SQLAlchemy reflection now compact multiline type names from `DESCRIBE TABLE`. This fixes inserts that rejected compact `typed_variant` names or stored values under the wrong `Variant` alternative.
- SQLAlchemy reflection and Alembic autogenerate now read complete catalog results when `query_limit` is set. Previously the limit could drop views, materialized views, SQL functions, skip indexes, and projections from reflection, make Alembic report changes for MergeTree settings left at their defaults, and make view, function, and projection comparison fail with "Server returned incomplete case-insensitive function metadata".
- The client no longer applies `query_limit` to `INSERT` statements. Previously it could silently omit rows from `INSERT ... SELECT` or append text to inline insert data. This includes the row copy in Alembic batch operations.
- With `server_side_params=True`, SQLAlchemy can now reflect view definitions, and Alembic autogenerate can read MergeTree setting defaults. Previously, view reflection raised a compile error, and Alembic could report changes for settings already at their defaults.
- Alembic autogenerate drops tables and dictionaries in dependency order, and the downgrade recreates them in reverse order. Before, a source table could drop before its dictionary and the migration stopped partway with code 630.
- Alembic autogenerate defers table drops until after ordinary and materialized view creates and edits. Tables whose names a new view reuses are dropped after the other view edits and before the new view is created.
- Alembic checks the database before a downgrade that replays a stored view definition referring to the database where the revision was generated.
- Alembic schema allowlists from `make_include_name` and `make_include_object` now apply to ordinary and materialized views, preventing autogenerated drops in excluded databases. If the session database is not `default`, pass it as `default_schema` to `make_include_name`. Otherwise autogenerate skips unqualified views.
- Alembic autogenerate raises `UnsupportedTableChangeError` when a column's `CODEC`, `TTL`, `ALIAS`, or `MATERIALIZED` option differs from the server. This includes options the model omits, and models without a declared engine. Before, autogenerate reported no change. Declare the server value or pass `clickhousedb_compare_table_options=False` to skip the check. If the server cannot normalize an option, for example under `readonly = 1` or without the `CREATE TEMPORARY TABLE` grant, the error marks it as unverified and names the server error.
- `make_include_name` and `make_include_object` accept `exclude_mv_pattern=None` to disable suffix filtering. The worked example uses it so regular tables whose names end in `_mv` are compared.

## 1.14.0, 2026-12-01

### Bug Fixes

- Autogenerated Alembic revisions preserve percent signs in ClickHouse column expressions and identifier quoting for SQLAlchemy columns used in engine keys. Materialized view operations now honor the schema for names that start with `(`.
- Enum labels in a type name passed to the client, for example in `column_types`, `column_type_names`, `get_from_name` or SQLAlchemy `JSON` `typed_paths`, now decode the same backslash escapes as the server parser. `\a`, `\v` and `\e` are control characters, `\xHH` is one byte and a run of `\xHH` bytes forms one UTF-8 character, `\N` is empty, and `\"`, `` \` ``, `\/` and `\=` lose the backslash. Before, these labels kept the escape text, so an insert of the label that the server stores raised `DataError`. A `\xHH` byte that is not valid UTF-8 is kept as a `surrogateescape` character and is written back as `\xHH` in the type name. SQLAlchemy and Alembic DDL built from such a type name now writes the decoded label. Type names that the server sends are not affected. Closes [#1191](https://github.com/ClickHouse/clickhouse-connect/issues/1191).
- SQLAlchemy `limit_by()` now converts `limit` and `offset` with `int()`, as `Select.limit()` does. A value that `int()` rejects, such as a non numeric string, now raises the `int()` error, usually `ValueError` or `TypeError`. Before, the value was written into the SQL as is. Numeric strings and negative counts still work. `True` now renders as `1` and `5.7` as `5`.
- SQLAlchemy `metadata.create_all()` and `metadata.drop_all()` now include `Dictionary` objects, which were silently skipped. `select(dictionary)` also compiles. When a dictionary uses a source table in the same metadata, call `dictionary.add_is_dependent_on(source_table)` to create the source first and drop the dictionary first.
- Dictionary creation now raises `sqlalchemy.exc.CompileError` for column comments, `CODEC`, `TTL`, `MATERIALIZED`, and `ALIAS` before sending SQL. This also applies to Alembic dictionary helpers and offline SQL. Column `server_default` and dictionary-level comments remain supported.
- SQLAlchemy dictionary reflection now reads attributes that have an array literal, such as `DEFAULT ['a', 'b']`, or the attribute options `EXPRESSION`, `HIERARCHICAL`, `BIDIRECTIONAL`, `INJECTIVE` and `IS_OBJECT_ID`. Before, an array literal with a comma raised `ValueError`, an option after a type such as `Nullable(String)` raised `CompileError`, and an option after a `DEFAULT` became part of `server_default`, for example `0 HIERARCHICAL`. Reflection does not keep these options, because `Dictionary` cannot create them. Closes [#1221](https://github.com/ClickHouse/clickhouse-connect/issues/1221) and [#1222](https://github.com/ClickHouse/clickhouse-connect/issues/1222).
- Alembic autogenerate now treats an array in redundant parentheses, such as `([a, b])`, the same as `[a, b]`. Before, a table with `order_by="([a, b])"` in the model and `ORDER BY [a, b]` on the server, or the reverse, raised `UnsupportedTableChangeError`, and a `ClickHouseIndex` with the expression `([a, b])` raised `IndexComparisonError`.
- Alembic `op.create_table` now keeps a table engine, `ClickHouseIndex`, or `ClickHouseProjection` passed positionally, as `sa.Table` does. Previously a positional engine failed with "requires an engine", and positional indexes and projections were dropped without an error. Migrations that worked around the drop, for example by adding the same index in a later migration, now fail on a fresh database and should drop the workaround. When both a positional engine and `clickhousedb_engine` or `clickhouse_engine` are given, the positional engine is used, as with `sa.Table`. Previously the keyword engine was used and the positional engine was ignored, so such a migration now creates a different engine on a fresh database.
- SQLAlchemy engine string arguments `zk_path`, `replica`, and `config_section` are now escaped, so values with quotes or backslashes render valid DDL and reflect back unchanged. Callers who escaped these values by hand should pass raw values.
- SQLAlchemy and Alembic DDL now raise `ValueError` for a setting name that is not a valid ClickHouse identifier, instead of interpolating it into the statement.
- Alembic `alter_column` with a new name now raises the missing `existing_type` error before renaming the column. Before, the rename ran first, so rerunning the fixed migration failed on the rename.
- `insert`, `insert_df`, `insert_arrow`, `insert_df_arrow`, and `insert_file` now quote each part of database-qualified table names and preserve prequoted parts. Previously, dotted text was interpreted as SQL and parts that needed quoting could fail. A quoted table name such as `` `a.b` `` now respects the `database` argument. Table function targets that start with `FUNCTION` or `TABLE FUNCTION` are still sent as written, and a leading `TABLE` keyword before a qualified or quoted table name still works. `raw_insert` still uses table SQL as written.
- `create_table` and `create_table_from_arrow_schema` now quote column names, including names with spaces, backticks, dots, or reserved words. Table names, engines, and engine parameters are still inserted as written.
- With the Python codec, NumPy integer scalars now insert into `Int128`, `UInt128`, `Int256` and `UInt256` columns without `AttributeError`. Other values that are not integers, such as `float` and `Decimal`, now raise `TypeError` instead of `AttributeError`. NumPy arrays and pandas columns, for example with dtype `float64` or `float32`, now insert into `BFloat16` columns without `ValueError`.
- With the Python codec, `Dynamic` values inside `Nested` or `SimpleAggregateFunction` columns, such as `Map(String, Nested(f1 Dynamic))` or `SimpleAggregateFunction(anyLast, Array(Dynamic))`, now insert as `String`, as top-level `Dynamic` values do. Previously, the server rejected these inserts because the Native block type did not match the encoded data.
- JSON string output in NumPy and pandas results and JSON inserts now accept NumPy scalars and arrays on both codecs.
- Row inserts now accept NumPy datetime64 scalars in DateTime and DateTime64 columns on both codecs, including nested values. Values use UTC epoch ticks. NaT is NULL in a Nullable column and raises an error otherwise. The Rust codec needs `clickhouse-connect-core>=0.2.4` for this, see the [core changelog](rust/ch-core-py/CHANGELOG.md#024-2026-12-01).
- Alembic ClickHouse operation helpers now preserve percent signs in SQL fragments, comments, settings, and identifiers online, matching offline SQL. This includes materialized views, dictionaries, indexes, projections, and table settings. Previously, these helpers changed `%%` to `%` online. Callers who doubled percents to work around that behavior should now pass single percents.
- SQLAlchemy `metadata.create_all` and Alembic `op.create_table` now keep `%%` in inline index, projection, engine, and other raw table clauses. Callers who doubled percents there as a workaround should use single percents. `str(CreateTable(table).compile(engine))` for a pyformat engine now doubles percents in every clause, including ORDER BY and PARTITION BY expressions such as `x % 7`, following SQLAlchemy's pyformat convention. To get raw DDL to run elsewhere, compile with a dialect created with `paramstyle="named"` or use `create_mock_engine`.
- Index comparison in Alembic autogenerate preserves literal percents, so it detects changes between expressions such as `LIKE 'a%%b'` and `LIKE 'a%b'`. Projection comparison also distinguishes single and double percents. A `ClickHouseIndex` or `ClickHouseProjection` created with 1.13.0 or earlier from metadata with `%%` is stored with `%`. Change that metadata to `%` before running autogenerate. Otherwise autogenerate drops and re-adds the index or projection, and existing parts lose the projection until it is materialized again.
- Alembic offline output configured with a live pyformat dialect through `dialect=engine.dialect` or `connection=` now renders percents as written in every statement. This includes `op.execute` text and raw strings, identifiers, `bulk_insert`, `add_column` defaults and comments, `alter_column`, `rename_table`, and `create_table_comment`. Bind placeholders now render as `:x` instead of `%(x)s`. Previously, this output mixed doubled, quadrupled, and single percents. Standard `env.py` URL output with or without named `dialect_opts`, `dialect_name=` output, and server-side parameter output are unchanged.
- On SQLAlchemy 1.4, selecting a Python string literal or bind, or a column typed `Unicode`, `UnicodeText` or `Enum`, no longer raises `TypeError: a bytes-like object is required`. SQLAlchemy 1.4 now decodes only `bytes` results, such as `FixedString`, and passes `str` results through. SQLAlchemy 2.x is unchanged.
- A raw binary query parameter, a `$name$` key with a `bytes`, `bytearray` or `memoryview` value, is now inserted only at the `$name$` markers of the query text. Before, a client-side `%(name)s` value that contained the same `$name$` text also received the bytes, inside its quoted string, so a quote in the bytes ended that string and the rest was read as SQL. The bound value is now sent unchanged.
- A raw binary query parameter whose value contains its own `$name$` tag now raises `ProgrammingError`. Before, the server ended the heredoc string at that tag and read the rest of the value as SQL. This also covers a value that ends with the tag without its last `$`, such as `$name`. Use a parameter name that does not occur in the value.
- A raw binary query parameter is no longer inserted at a `$name$` marker inside a comment, a quoted string or identifier, a heredoc, or a bareword such as `a$name$`, also one that a client-side `%(name)s` value such as `NULL` forms with the marker. Such a marker now stays as written. After an unterminated string or comment, no marker is replaced. Before, the bytes were inserted there too, and a newline, a quote, `*/` or a heredoc tag in them ended that token, so the server read the rest of the bytes as SQL.
- A raw binary query parameter whose value contains the tag of an earlier heredoc with no closing tag in the query text now raises `ProgrammingError`. Before, the server ended that heredoc in the value and read the rest of the value as SQL.
- With the Python codec, a non-empty `bytes`, `bytearray` or `memoryview` value in a `UUID` column that is not 16 bytes long now raises `DataError`, as the Rust codec does. Before, the value was written as is and the values after it in the insert block moved, so the server stored wrong UUIDs in other rows or rejected the block.
- With the Python codec, the first value of a `UUID` column no longer decides the result for the whole insert block. Before, a leading `None` in a non-nullable column, or a leading value of an unsupported type such as `float`, stored the zero UUID in every row. Now `None` is stored as the zero UUID in its own row and the other rows keep their values. A leading value of an unsupported type raises an error, as it does in any other row. A column where every value has an unsupported type, such as `float`, `Decimal` or `numpy.int64`, now raises `DataError` instead of storing zero UUIDs. A column where every value is `None`, NaN, `pd.NA` or `pd.NaT` is still stored as zero UUIDs.
- With the Python codec, `insert_df` now stores the zero UUID for NaN and `pd.NA` in a non-nullable `UUID` column, as it does for `None`. Before, a leading NaN or `pd.NA` stored the zero UUID in every row of the block, and one in a later row raised `AttributeError` or `TypeError`. The Rust codec still raises `DataError` for a missing value in a non-nullable `UUID` column.
- With the Rust codec, `query_np`, `query_df` and their streams now return numeric and Bool `LowCardinality` columns with the same dtypes and cell types as the Python codec, including `LowCardinality(Nullable(T))`. Before, NumPy results had the `object` dtype with Python `int` and `float` cells, and pandas inferred a dtype for each block. `query_df` could round `LowCardinality(UInt64)` values above `2**63` when one block had only small values and another had large values.

### Improvements

- Alembic can now create ordinary and materialized views with explicit SQLAlchemy columns, a definer, and a SQL security mode. Use `op.modify_clickhouse_view_sql_security` to change the mode or definer of an existing view.
- Alembic materialized view creation now supports refresh schedules through `ClickHouseRefresh`, inner engines, comments, and skipping the initial refresh with `empty=True`. New helpers modify refresh schedules and SELECT queries. All create forms use `CreateClickHouseMaterializedViewOp`, so policy hooks must inspect its `engine` and `refresh` fields. Materialized view drops can discard inner-table data.
- `query_df` is faster when the result arrives in many blocks, for example a `GROUP BY` that uses two-level aggregation and returns 256 blocks. Before, the time to build the DataFrame grew with the number of blocks times the number of columns. Columns of the `object` dtype still use the old path, so their dtypes do not change. Closes [#1203](https://github.com/ClickHouse/clickhouse-connect/issues/1203).
- The Python codec serializes `UUID` insert columns faster when values are `uuid.UUID` objects, integers or strings, by building the column bytes in one pass instead of per value.
- `query_np` is faster for results that mix column types and include at least one object column, on the Python and Rust codecs. Each block of the structured array now starts from `np.zeros` instead of `np.empty`, which set every object field to `None` one element at a time. A 1M-row query with 10 columns, 5 of them object columns, takes about 18% less time.
- With the C extensions, the Python codec reads `Map` columns faster in `query`, `query_np` and `query_df` and their streaming variants, by building each row's `dict` or list of pairs in Cython, as it already does for `Array` rows. Without the C extensions, `query_np` and `query_df` are also faster for `Map` columns with numeric keys or values.

## 1.13.0, 2026-11-16

### Bug Fixes

- Enum type names that omit element numbers, such as `Enum8('a', 'b')` or `Enum8('a' = 5, 'b')`, now parse and get the numbers the server assigns. Before, `get_from_name` and inserts with `column_type_names` raised `ValueError`. Closes [#1189](https://github.com/ClickHouse/clickhouse-connect/issues/1189).
- Client-side query classification now follows the ClickHouse lexer for comments and quoted text. The `//`, `# ` and `#!` line comments, nested `/* */` comments, backtick identifiers, `$tag$` heredocs and backslash escapes are read as the server reads them. Before, a `LIMIT` inside such a comment or inside a string literal stopped `query_limit` from applying. A `--` inside a backtick identifier, a heredoc or an escaped string removed a real `LIMIT`, so the client added a second one and the server rejected the query with error 62. A `// LIMIT 0` comment or a nested comment ending in `LIMIT 0 */` no longer sends a query through the columns-only metadata probe and discards its rows. A command that follows such a comment is now found as a command. Text outside comments and quotes is matched as before. Closes [#925](https://github.com/ClickHouse/clickhouse-connect/issues/925).
- Python codec `Decimal` inserts now consistently truncate digits beyond the column scale, as the server and Rust codec do. Previously, `Decimal(9, 2)` stored `1234567.899` as `1234567.90` and could round `9999999.999` up to `10000000.00` instead of truncating to `9999999.99`.
- `query_df` and `query_df_stream` no longer round `Nullable(Int128)`, `Nullable(UInt128)`, `Nullable(Int256)` and `Nullable(UInt256)` values with a magnitude above `2**53`, on both the Python and Rust codecs. Before, pandas made a block `float64` when it had NULL values and all values fit in 64 bits, or when an `int64` block and a `uint64` block were joined. These columns now have the `object` dtype, with Python `int` values and `None` for NULL. Before, a block without NULL values could have an `int64` or `uint64` dtype. Fixes [#1181](https://github.com/ClickHouse/clickhouse-connect/issues/1181).
- The Python codec no longer writes a `FixedString` value as all zero bytes when the string cannot be encoded, for example a lone surrogate or a character outside a non-UTF-8 `encoding`. It now raises `UnicodeEncodeError`, the same as `String` columns.
- A top-level `enum.Enum` member in a server-side parameter, such as `{v:String}`, is now formatted like its value. Before, a member with a `str` or `date` value was sent as a quoted SQL literal, so `{v:String}` returned `'plain'` with the quotes, and `{v:Enum8(...)}` or `{v:Date}` failed. A member with the value `None` now binds as NULL instead of the text `NULL`. Members of `str` subclasses such as `class E(str, Enum)` were not affected.
- With the Python codec, native inserts of naive `datetime` values near and before the epoch no longer raise `OSError` on Windows. The conversion falls back to the detected local timezone. Without `tzlocal` or a resolvable `TZ`, that timezone is a fixed offset and can differ from historical daylight saving time. Use `naive_datetime_insert="server"` for exact historical wall times. Addresses the Python codec part of [#1162](https://github.com/ClickHouse/clickhouse-connect/issues/1162).
- With the Python codec, direct inserts of float NaN or infinity into 8-64-bit integer columns now raise `DataError` instead of writing 0, including nullable columns and values inside arrays and tuples. Direct `None` values in these non-nullable columns also raise `DataError`. `insert_df` still writes NULL or 0 for missing values. With the Rust codec, `insert_df` now also writes 0 for missing values in non-nullable integer columns instead of raising `DataError`. Closes [#1172](https://github.com/ClickHouse/clickhouse-connect/issues/1172).
- Alembic version-table inserts now bypass insert deduplication. Downgrading and upgrading again no longer loses the recorded revision and replays already-applied migrations on tables with deduplication enabled, including ClickHouse Cloud.
- `client.insert` now converts NumPy `datetime64` arrays to the unit of the target `Date`, `Date32`, `DateTime` or `DateTime64` column. Before, the client wrote the raw ticks of the array unit. For example, a `datetime64[ns]` array in a `DateTime64(3)` column stored `9999-12-31 23:59:59.789`, and in a `DateTime` column it raised `value out of range`. Only an array with the same unit as the column worked. A two-dimensional array can now also hold columns of different date and time types.
- The Python codec now rejects unknown Enum labels with `DataError` instead of silently inserting zero, including labels in arrays, tuples, and DataFrames. Valid mixed labels and integer codes also work in either order. Closes [#1156](https://github.com/ClickHouse/clickhouse-connect/issues/1156).
- Python list inserts into a non-nullable Enum column now raise `DataError` for `None` instead of writing zero. `insert_df` still writes code 0 for missing values in a non-nullable Enum column. Use `Nullable(Enum8(...))` or `Nullable(Enum16(...))` for NULL values.
- Insert errors for integer columns now say whether a value had the wrong type or was out of range, instead of reporting only `error`.
- `query_df` and `query_np` now decode JSON values that ClickHouse stores in shared data, for example after `max_dynamic_paths` is reached. Before, with `use_extended_dtypes` or `max_str_len`, these values came back as undecoded binary strings such as `'\x15\x06user_1'`. In NumPy and pandas results, shared JSON values of `0` and `false` are no longer dropped, and `Dynamic` values of `0` and `false` in the shared variant are no longer read as `None`.
- `op.alter_column(..., server_default=None)` now emits `ALTER TABLE ... MODIFY COLUMN ... REMOVE DEFAULT`. Previously it restated the column type, which ClickHouse treats as keeping the existing default, so the migration succeeded and the default stayed. Autogenerate revisions that drop a default now apply correctly. The server rejects `REMOVE DEFAULT` when the column has no `DEFAULT`, so a hand-written `server_default=None` that used to be a silent no-op now fails. Passing `None` for `clickhousedb_codec`, `clickhousedb_ttl`, `clickhousedb_alias`, or `clickhousedb_materialized` removes that property the same way, and passing a value sets it. Setting or removing those properties alone does not require `existing_type`. When both namespaces are passed to `alter_column`, an explicit `clickhousedb_` value takes precedence over its legacy `clickhouse_` counterpart, including `None`.
- Alembic autogenerate no longer proposes `drop_table` for a view or materialized view that is missing from the metadata. Reflected views now carry `clickhousedb_table_type` instead of looking like a table without an engine, and `include_object` excludes them.
- Reflecting a table whose engine settings include a name that starts with a clause keyword, such as `ttl_only_drop_parts`, no longer misreads the setting as a table `TTL`.
- SQLAlchemy reflection now resolves quoted engine names such as `Null`, preserving the engine in generated Alembic table recreations.
- With the Rust codec, direct nullable `Date`, `Date32`, `DateTime`, and `DateTime64` columns, including `SimpleAggregateFunction` wrappers, now match the Python codec's NumPy cell types and pandas dtypes. NumPy results contain `numpy.datetime64` cells instead of Python `date` or `datetime` objects, with `None` for SQL NULL. Extended pandas output keeps declared timezones across all-NULL blocks. NumPy and pandas output also supports year-0000 `Date32` values.
- SQLAlchemy `Inspector.get_columns()` now returns plain SQL strings instead of `TextClause` objects for the `server_default`, `clickhouse_materialized`, `clickhouse_alias` and `clickhouse_ttl` keys, so column expressions can be serialized (for example with `json.dumps`). Code that builds `Column` objects directly from these values must wrap expressions in `sqlalchemy.text()` or use `Table(..., autoload_with=engine)`. Table reflection still turns them into SQL clauses, so reflected `Table` objects and Alembic comparisons are unchanged. Closes [#1141](https://github.com/ClickHouse/clickhouse-connect/issues/1141).
- Placeholder-like text inside SQL strings, quoted identifiers, comments, and heredocs no longer selects server-side parameter binding, so client-side `%(name)s` parameters bind correctly alongside it. These queries now follow normal client-side percent formatting, so a bare literal `%` can raise `ValueError`. Escape it as `%%` when passing parameters. Closes [#1146](https://github.com/ClickHouse/clickhouse-connect/issues/1146).
- Dictionaries bound to named `Tuple` parameters now use the declared field order, including nested tuples and arrays, fixing tuple parsing errors in plain client queries and SQLAlchemy single-row and async inserts. Missing or extra fields raise `ProgrammingError`. Closes [#1148](https://github.com/ClickHouse/clickhouse-connect/issues/1148).
- Typed SQLAlchemy `Map` parameters and inline literals now preserve `DateTime64` fractional seconds when `dict_parameter_format="map"`.

### Improvements

- SQL comment detection now reads only the comments and quoted text of a query. On CPython with the C extensions it uses a compiled scanner. On other interpreters or without the C extensions, very large queries with tens of thousands of quoted values, `$` or `{` characters and a comment marker late in the text prepare slower.
- All 21 ClickHouse Alembic operation classes are now public, with typed inspection fields for application policy hooks and Alembic Rewriters. Existing private names remain identity-preserving aliases. The SQLAlchemy docs include a structural upgrade and downgrade classification recipe.
- Alembic now provides explicit ordinary view and SQL UDF create, drop, and opt-in `CREATE OR REPLACE` helpers with online, offline, and revision rendering support. SQL bodies remain strings. `Inspector.get_clickhouse_function_names()` lists server-global SQL UDFs, and `get_clickhouse_function_definition()` returns their full stored CREATE statements. Replacement and guarded creation require explicit downgrades with prior definitions. View replacement follows ClickHouse semantics and can discard a colliding table or materialized view and its data.
- String and bytes parameter escaping now uses lookup tables instead of per-character Python code. Binding large `IN` lists or `Array(String)` parameters is about 3-4x faster, and binary `String` parameters about 6x.
- Python codec `IPv6` inserts of `IPv6Address` and `IPv4Address` objects no longer round-trip each value through `ip_address()`, which parsed it again from its string form. These inserts are about 10-35x faster.
- SQLAlchemy tables can declare data skipping indexes with `ClickHouseIndex`, and `Inspector.get_clickhouse_indexes()` reflects complete explicit definitions. Alembic now compares explicit indexes by default: additions use the existing add helper, removals use the drop helper, and edits generate a reversible drop followed by an add. Changed expressions are validated even when the index type or granularity also changes, so invalid expressions fail before generating a replacement. Existing parts are not automatically materialized. Comparison requires the catalog's `creation` classification and fails clearly when catalog access or reliable normalization is unavailable. Generate index operations with `render_as_batch=False`. Physical batch recreation of indexed tables requires complete `copy_from` metadata. Automatic recreation refuses those tables before DDL to prevent losing their indexes.
- SQLAlchemy tables can declare SELECT projections with `ClickHouseProjection`, and `Inspector.get_clickhouse_projections()` reflects replayable definitions. Alembic compares projections by default, with reversible additions, removals, edits, and table-drop snapshots. Edits generate separate drop and add operations. Per table, autogenerate orders projection drops, column additions and alterations, index operations, projection additions, then column drops. Replacing a projection discards its existing projection parts, and downgrade restores the definition without restoring prior materialization. Review the rebuild cost and run `MATERIALIZE PROJECTION` explicitly when existing parts need the replacement immediately. **Upgrade note for indexes and projections:** both comparisons default on. Objects created only by earlier imperative migrations can generate drops when absent from managed table metadata. Declare them with `ClickHouseIndex` or `ClickHouseProjection`, exclude unmanaged objects with Alembic filters, or set `clickhousedb_compare_indexes=False` or `clickhousedb_compare_projections=False` in `context.configure()` for the relevant object type. Comparison follows server grammar, syntax-tree, and function-name normalization. Redundant parentheses and operator and function spellings compare equally because servers store redundant parentheses inconsistently. Other structural differences generate replacements. Unavailable catalog or normalization support, projection-level settings, and index-based projection forms raise clear errors instead of losing definition details. Column dependencies are validated when DDL executes. Generate projection operations with `render_as_batch=False`. Physical batch recreation requires complete `copy_from` metadata to preserve projections. Existing projection imports, constructor arguments, and imperative helpers remain supported.
- Alembic autogenerate now compares the declared table engine with the server. A change to the engine family, positional engine arguments, `ORDER BY`, `PRIMARY KEY`, `PARTITION BY`, `SAMPLE BY`, table `TTL`, or a read-only setting such as `index_granularity` raises `UnsupportedTableChangeError` with structured `TableOptionDrift` records instead of producing an empty revision. This means `alembic revision --autogenerate` can now fail where it previously wrote an empty or column-only revision. These changes require an explicit reviewed migration. Equivalent expression spellings are normalized, with the server's `formatQuerySingleLine` as the fallback; quoted engine arguments compare their decoded string contents exactly. TTL normalization preserves action clauses, and Cloud `Shared*` engines match their base engine. Declared engine `settings` that differ from the server render as `op.modify_clickhouse_table_settings(...)` with a reversible downgrade. Setting types and defaults come from `system.merge_tree_settings`, so equivalent boolean and numeric spellings produce no change while string settings retain their meaning. Settings omitted or removed from the model are preserved, because reflection cannot distinguish them from server-injected settings; use an explicit reset operation when needed. Pass `clickhousedb_compare_table_options=False` to `context.configure()` to skip the comparison. Generate custom ClickHouse operations, including table settings, with `render_as_batch=False`. Rendering them inside a batch block now raises a clear error instead of generating unavailable `batch_op` methods.
- `Inspector.get_view_definition()` now returns the stored `SELECT` of a view or materialized view instead of raising `NoSuchTableError` for every name.
- The Rust codec reads scalar nullable date and datetime columns from typed buffers instead of building Python objects per row, which speeds up NumPy and pandas results.
- SQLAlchemy `Tuple` now accepts an `elements` mapping from field names to ClickHouse SQLAlchemy type classes or instances, preserving field order and quoting names automatically. Closes [#1144](https://github.com/ClickHouse/clickhouse-connect/issues/1144).

## 1.12.0, 2026-11-03

### Bug Fixes

- Fixed Date32 decoding before 1601 and in leap centuries such as 1600 and 2400. Python date results support years 1 through 9999, with out-of-range values raising `ValueError`. The same calendar correction applies to epoch-based DateTime64 decoding.
- With the Python codec and extended pandas dtypes, `query_df` preserves `Nullable(UInt64)` values above `2**53` without rounding, keeps timezone-aware nullable datetime dtypes across all-NULL blocks, and reads valid `Nullable(DateTime64)` values beyond the nanosecond range on pandas 2.
- Datetime parameters whose names end in `_64` now retain their names in pyformat queries, fixing `KeyError` failures including SQLAlchemy queries with 64 datetime binds. The `_64` precision hint still applies when the query uses the name without the suffix. Closes [#1131](https://github.com/ClickHouse/clickhouse-connect/issues/1131).
- The Python codec now decodes `Nullable(Tuple(...))` correctly, preserving NULL tuples and non-NULL values, including nested tuples and tuple read formats. Closes [#1102](https://github.com/ClickHouse/clickhouse-connect/issues/1102).
- The Python codec now decodes `Nullable(Point)` columns, returning `None` for NULL points. Previously the decoder read the NULL map as point data and the query failed.
- With the Rust codec, `query_column_block_stream` now returns unnamed `Nullable(Tuple(...))` columns, including `Nullable(Tuple())`, as lists instead of tuples, matching the Python codec. Row results are unchanged.
- The Python codec now inserts `None` into `Nullable(Tuple(...))` and `Nullable(Point)` columns as NULL, including when nested in `Array` or `Tuple`. Previously these inserts failed with `TypeError` or `AttributeError` before reaching the server. Tuple elements keep their declared types' validation and input handling, including Decimal aliases and nullable SimpleAggregateFunction elements. Native insert headers now preserve the tuple's Nullable wrapper. Closes [#1104](https://github.com/ClickHouse/clickhouse-connect/issues/1104).
- The Python codec now inserts `None` into `Nullable(SimpleAggregateFunction(...))` columns as NULL.
- Tuple serialization now reports non-sequence rows with `DataError` and a row number instead of a raw `TypeError` or `AttributeError`, including `None` rows in dictionary input for a non-nullable named tuple.
- `Decimal256(S)` now resolves to the supported precision of 76 instead of 79. Explicit Decimal256 type names now produce valid Native insert headers, and SQLAlchemy Decimal256 types report the correct precision.
- Sync and async clients no longer automatically use form encoding when the final SQL exceeds 128 KiB, avoiding `HTML Form Exception: Field value too long` for large queries with large bound parameters. Explicit form encoding and queries with external data retain their existing limits. Closes [#1105](https://github.com/ClickHouse/clickhouse-connect/issues/1105).
- `pandas.Timestamp` values keep their nanoseconds when bound to a `DateTime64(9)` query parameter, including typed SQLAlchemy bind parameters and values wrapped in `DT64Param`, and when inserted as rows into `DateTime64(7)` through `DateTime64(9)` columns with the Python codec. Previously both paths truncated them to microseconds, so `2024-01-02 03:04:05.123456789` arrived as `2024-01-02 03:04:05.123456000`. Python codec row inserts of a `pandas.Timestamp` whose sub-microsecond part rounds up, such as `03:04:05.999999999`, also no longer store a value one second late in any `DateTime64` column. Related to [#429](https://github.com/ClickHouse/clickhouse-connect/issues/429).
- Server-side query parameters typed as a named `Tuple`, `Nested`, or `Map` now keep the sub-second precision of `datetime` values bound to their `DateTime64` elements, and each element uses its declared timezone. `Map` parameters require `dict_parameter_format="map"`. A `Variant` keeps precision and timezone only when its sole datetime alternative is a `DateTime64`. Enum labels and field names containing `datetime` don't count as datetime types. Variants with several datetime alternatives are unchanged.
- Enum names that contain a backslash or a control character such as a tab now parse correctly from server type names and are escaped correctly in Native insert headers. Previously such names read back escaped, for example `c\\d` instead of `c\d`. Inserting them stored `0`, which became the wrong label when `0` was a declared member and an unreadable value otherwise. See [#1117](https://github.com/ClickHouse/clickhouse-connect/pull/1117).
- The asynchronous client now raises `OperationalError` when the connection drops while `raw_query`, `command`, or a `LIMIT 0` metadata query reads the response body, matching the synchronous client. Previously it leaked `aiohttp.ClientPayloadError`.
- When the connection drops partway through a streamed query result, both sync and async clients now raise `StreamFailureError: Stream failed during read (connection closed by server)` and preserve the transport error as the cause. Previously, with `show_clickhouse_errors=True`, they could report buffered result bytes as `unrecognized data found in stream: <hex>` and suppress the cause. Recognizable ClickHouse errors written into the response before the drop are still reported.
- `AsyncClient.raw_insert` now types `insert_block` as an async iterable of bytes instead of a sync generator. Async generators already worked but failed type checking. Runtime behavior is unchanged.
- `query_df` and `query_df_stream` with `use_none=False` no longer raise `TypeError` on `Nullable(Date)` and `Nullable(Date32)`, including inside arrays, tuples, maps, and LowCardinality columns. With extended dtypes (the default), NULLs return as `NaT`, matching `use_none=True`. NumPy queries with an extended-dtype context and `use_none=False` also support NULLs and retain `datetime64[D]` resolution.
- `AsyncClient.query(context=...)` now applies the arguments passed with the call, such as `parameters`, `settings`, and `query`, on a copy of the context, matching the synchronous client. Previously the async client ignored them and ran the stored context unchanged, so concurrent calls that shared one context with different parameters all returned the stored context's result.
- All sync and async query methods that accept a context now preserve its explicitly set `tz_mode` unless the call overrides it. Contexts without an explicit mode use the calling client's current default, as the sync client already did. Invalid context `tz_mode` assignments now raise `ProgrammingError` immediately.
- `query(context=...)` now runs a command statement stored in the context, such as `CREATE` or `SET`, when no `query` argument is passed. Previously both the synchronous and asynchronous clients raised `AttributeError: 'NoneType' object has no attribute 'rstrip'`.
- Unreadable timezone files and timezone directory names now follow the existing unrecognized-timezone handling. This prevents an import failure when `TZ` names a directory such as `America` and the `tzdata` package is installed.
- The compiled Cython response buffer no longer segfaults when the first read from a stream is zero bytes, such as a zero-row Array, numeric, FixedString or Nullable(String) column, or an empty String value whose length byte arrived in its own chunk. Normal query results never take this path. The first chunk of a response is always more than one byte and loads the buffer. Only direct use of the buffer and datatype read APIs was affected.

### Improvements

- On Python 3.14 and later, `lz4` is no longer installed by default. It publishes no wheels for Python 3.14+ free-threaded builds, CPython 3.15 or musllinux, and zstd is in the standard library from 3.14. Without `lz4`, `compress=True` compresses inserts with zstd. Query responses already use zstd because the server prefers it. Install `clickhouse-connect[lz4]` to use `compress="lz4"` on 3.14 and later. Nothing changes below 3.14.
- Cython decoding of Date and Date32 columns is faster because Python date objects are constructed directly through the datetime C API. Results are the same as before.
- `ping()` on the sync and async clients accepts an optional positive `timeout` in seconds, defaulting to 3 seconds when omitted or `None`. HTTP clients reject zero or negative values with `ProgrammingError`. The chDB client ignores the parameter. Closes [#192](https://github.com/ClickHouse/clickhouse-connect/issues/192).
- Added `get_client(dedicated_pool=True)` for synchronous HTTP clients that need their own connection pool. Closing any client-owned pool now closes idle connections immediately and closes active connections when their responses return to the pool. Requests racing with `close()` can fail with `OperationalError`, including for existing TLS/proxy-owned pools. The async client accepts the option without effect because it already owns its connector. Closes [#1121](https://github.com/ClickHouse/clickhouse-connect/issues/1121).
- Client creation is faster with non-UTC IANA server timezones because timezone validation no longer scans the timezone database. Closes [#1120](https://github.com/ClickHouse/clickhouse-connect/issues/1120).
- `query_np`, `query_df`, `query_np_stream`, and `query_df_stream` no longer raise `AttributeError` for a query that ends in `LIMIT 0`. They now return an empty result, the same as a query that matches no rows. Related to [#257](https://github.com/ClickHouse/clickhouse-connect/issues/257). Empty results still don't include column names.
- `query_np` now returns one row per result row when every column is returned as Python objects and some values are lists or tuples, for example a single `Array` or `Tuple` column. Previously numpy unpacked those values into extra dimensions, so `SELECT [number, number + 1, number + 2] FROM numbers(2)` came back with shape `(3, 2, 1)` instead of `(2, 1)`. This also fixes a concatenation error for nested `Array` or `Tuple` results spread across multiple blocks.
- `query_np` and `query_df` now return every row of a numeric `LowCardinality` column, such as `LowCardinality(Int32)`. Previously the column was cut to the size of its dictionary, so 1000 rows with 300 distinct values came back as 300 rows, and a block with fewer rows than dictionary entries raised `ValueError: iterator too short`.
- `AsyncClient.query_rows_stream` now reads each result block in the executor once and yields its rows on the event loop. Previously it made one executor call per row, so streaming rows asynchronously was far slower than the synchronous `query_rows_stream`.
- The Python codec reads `Map`, nullable integer, nullable date, and timezone-aware nullable datetime columns faster in `query_df` by avoiding per-row pandas conversions.
- With the C extensions, the Python codec reads `Array` columns faster in all query methods. Related to [#1008](https://github.com/ClickHouse/clickhouse-connect/issues/1008).
- Eligible compiled SQLAlchemy Core and ORM SELECT queries now skip the second `LIMIT 0` metadata query for empty results and preserve result keys. A projection qualifies when it has a fixed column shape with unique compiled names and every result column uses a result processor that does not read the server type code. This covers SQLAlchemy's generic types whose processors depend only on dialect flags, such as `String`, `Boolean`, `Numeric`, `Float`, `Enum`, and types that inherit the default `TypeEngine` processor, the driver's reflected `ChSqlaType` types, and `TypeDecorator` wrappers over those, including nested wrappers, `with_variant`, and `load_dialect_impl`. The synthesized DB-API descriptions report `None` for `type_code` and `null_ok`. Plain DB-API and textual queries, raw SQL projections or modifiers, server-expanded columns, custom `result_processor` overrides, `Enum` subclasses, `JSON`, rewritten statements, and cursor `execute` wrappers retain the `LIMIT 0` metadata fallback. Closes [#1108](https://github.com/ClickHouse/clickhouse-connect/issues/1108) and [#1134](https://github.com/ClickHouse/clickhouse-connect/issues/1134).

## 1.11.0, 2026-10-16

### Bug Fixes

- The synchronous HTTP client now waits before retrying HTTP 429, 503, and 504 responses and closes each failed response before the next attempt, matching the asynchronous client.

### Improvements

- Added CPython 3.15 support and wheels, including experimental free-threaded 3.15t wheels. `lz4` has no CPython 3.15 wheels yet, so installing on 3.15 builds it from source. Closes [#1086](https://github.com/ClickHouse/clickhouse-connect/issues/1086).
- The Rust codec now serves Python row and column queries (`query`, `query_row_block_stream`, `query_column_block_stream`, and `query_rows_stream`) whose timezone-less `DateTime` and `DateTime64` columns render in a non-UTC ambient timezone, the server timezone or the client's local timezone when `TZ` is set or `tzlocal` is installed. Previously `rust` routed these queries to the Python codec and `rust_strict` raised `NotSupportedError: native_codec="rust_strict" does not support ambient timezone`. Values match the Python codec, including DST offsets, and column types keep the server's type names. This needs `clickhouse-connect-core>=0.2.3`, see the [core changelog](rust/ch-core-py/CHANGELOG.md). NumPy and Pandas queries (`query_np`, `query_df`, and their streaming variants) with a non-UTC ambient timezone, older cores, and fixed-offset ambient timezones with no IANA name keep the existing routing.

## 1.10.1, 2026-10-14

### Bug Fixes

- SQLAlchemy `Inspector.get_view_names()` now returns regular and window views instead of always returning an empty list. `Inspector.get_materialized_view_names()` returns materialized views on SQLAlchemy 1.4 and 2.x. `get_table_names()` and default `MetaData.reflect()` continue to include views. Missing-table reflection now raises an exception that both `NoSuchTableError` and existing `NoResultFound` handlers catch, with the existing error message.
- The synchronous HTTP client no longer reports success when a connection closes after the status line or progress headers, before ClickHouse sends the final response headers. These failures follow the existing remote-close retry policy.
- SQLAlchemy String binds no longer hang, including during schema reflection, when another library adds a String decorator to SQLAlchemy's shared `colspecs` defaults. The ClickHouse dialect now owns its mapping so foreign type adaptations and bind processors do not affect ClickHouse queries. Explicit custom type adaptations that remain unresolved after 1024 steps now raise `CompileError` instead of hanging.

## 1.10.0, 2026-10-07

### Improvements

- The DB-API `Connection` and `Cursor` now support the context manager protocol, so `with connect(...) as connection:` and `with connection.cursor() as cursor:` work. Both call `close()` when the block exits, including when it raises. Connection contexts don't manage transactions. The DB-API `commit` and `rollback` remain no-ops.
- Rust codec NumPy and Pandas queries no longer require PyArrow. This includes buffered and streamed results and `query(..., use_numpy=True)`. Pandas strings use the Arrow conversion when PyArrow is installed and the Rust object conversion otherwise. Invalid UTF-8 keeps its existing hex rendering. Explicit Arrow storage and Arrow methods still require PyArrow.
- The Rust codec now converts non-nullable 8-64-bit integers, Float32/64, Boolean, BFloat16, Interval, Date/Date32, DateTime/DateTime64, and Time/Time64 columns to NumPy/Pandas directly from its decoded buffers. Nullable BFloat16 and Time/Time64 also use direct buffers, as do arrays of Time/Time64 and LowCardinality(Time). Extended Pandas nullable integer, float, and Interval output uses direct buffers as well. Output dtypes are unchanged.
- The Rust codec now feeds large response chunks to the decoder in bounded slices. This reduces temporary decoder copies and the number of decoded blocks held during conversion, lowering peak memory for large `query_np`, `query_df`, and `query()` results. Output is unchanged.

### Bug Fixes

- Alembic autogeneration now accepts server-pinned `AggregateFunction` state versions when metadata omits the version, including nested types. Explicit metadata versions still detect state version changes. Reflected legacy states match an explicit version `0`.
- Importing the SQLAlchemy dialect no longer replaces another provider's `clickhouse://` registration, including `clickhouse-sqlalchemy`. Generated schema metadata and Alembic revisions use `clickhousedb_*` options so metadata copies and migrations work with both packages installed. Closes [#1074](https://github.com/ClickHouse/clickhouse-connect/issues/1074).
- `QueryResult.result_rows` now works after reading `result_columns`. Previously, accessing rows after materializing columns raised `StreamClosedError` even though the data was already cached. This also affected `AsyncClient.query()` with `column_oriented=True`, where `result_rows` always failed.
- After a remote connection close or HTTP 429/503/504, `command()`, `query()`, `raw_query()`, and `raw_stream()` now replay only statements the client recognizes as reads. Other statements, including SQL writes, DDL, mutations, `SET`, `USE`, and `CHECK TABLE`, are not replayed. This also covers their DB-API and SQLAlchemy wrappers. Read retries and retries through the insert APIs, including `raw_insert()`, remain available. Insert retries provide at-least-once delivery and can duplicate rows without server deduplication. Closes [#1079](https://github.com/ClickHouse/clickhouse-connect/issues/1079).
- Values in Dynamic shared storage, including JSON paths that exceed `max_dynamic_types`, now decode to Python objects instead of encoded bytes or strings. This covers supported arrays, tuples, maps, nested JSON, and date, time, UUID and IP address scalars, including nullable defaults and typed JSON null paths. DataFrame results keep the decoded objects. Closes [#1070](https://github.com/ClickHouse/clickhouse-connect/issues/1070).
- Inserts that resolve column types from the server now give the internal `DESCRIBE TABLE` its own server-generated query ID. The `INSERT` retains the caller's `query_id` from per-call settings or client defaults. This prevents `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING` errors when the server hasn't yet released the finished `DESCRIBE`. Closes [#1066](https://github.com/ClickHouse/clickhouse-connect/issues/1066).
- Closing a synchronous Native-format HTTP response now waits for an active read before draining it, including Rust codec reads that outlast read-ahead shutdown. Cleanup also finishes partially consumed HTTP chunks with the same parser. This prevents concurrent response reads, premature connection closure, and `SESSION_IS_LOCKED` errors on the next query.
- AsyncClient now awaits response cleanup when a Rust codec stream closes, including when its consumer is cancelled. Cleanup finishes before cancellation is re-raised.
- SQLAlchemy `Nullable()` and `LowCardinality()` now preserve the wrapped type in their return annotations. Column declarations such as `Column("hostname", LowCardinality(String))` now pass strict type checking. Runtime behavior is unchanged. Closes [#1033](https://github.com/ClickHouse/clickhouse-connect/issues/1033).
- SQLAlchemy `GROUP BY` now uses aliases only for top-level labels that match an expression selected by the current query. Unselected and nested expressions render in full. Selected aliases, including independently rebuilt matching expressions, retain their names. This fixes unknown-identifier errors and incorrect grouping when a label collides with another column. Closes [#1062](https://github.com/ClickHouse/clickhouse-connect/issues/1062).
- Async `insert_arrow` and `insert_df_arrow` now run DataFrame conversion and Arrow encoding in a dedicated worker owned by the client. This reduces event-loop stalls during large inserts. Closes [#1054](https://github.com/ClickHouse/clickhouse-connect/issues/1054).
- Closing a Rust codec stream during read-ahead startup no longer lets a producer read from an already closed source. This applies to sync and async cleanup.
- Closing a sync Rust codec stream early now drains its HTTP response before releasing the response iterator. This fixes premature connection closure that could make the next query on the same client fail with `SESSION_IS_LOCKED`.
- Concurrent sync and async cleanup of a Rust codec stream now releases its response source only once.
- Cancelling a pending Rust codec stream read now releases the waiting decoder worker. Previously, closing the stream could leave a worker blocked and hang async executor shutdown.
- Rust codec NumPy and Pandas queries now preserve nanoseconds in nullable scalar `DateTime64(9)` columns, including `SimpleAggregateFunction` aliases. They also reject unsupported scalar `DateTime64` precisions consistently for nullable columns and aliases.
- Rust codec NumPy and Pandas queries now return correct durations and `NaT` for NULL values in `Nullable(SimpleAggregateFunction(..., Time64))` columns. Previously, columns with NULLs returned floating-point bit patterns interpreted as durations.
- Large async external-data uploads now use bounded writes to avoid long event-loop stalls during TLS encryption. Closes [#1057](https://github.com/ClickHouse/clickhouse-connect/issues/1057).

### Compatibility

- When `clickhouse-sqlalchemy` is installed, use `clickhousedb://` or `clickhousedb+connect://` for ClickHouse Connect. Bare `clickhouse://` remains with its existing provider; the ClickHouse Connect alias is still available when no other provider claims it. In mixed installs, cc-only schema options such as `clickhouse_engine`, `clickhouse_ttl`, `clickhouse_settings`, and `clickhouse_dictionary_*` must use the `clickhousedb_` prefix. Custom schema defaults for ClickHouse Connect should use `Table.argument_for("clickhousedb", ...)` or `Column.argument_for("clickhousedb", ...)`. Newly generated schema metadata and Alembic revisions use `clickhousedb_*` option names. In cc-only installs, `table.kwargs["clickhouse_engine"]` now returns `None` after a positional engine or table reflection; read `clickhousedb_engine` instead, and read generated Dictionary options through their `clickhousedb_*` keys. Public reflection dictionaries retain their existing `clickhouse_*` keys.
- Type checkers now infer `list[String]` for `[Nullable(String)]`. If a collection also holds other ClickHouse types, annotate it as `list[ChSqlaType]` from `clickhouse_connect.cc_sqlalchemy.datatypes.base`.
- Rust NumPy object columns for nullable scalar `DateTime64(9)` now contain `numpy.datetime64` cells at UTC nanosecond resolution instead of Python `datetime` cells. SQL NULL stays `None`. Use `query_df` to retain named timezone metadata. Pandas datetime output now uses nanoseconds instead of Pandas 3's microseconds, while existing object dtypes from all-null blocks remain.
- The Rust extra now requires `clickhouse-connect-core>=0.2.1,<0.3`. Rust codec setup checks the column buffer API separately from the binding API and reports upgrade guidance for older core wheels. See the [core 0.2.1 release notes](rust/ch-core-py/CHANGELOG.md#021-2026-09-24).

## 1.9.0, 2026-09-21

This stable release includes all changes from `1.9.0rc1`, `1.9.0rc2`, and `1.9.0rc3`. See those entries below for the full async SQLAlchemy feature set, Rust codec performance improvements, and fixes included in 1.9.0.

### Improvements

- Added native async SQLAlchemy support for SQLAlchemy 2.0.44 and later. Install `clickhouse-connect[sqlalchemy-async]` and use `clickhousedb+async://` with `create_async_engine()`. It supports buffered Core and ORM execution, DDL and reflection through `run_sync()`, and async Alembic environments. Use the native `AsyncClient` for streaming and bulk inserts. Closes [#576](https://github.com/ClickHouse/clickhouse-connect/issues/576).
- Native Map reads now support the opt-in `pairs` format, which returns a list of key/value tuples and preserves duplicate keys and the sequence returned by the server. The default remains a dictionary. The format also applies to nested Maps and NumPy/Pandas results. Native Map inserts still require dictionaries and raise `DataError` for pair lists. Closes [#949](https://github.com/ClickHouse/clickhouse-connect/issues/949).

### Bug Fixes

- Rust codec read-ahead threads now close their source iterator explicitly when they stop. Early stream cleanup no longer depends on prompt garbage collection, which can delay cleanup on free-threaded Python.
- Arrow `insert_arrow` / `insert_df_arrow` now quote table and database identifiers the same way `insert()` does, so hyphenated and other names that need backquotes work on both the sync and async clients. Closes [#1014](https://github.com/ClickHouse/clickhouse-connect/issues/1014).
- Queries whose text only appears to end in `LIMIT 0` because of `//` comments, quoted identifiers, or escaped string contents no longer take the columns-only metadata path and discard returned rows. Metadata probes now confirm a real trailing `LIMIT 0` against the bound SQL, including chDB, while binary-bound queries use the normal Native path. If a probe still returns rows, as with some `UNION`, `EXCEPT`, or `EXPLAIN` queries, the client raises `InternalError` after one execution without replaying the query. Use `raw_query()` to retrieve results for those queries. This addresses the false metadata-probe cases in [#925](https://github.com/ClickHouse/clickhouse-connect/issues/925).

### Compatibility

- The package now declares its license with the PEP 639 `license_expression` field, and the deprecated `License :: OSI Approved :: Apache Software License` classifier has been removed. Built metadata carries `License-Expression: Apache-2.0` and `License-File: LICENSE`. Building from source now requires `setuptools>=77.0.3`. Closes [#996](https://github.com/ClickHouse/clickhouse-connect/issues/996).

## 1.9.0rc3, 2026-09-11

### Bug Fixes

- SQLAlchemy `Memory`, `Log`, `StripeLog`, `TinyLog`, `Null`, and `Set` engines now accept the zero-argument and `settings=` constructor calls emitted by Alembic. SummingMergeTree engines now accept keyword-only `columns` and preserve explicit summing columns through reflection and Alembic. Existing positional arguments and engine inheritance remain compatible. Closes [#946](https://github.com/ClickHouse/clickhouse-connect/issues/946).
- Synchronous HTTP connections no longer set `SO_SNDBUF` to 256 KiB, which disabled automatic buffer sizing and could slow large uploads. The operating system now sizes the buffer. The pool manager helpers also honor explicit `socket_options` instead of replacing them with defaults. Closes [#1044](https://github.com/ClickHouse/clickhouse-connect/issues/1044).
- Alembic offline SQL generation no longer fails when `include_schemas=True` and `version_table_schema` is unset. Offline mode now skips the current database lookup. Online version table updates and deletes also work when `version_table_schema=""`. Closes [#1045](https://github.com/ClickHouse/clickhouse-connect/issues/1045).

## 1.9.0rc2, 2026-09-10

### Improvements

- The Rust codec no longer starts a read-ahead thread for responses that fit in a single chunk. The first chunk is delivered immediately, and the thread starts only after the consumer requests and receives a second chunk. This removes a per-query cost that made many small concurrent queries slower than the Python codec.
- The Rust codec now builds pandas `StringDtype` columns for `query_df` and `query_df_stream` directly from its Arrow buffers instead of materializing Python strings first. Output values and dtypes are unchanged. String columns that contain invalid UTF-8 keep the existing hex rendering.

## 1.9.0rc1, 2026-09-09

### Improvements

- Added a native async SQLAlchemy dialect for SQLAlchemy 2.0.44 and later. Install `clickhouse-connect[sqlalchemy-async]` and use `clickhousedb+async://` with `create_async_engine()`. The first release supports buffered Core and ORM execution, inserts, per-query settings and read formats, server-side parameters, DDL and reflection through `run_sync()`, Alembic online migrations through `AsyncConnection.run_sync()`, offline Alembic compilation, and direct access to the native `AsyncClient`. A checked-in async Alembic environment demonstrates both migration paths. Alembic now adds its integration tag to async client User-Agent headers. SQLAlchemy pool pre-ping uses its standard `SELECT 1` check. Closed native sessions are invalidated and replaced, while execution-time server and transport errors keep reusable open HTTP sessions. Pooled connections use distinct generated ClickHouse session IDs by default. A fixed session ID requires a single-connection pool or external serialization. Server-side cursors and `AsyncConnection.stream()` remain unsupported. `AsyncSession.stream()` returns a buffered result, and the native client provides streaming APIs for large results. Async executemany inserts issue one request per parameter set instead of using the Native bulk insert protocol. For bulk data, borrow the pool-owned `driver_connection` and call `AsyncClient.insert()`. Naive `datetime` values on the executemany path use `naive_datetime_binding`. Typed SQLAlchemy `DateTime64` binds preserve fractional seconds with client-side and server-side parameters; untyped client-side parameters retain their existing formatting.
- SQLAlchemy multi-row `Insert.values()` statements now compile and execute. Rows can be dictionaries, tuples in table column order, or rows containing SQL expressions, with client-side or server-side bind parameters. This also enables Pandas `to_sql(method="multi")`. See the SQLAlchemy documentation for column selection rules and the bind parameter ceiling that applies to server-side parameters on ClickHouse 26.4 and newer. Closes [#1024](https://github.com/ClickHouse/clickhouse-connect/issues/1024).

### Bug Fixes

- Failed synchronous client construction now releases its dedicated urllib3 pool manager. Repeated connection or configuration failures no longer leave unused pool managers registered. Caller-supplied and shared pool managers are unchanged.
- Async requests waiting for a free connection no longer fail when the pool wait exceeds `connect_timeout`. The timeout still covers DNS, TCP, TLS, and proxy connection setup after a pool slot is available. Closes [#1013](https://github.com/ClickHouse/clickhouse-connect/issues/1013).
- SQLAlchemy SQL-text inserts, comparisons, and literal rendering now preserve fractional seconds for typed `DateTime64` values, including nested arrays and tuples. `DateTime` formatting, timezone handling, and Native bulk inserts retain their existing behavior. SQLAlchemy column types must match the server schema: declaring `DateTime64` over a server `DateTime` column can now raise conversion errors, including in `IN` comparisons. Closes [#1030](https://github.com/ClickHouse/clickhouse-connect/issues/1030).
- Native inserts into `Date` and `Date32` columns now accept timezone-aware datetimes and mixed `date` and `datetime` values. They preserve each value's calendar date without converting its timezone, including in nullable and nested columns. Low cardinality columns also preserve different calendar dates when their datetime values represent the same instant. Closes [#1031](https://github.com/ClickHouse/clickhouse-connect/issues/1031).
- SQLAlchemy arithmetic on ClickHouse `Decimal` columns and aggregates no longer raises an invalid precision or scale error. Expressions preserve configured operand types and existing numeric promotion behavior. Closes [#1027](https://github.com/ClickHouse/clickhouse-connect/issues/1027).
- DB-API `Cursor.executemany()` now preserves the supplied INSERT statement and applies each parameter set through the normal SQL binding path. Expressions, literals, reordered or repeated named binds, target modifiers, INSERT SELECT, quoted identifiers, and server-side coercion are no longer discarded by a heuristic Native rewrite. Parameterized DB-API inserts issue one HTTP request per parameter set, so rows written before a later failure remain committed. Use `Client.insert()` when one Native block and its throughput are required. INSERT row counts now aggregate the server's `written_rows` summaries and report `-1` when no reliable count is available. SQLAlchemy keeps Native bulk inserts for compiler-generated plain INSERT statements, while raw SQL and expression-bearing statements use the SQL path. The established placeholder-less `INSERT INTO table (columns) VALUES` form also keeps its Native compatibility path. In that form, doubled `%%` in identifiers follows the pyformat contract and sends a literal `%` identifier. Closes [#930](https://github.com/ClickHouse/clickhouse-connect/issues/930), [#932](https://github.com/ClickHouse/clickhouse-connect/issues/932), and [#934](https://github.com/ClickHouse/clickhouse-connect/issues/934).
- Multiprocessing workers now reuse one process-local urllib3 `PoolManager`. Creating and closing clients inside workers no longer retains one unused manager per client. Closes [#1016](https://github.com/ClickHouse/clickhouse-connect/issues/1016).
- The async client now retries connection timeouts once for queries, rebuildable inserts, and `raw_insert` with bytes or strings. Raw generator and file bodies still raise the timeout because redirects may have consumed them. Socket read timeouts, connector errors, and certificate errors remain non-retryable. Closes [#1012](https://github.com/ClickHouse/clickhouse-connect/issues/1012).
- Async Rust codec query, NumPy, and Pandas stream contexts now use asynchronous read-ahead cleanup on early exit,
  so thread shutdown no longer blocks the event loop. Abandoned read-ahead streams finish their thread shutdown
  off the event loop and dispatch synchronous source cleanup without leaving an unclosed response or pending task.
- Async clients now report a driver `ProgrammingError` before network I/O when a live aiohttp session is used from a different event loop. Close the client or dispose its SQLAlchemy engine in the owning loop before transfer when possible. If that loop has already closed, perform cleanup in the current loop before reuse, then reopen a directly reused client with `_initialize()`.
- Native sync and async `ping()` calls now normalize a trailing slash in `proxy_path`, so a path such as `/clickhouse/` sends `/clickhouse/ping` instead of `/clickhouse//ping`.
- Checked-out async SQLAlchemy connections now close when returned after awaited engine disposal or when garbage
  collected. Recycle and invalidation use an explicit cancellation-safe terminate path with synchronous aiohttp
  transport fallback when graceful close cannot complete.
- Cancelling `AsyncClient.close()`, context-manager exit, or explicit connection-pool rotation now force-closes the
  detached aiohttp transport before propagating cancellation. Failed graceful session cleanup receives the same
  fallback. Automatic connection-age rotation retires the old session in owned background cleanup, so cancellation
  of the triggering request cannot interrupt or replay another request still using that session. Requests interrupted
  by an explicitly force-closed session are not retried, preventing teardown from replaying an insert body. Concurrent
  close callers do not inherit one another's cancellation while they wait on the same retired session cleanup.
- Cancelling an `AsyncClient` insert while its Native serializer is blocked on the bounded request-body queue now
  shuts down the queue before awaiting the serializer. Async-generator cleanup no longer waits indefinitely, and
  reusable insert contexts release their data and serializer error state after every attempt. External task
  cancellation remains cancellation even when the serializer concurrently reports an error.
- Cancelling an `AsyncClient` query while its Native response is being handed to the parser now closes the response
  source and releases its session lease. Streaming startup and columns-only response reads also close and release
  their responses when interrupted, so later client shutdown no longer waits indefinitely for those abandoned queries.
- `AsyncClient` now closes its newly created aiohttp session when token provider or token installation fails, or when
  cancellation interrupts token resolution or server initialization. These paths no longer leak the session when
  `create_async_client` exits without returning a client. Initialization is serialized per client so cancellation of
  one overlapping context entry cannot close a session initialized successfully by another.
- Async coroutine token providers, including `functools.partial` wrappers, now work when asyncio debug mode is enabled.
  Synchronous providers still run outside the event loop, and synchronous callables that return an awaitable remain
  supported. If cancellation wins while a synchronous provider is still running, a late native coroutine result is
  closed instead of emitting a never-awaited coroutine warning.
- `create_client` and `create_async_client` now convert string-valued pure boolean options from a DSN or `generic_args`,
  including `on` and `off`, so false values no longer act as truthy strings. Both factories report invalid boolean and
  numeric strings as `ProgrammingError`. The async factory preserves fractional timeout values and also
  accepts `connector_limit`, `connector_limit_per_host`, and `keepalive_timeout` from those sources without passing
  duplicate constructor keywords. Explicit non-None connector arguments take precedence over `generic_args`, which
  take precedence over the DSN. `None` falls through to the next source and then the documented defaults.
- The DB-API module now exposes the driver's PEP 249 exception hierarchy. `except clickhouse_connect.dbapi.Error` now catches errors raised by the driver, and SQLAlchemy wraps them in the matching `DBAPIError` subclass instead of allowing them to escape its DB-API exception handling. `StreamFailureError` is now also an `OperationalError`, while remaining catchable by its existing class. Mid-stream failures now expose the numeric ClickHouse error code, and the symbolic error name when error details are enabled.

## 1.8.0, 2026-09-02

### Improvements

- Added native query and insert support for the ClickHouse `MultiPoint` type in the Python and Rust codecs, including containers and SQLAlchemy reflection. Inserting `MultiPoint` values requires ClickHouse 26.8 or later. `Geometry` now supports the `MultiPoint` member added in ClickHouse 26.8 at Native discriminator 6 while preserving the original discriminators 0 through 5. `Geometry` also supports the `typed` query format when selected with the `Geometry` type key. `Variant` format settings do not apply to `Geometry`. The Rust extra now requires `clickhouse-connect-core>=0.2.0,<0.3`.
- Rust codec setup guidance now recommends `pip install "clickhouse-connect[rust,arrow]"` for evaluation because its NumPy and Pandas output paths require PyArrow in 1.8. The lean `rust` extra remains available for standard Python row queries, block streams, and inserts. A missing PyArrow dependency now logs a warning before `native_codec="rust"` falls back to Python.

### Bug Fixes

- SQLAlchemy and Alembic now connect and reflect with `native_codec="rust_strict"`. Dialect metadata statements are marked as driver-internal, so they decode with the Python codec in every codec mode instead of tripping the strict `query_formats` check. Compatible ordinary statements still use the Rust codec.
- Rust codec streaming queries now honor `show_clickhouse_errors`. Mid-stream server errors return the generic message when the setting is `False` and drop the server version trailer when it is `"scrub"`, matching the Python codec on both the sync and async clients.
- Rust codec streams that are discarded without entering their context now close their response and stop the read-ahead thread as soon as the stream is discarded. Previously each abandoned stream retained a thread, socket, and buffered response data for the life of the process.

### Compatibility

- The experimental Rust codec targets Python codec parity, with documented differences in some result cell types, insert validation errors, accepted insert conversions, and `Dynamic` shared-value decoding. See the Rust codec documentation for the full list of known behavior differences.

See the `1.8.0rc1`, `1.8.0rc2`, and `1.8.0rc3` entries below for the other changes included in 1.8.0.

## 1.8.0rc3, 2026-08-27

### Improvements

- SQLAlchemy JSON typed-path validation now reads ClickHouse type arity and numeric bounds from shared driver metadata. Invalid hints that combine a wrong outer argument count with a malformed surplus nested argument now report the outer arity error instead of the nested parsing error. Accepted hints and canonical type names are unchanged. Closes [#990](https://github.com/ClickHouse/clickhouse-connect/issues/990).
- SQLAlchemy `JSON` columns can now declare ClickHouse typed paths with `typed_paths={...}` or simple keyword shorthand, plus dynamic path and type limits and plain and regular expression skip rules. JSON arguments use the same canonical ordering as server reflection. Alembic autogeneration renders configured JSON types as valid Python and round-trips them without a follow-up type migration. Closes [#981](https://github.com/ClickHouse/clickhouse-connect/issues/981).
- Driver `JSON` type names now use the server's canonical argument ordering, omit explicit default limits, and expose decoded `skip_paths` and `skip_regexps`. This changes the `.name` and skips values reflected to all driver users.
- `Time64` now accepts every server-valid precision from 0 through 9 for parsing, reflection, native queries, and DataFrame inserts. NumPy and Pandas queries remain limited to precisions 0, 3, 6, and 9 and raise `ProgrammingError` otherwise.
- `Dynamic` type names now preserve the `max_types` argument.
- Generic `Enum` definitions are accepted and canonicalized to `Enum8` or `Enum16` by value range.
- Type name parsing now handles double quoted identifiers and quoted string literals uniformly. Some type names that previously failed to parse now parse.

### Bug Fixes

- Rust codec NumPy and Pandas queries now support `Time64(0)` with second resolution, including typed JSON paths. Unsupported statically declared `Time64` scales, including nullable, container, `Nested`, `Variant`, and typed JSON types, now raise the same `ProgrammingError` as the Python codec instead of leaking a `KeyError`. The remaining `Dynamic(Time64)` cell type and validation limitations are documented.
- Empty `Tuple()` definitions no longer parse as if they contain a phantom element, and their columns now consume and emit the Native format's per-row marker bytes. Root, nested, named, array-wrapped, and nullable empty tuples now query and insert without misaligning adjacent columns, corrupting values, or failing insert block sizing. Closes [#971](https://github.com/ClickHouse/clickhouse-connect/issues/971).
- Alembic autogenerate now emits valid Python for `SimpleAggregateFunction` and `AggregateFunction` columns, including aggregate names that collide with Python builtins and arguments containing named `Tuple` types. Closes [#992](https://github.com/ClickHouse/clickhouse-connect/issues/992).
- SQLAlchemy can now reflect standalone `Variant` columns, and Alembic autogeneration can compare and round-trip them. Closes [#989](https://github.com/ClickHouse/clickhouse-connect/issues/989).
- Alembic autogenerate now emits valid, lossless Python for `Nested` and named `Tuple` columns, including when they are inside another container. Generated upgrades preserve field names and no longer produce repeated type migrations. Closes [#988](https://github.com/ClickHouse/clickhouse-connect/issues/988).
- Source builds no longer swallow unrelated packaging errors and retry them as a pure Python build. The extensions are now declared optional so setuptools handles the fallback, and a new `CLICKHOUSE_CONNECT_REQUIRE_C=1` makes an extension build failure fatal for CI and redistributable wheels. The default fallback now covers only compiler and linker failures, and a missing Cython outside skip mode fails the build. A default-mode fallback wheel keeps its platform and interpreter tags instead of being tagged `py3-none-any`. `CLICKHOUSE_CONNECT_SKIP_CYTHON=1` still skips the extensions entirely, and setting both flags is an error. Closes [#994](https://github.com/ClickHouse/clickhouse-connect/issues/994).
- The client now sorts and deduplicates `Variant` members to the server's canonical order. Previously a client-declared `Variant` type with non-canonical member order wrote native insert data under the wrong member types.
- `Time64` negative timedelta inserts previously stored incorrect values. `Time64` NumPy timedelta inserts previously stored wrong magnitudes. Both now store correct tick values, and out-of-range NumPy values are rejected instead of incorrectly wrapping.
- Pandas `Timedelta` values in `Time` and `Time64` row inserts now convert like `timedelta`. Nullable timedelta DataFrame columns now insert missing values as `NULL` on Pandas 3 instead of raising `TypeError`.
- SQLAlchemy column DDL now compiles `TypeDecorator` and `with_variant()` types through the active ClickHouse dialect. Dialect-aware types such as a decorator that selects `DateTime64(6, 'UTC')` no longer fall back to generic `DATETIME` in `CREATE TABLE` and related column DDL. Closes [#984](https://github.com/ClickHouse/clickhouse-connect/issues/984).
- IPv6 hosts are now bracketed when building the connection URI, so `get_client(host="2001:db8::1")` connects instead of producing an unusable URI where the first colon of the address reads as the port separator. Applies to both the sync and async clients. Closes [#998](https://github.com/ClickHouse/clickhouse-connect/issues/998).

### Compatibility

- SQLAlchemy: the `alembic` extra now requires `alembic>=1.18`. Earlier versions satisfied the package metadata but failed when importing the ClickHouse Alembic integration because the priority-dispatch API it uses was added in Alembic 1.18. See [#983](https://github.com/ClickHouse/clickhouse-connect/pull/983).

## 1.8.0rc2, 2026-08-20

Follow-up release candidate to 1.8.0rc1, rebased on 1.7.2 so all bug fixes from that stable release are included. The optional Rust codec itself is unchanged.

## 1.8.0rc1, 2026-08-12

### Improvements

- Added an experimental `native_codec` client option that selects the codec for FORMAT Native query decode and insert encode. `python` is the default and uses the existing codec. `rust` prefers the compiled Rust codec and falls back to the Python codec for unsupported options and types, while `rust_strict` raises instead of falling back. Python codec parity is the target, with known differences documented on the rust-codec page. The Arrow methods are unaffected. The compiled codec ships as the separate clickhouse-connect-core wheel, installed with `pip install clickhouse-connect[rust]`. See the rust-codec documentation page for details. This is early access for benchmarking and is not yet a supported path.
- Added native query and insert support for the ClickHouse `Geometry` type. Point values use 2-tuples and the other geometry members use nested lists. SQLAlchemy reflection exposes the public `Geometry` type.
- Added support for all ClickHouse `Interval*` types as signed 64-bit counts in the interval type's unit.

## 1.7.2, 2026-08-19

### Bug Fixes

- SQLAlchemy inspectors bound to an `Engine` can now call `get_columns()` and `reflect_table()` directly on SQLAlchemy 2.x. These methods now acquire and reuse one connection for each reflection operation, while inspectors already bound to a `Connection` continue to reuse it. Table reflection also honors positional `include_columns` and `exclude_columns` filters passed by SQLAlchemy instead of silently reflecting every column. Closes [#967](https://github.com/ClickHouse/clickhouse-connect/issues/967).
- Queries ending in a semicolon now keep the client-appended `FORMAT` clause inside the statement, including when the semicolon is followed by whitespace or a trailing comment. This fixes `query`, `query_arrow`, and `raw_query` with `fmt` for both sync and async clients. A lone directly trailing semicolon keeps the existing fast binding path, and inserts carrying inline data are never passed through the SQL lexer. Insert detection now follows SQL token rules, so quoted text such as `' INSERT INTO '` in a SELECT no longer misroutes the query, and identifiers named `insert` are not mistaken for the keyword. Closes [#903](https://github.com/ClickHouse/clickhouse-connect/issues/903).
- The async client now preserves an explicit `proxy_path` when constructing request URLs. It previously appended `/` unconditionally, changing `/clickhouse` to `/clickhouse/` and `/clickhouse/` to `/clickhouse//`, which could break exact-path proxy routing. Bare authority URLs still use `/`. Closes [#963](https://github.com/ClickHouse/clickhouse-connect/issues/963).
- The synchronous client now normalizes an empty request path to `/` when no `proxy_path` is configured, so requests routed through a forwarding HTTP proxy (`http_proxy`/`HTTP_PROXY`) use the normal absolute-form request-target (`http://host:8123/?query=...`) instead of the RFC-valid but non-normalized `http://host:8123?query=...`, which some proxies reject with HTTP 400 and others forward with the query string silently dropped. Direct connections are unaffected because urllib3 already normalizes the empty path, and an explicit `proxy_path` is left exactly as-is. This matches the async client, which already sent the path. Closes [#951](https://github.com/ClickHouse/clickhouse-connect/issues/951).
- Query placeholders now recognize `$` in server-valid parameter names such as `{id$x:Int32}` or `{$x$:String}`. Previously these names were missed, which omitted their server-side values and could also drop `DateTime64` precision and timezone hints. Placeholder detection is otherwise unchanged from 1.x. A `$name$` dictionary key with a buffer value such as `bytes`, `bytearray`, or `memoryview` stays a raw binary bind. A non-buffer value for such a key can bind through a single `{name:Type}` placeholder, and ambiguous or repeated uses of the name raise `ProgrammingError`. SQLAlchemy `server_side_params` accepts the same names and rejects the reserved `$name$` form. Closes [#936](https://github.com/ClickHouse/clickhouse-connect/issues/936).
- SQLAlchemy ClickHouse types now implement the public literal processor contract, so `TypeDecorator` wrappers and `with_variant()` render ClickHouse literals with proper quoting and escaping. Closes [#965](https://github.com/ClickHouse/clickhouse-connect/issues/965).
- SQLAlchemy ClickHouse type literals containing percent signs now compile safely alongside remaining bound parameters, and server-side parameter mode preserves consecutive percent signs in literals. Closes [#966](https://github.com/ClickHouse/clickhouse-connect/issues/966).
- SQLAlchemy now applies ClickHouse backslash escaping to generic `literal_binds` strings, string `DEFAULT`, `MATERIALIZED`, `ALIAS`, and `TTL` clauses, CREATE comments, and Alembic table and column comment operations. Backslash values now round-trip verbatim instead of being reinterpreted or terminating a quoted literal. ClickHouse-native literal processors and percent handling are unchanged. If custom `TypeDecorator.process_literal_param` or `UserDefinedType` code pre-escaped backslashes as a workaround, remove that workaround because the dialect now applies ClickHouse escaping. Closes [#975](https://github.com/ClickHouse/clickhouse-connect/issues/975).
- SQLAlchemy `union()`, `intersect()`, and `except_()` now compile to explicit `UNION DISTINCT`, `INTERSECT DISTINCT`, and `EXCEPT DISTINCT`, preserving SQLAlchemy's duplicate-removing semantics instead of relying on ClickHouse defaults. Their `union_all()`, `intersect_all()`, and `except_all()` counterparts remain explicit `ALL` operations. Users relying on previous duplicate-preserving behavior from `union_default_mode='ALL'` or ClickHouse's default `intersect_default_mode='ALL'` and `except_default_mode='ALL'` should switch to the corresponding `_all()` method. Closes [#973](https://github.com/ClickHouse/clickhouse-connect/issues/973).
- SQLAlchemy `Select.with_hint()` now emits an `SAWarning` when an applicable table hint would otherwise be silently ignored. The generated SQL remains unchanged for 1.x compatibility. Applications that promote `SAWarning` to an error will now stop at compilation instead of executing without the requested hint. Use the typed `final()`, `sample()`, `prewhere()`, and `limit_by()` methods for those ClickHouse clauses. Raw `with_statement_hint()` tail directives remain supported. Closes [#974](https://github.com/ClickHouse/clickhouse-connect/issues/974).

## 1.7.1, 2026-08-12

### Bug Fixes

- SQLAlchemy 2.1 compatibility. Identifier quoting forwarded the deprecated `force` argument to `IdentifierPreparer.quote`, which SQLAlchemy 2.1 removed, so any dialect use raised `TypeError` on 2.1.0b3. The parent call now passes only the identifier. The optional `force` parameter stays on the ClickHouse preparer for direct callers. Closes [#954](https://github.com/ClickHouse/clickhouse-connect/issues/954).
- SQLAlchemy 1.4 compatibility. Column DDL using the `clickhouse_materialized`, `clickhouse_alias`, or `clickhouse_ttl` options raised `AttributeError` on SQLAlchemy 1.4 because it called a rendering helper that only exists in 2.0. The helper is now implemented locally. This appears to have been broken since 1.1.0.

## 1.7.0, 2026-08-11

### Improvements

- SQLAlchemy JSON columns now support storage-backed subcolumn access with `column["segment"]`, `column.subcolumn("segment", type_=...)`, and the statically typed `json_subcolumn(...)` helper. Nested paths compile as independently quoted dotted identifiers, and typed access uses `CAST`. Closes [#899](https://github.com/ClickHouse/clickhouse-connect/issues/899).
- `show_clickhouse_errors` now accepts `"scrub"` in addition to `True`/`False`. Scrub mode keeps the SQL exception text and symbolic name (for example `UNKNOWN_TABLE`) while stripping the server URL and trailing `(version ...)` trailer from client exception messages. Transport errors and mid-stream `StreamFailureError` messages honor the same setting. When error detail is disabled (`False`), the displayed exception string is generic. The chDB backend now uses the same generic text as HTTP, without its former trailing period. This setting governs `str(exc)` only. Transport errors remain attached as `__cause__`, so tracebacks can still contain the original host, URL, or library error text. Historical string booleans still work, but non-boolean values such as integers and unrecognized strings now raise `ProgrammingError`. Addresses the middle ground requested in [#344](https://github.com/ClickHouse/clickhouse-connect/issues/344).
- SQLAlchemy: added support for materialized common table expressions. `cc_sqlalchemy.select(...).cte("name", materialized=True)` emits `WITH name AS MATERIALIZED (...)`, so a CTE referenced more than once is computed once instead of being inlined and re-executed at each reference. A module-level `cc_sqlalchemy.cte(statement, "name", materialized=True)` does the same for a statement built with the standard `sqlalchemy.select`. The keyword renders only on the ClickHouse dialect. The server materializes the CTE only when the experimental `enable_materialized_cte` setting is also enabled for the query and the analyzer is enabled. Materialized CTEs require ClickHouse 26.3 or later. The SQLAlchemy helpers reject `recursive=True` with `materialized=True` because ClickHouse does not support recursive materialized CTEs. Closes [#900](https://github.com/ClickHouse/clickhouse-connect/issues/900).
- Added the global `naive_datetime_insert` setting for Python object inserts, including naive ISO strings accepted by `DateTime64`. Set it to `"server"` to interpret a naive `datetime` in the timezone declared by the `DateTime` or `DateTime64` column, or in the server timezone when the column has no timezone. The default remains `"local"` in 1.x and preserves the existing host-local conversion. This setting does not change `datetime64`-dtype NumPy and Pandas columns. Use `naive_datetime_binding` to control naive `datetime` query parameters. See [#938](https://github.com/ClickHouse/clickhouse-connect/issues/938).

### Behavior Changes

- Removed runtime compatibility branches for unsupported ClickHouse server versions older than 25.8. Client initialization no longer substitutes the `common.readonly` value for servers older than 19.17 and always attempts guarded Native protocol negotiation, retaining the existing proxy-safe fallback. JSON inserts no longer fall back to `String` serialization for 24.8 and 24.9 servers. The module attribute `clickhouse_connect.datatypes.dynamic.json_serialization_format` remains importable for compatibility but assigning it no longer changes insert behavior. The generated `cast_string_to_dynamic_use_inference` default no longer depends on the obsolete `allow_experimental_json_type` setting. The global `common.readonly` option is deprecated and retained as a no-op. The default local Docker server is now ClickHouse 25.8.
- `datetime.time` and `datetime.timedelta` query parameters are now rendered as quoted literals. A `time` value was previously rendered without quotes and the server rejected it, so some queries added the quotes in the query text as a workaround, for example `WHERE t = '%(t)s'`. Those queries now produce a doubled quote and fail. Remove the manual quotes and bind the value normally. See [#919](https://github.com/ClickHouse/clickhouse-connect/issues/919).
- Naive `datetime` query parameters now bind as wall time instead of being interpreted in the client host timezone. Previously a naive value passed through `astimezone` for server-side `{name:DateTime}` parameters and `DT64Param` values, so the same query could match different rows depending on the timezone of the machine running it. Only workloads that bind naive datetime parameters with a non-UTC host timezone or a non-UTC target timezone are affected. Environments where both the host and the bind target are UTC see no change, and client-side `%` parameters against a UTC server were already sent verbatim. Two changes are observable. First, on a non-UTC host with a UTC target, server-side parameters and `DT64Param` values no longer shift, which corrects silently wrong results. Second, when the bind target is a non-UTC timezone, a naive value now means wall time in that timezone instead of the instant implied by the client local timezone, which can change matched rows for code that relied on the old conversion. A related consequence is that inserting a naive datetime and then filtering with the same naive value no longer matches on a non-UTC host, because the insert path still interprets naive values as host local time. [#938](https://github.com/ClickHouse/clickhouse-connect/issues/938) tracks unifying insert semantics. Timezone-aware datetimes are unchanged and still convert to the target bind timezone. Set `common.set_setting("naive_datetime_binding", "legacy")` to restore the previous behavior exactly. To make a naive value represent a specific instant under either mode, attach the intended `tzinfo` before binding.

### Bug Fixes

- SQLAlchemy identifiers containing `%` now compile safely in statements with bound parameters. The DB-API bulk INSERT path also restores escaped percent signs in table and column names, so `executemany` keeps using one bulk insert instead of falling back to row-by-row execution or sending the wrong identifier. This includes `%2E` JSON key encodings used with `json_type_escape_dots_in_keys`.
- `datetime.time` and `datetime.timedelta` query parameters now bind as a quoted `HH:MM:SS[.ffffff]` literal for `Time` and `Time64` columns. This fixes client-side `%(name)s` binding, timezone-aware `time` values, `timedelta` values, and values nested in arrays and tuples. A naive scalar `time` at the top level of a server-side `{name:Time}` bind already worked and is unchanged. A `timedelta` may be negative and may exceed 24 hours, and a pandas `Timedelta` with sub-microsecond nanoseconds formats a nine digit fraction. Plain `Time` accepts only whole seconds. Addresses the `Time` parameter failure in [#919](https://github.com/ClickHouse/clickhouse-connect/issues/919).
- SQLAlchemy: `Time` and `Time64` columns now accept `datetime.time` and `datetime.timedelta` values in inserts and comparisons, and render correctly with `literal_binds`. The types inherit from the SQLAlchemy `Interval` type, which converted every bound value to an epoch datetime that the server rejected and coerced comparison values to its `DateTime` implementation. Reads still return `timedelta`. Part of [#919](https://github.com/ClickHouse/clickhouse-connect/issues/919).
- DB API module now provides the PEP 249 type constructors `Binary`, `Date`, `Time`, `Timestamp`, `DateFromTicks`, `TimeFromTicks`, and `TimestampFromTicks`. SQLAlchemy `LargeBinary` inserts no longer raise `AttributeError`. Addresses the Binary constructor failure in [#919](https://github.com/ClickHouse/clickhouse-connect/issues/919).
- Fractional `DateTime64` values before the Unix epoch now serialize with the correct second. The serializer truncated negative timestamps toward zero before adding the fractional component, which shifted affected values forward by one second. This affected Python `datetime` values and accepted ISO strings in both naive datetime insert modes. See [#938](https://github.com/ClickHouse/clickhouse-connect/issues/938).
- Parsing a nested `Variant`, `Tuple`, `Nested`, or typed `JSON` column type whose element is an `Enum` with an escaped single quote in a value name no longer corrupts the escape sequence and fails while re-parsing the element type. Closes [#878](https://github.com/ClickHouse/clickhouse-connect/issues/878).
- `None` nested inside an `Array` or `Tuple`, or inside a `Map` when `dict_parameter_format="map"`, now renders as the SQL `NULL` keyword instead of the `\N` sentinel used for top-level values. Top-level scalar `None` binds are unchanged. Closes [#879](https://github.com/ClickHouse/clickhouse-connect/issues/879).
- Inserting empty bytes `b""` into a non-nullable `FixedString(N)` column now zero-pads to N bytes instead of raising `DataError`, matching the existing string and nullable-bytes write paths. Closes [#880](https://github.com/ClickHouse/clickhouse-connect/issues/880).
- Per-query and client settings that are not present in `system.settings` for the current user (including custom settings declared `CHANGEABLE_IN_READONLY` on a role) are now forwarded to ClickHouse instead of raising `ProgrammingError: Setting ... is unknown or readonly`. The client cannot discover those settings without extra privileges, so the server is treated as authoritative. Setting `invalid_setting_action` to `drop` still drops them, so a single settings dict stays portable across server versions. Known readonly settings still honor `invalid_setting_action`, and reserved HTTP request parameter names such as `query`, `user`, `default_format`, and the `param_` bound-parameter namespace still raise a client-side `ProgrammingError` because they are not settings. Closes [#530](https://github.com/ClickHouse/clickhouse-connect/issues/530).
- SQLAlchemy reflection and metadata queries now force internal `String` decoding, so `set_default_formats("String", "bytes")` no longer turns reflected database, table, or column names into `bytes`. The Alembic startup current database lookup uses the same internal format. Alembic version table queries do not use the internal override and remain affected by a global `String` bytes format. Closes [#920](https://github.com/ClickHouse/clickhouse-connect/issues/920).
- Removing a block comment for query type detection no longer joins the tokens around it. The server lexer treats a comment as a token separator, but `remove_sql_comments` replaced it with nothing, so `SELECT/*c*/number FROM numbers(9)` became the single token `SELECTnumber`, stopped looking like a `SELECT`, and the client side `query_limit` was silently dropped, while `SELECT number FROM numbers(9)/*c*/LIMIT 1` became `numbers(9)LIMIT 1`, hid the real `LIMIT`, and the client appended a second one that the server rejected with `Code: 62`. A removed block comment now leaves a single space behind, and the trailing `LIMIT 0` check that routes a query to the columns only metadata probe accepts any whitespace between `LIMIT` and `0` instead of exactly one space, so `LIMIT /*c*/0` keeps reaching that probe. A `--` line comment is unchanged, its terminating newline was already kept. Closes [#928](https://github.com/ClickHouse/clickhouse-connect/issues/928).
- The native streaming response buffer again detects mid-stream server exceptions proactively. Its in-band exception scan built the markers as `__exception__<tag>` and `<tag>__exception__`, but the server separates `__exception__` from the tag with a CRLF on both markers (`__exception__\r\n<tag>` ... `<tag>\r\n__exception__`), so the scan never matched and the exception block was only recovered by the last-chunk fallback in `NativeTransform.parse_response`. When the block spanned a transport-chunk boundary that fallback saw just a fragment and surfaced a truncated or garbled error instead of the real ClickHouse exception. Both the pure Python and compiled Cython buffers are corrected. Closes [#915](https://github.com/ClickHouse/clickhouse-connect/issues/915).
- DB-API `Cursor.description` now reports the result type's top-level nullability instead of hardcoding `null_ok=True`, including the implicit null values supported by `Variant`, `Dynamic`, and `SimpleAggregateFunction` over a nullable element type. Existing `type_code` values are unchanged, and types whose nullability is unknown report `None`. The empty-result metadata probe also recognizes leading ClickHouse comments, including nested block comments, and is best effort, so a failed probe leaves `description` empty instead of raising after the original query succeeded. Closes [#902](https://github.com/ClickHouse/clickhouse-connect/issues/902), [#907](https://github.com/ClickHouse/clickhouse-connect/issues/907), and [#909](https://github.com/ClickHouse/clickhouse-connect/issues/909).
- Compound values stored in JSON shared data, such as arrays of objects, heterogeneous arrays, and nested arrays, are now decoded to Python objects instead of being returned as raw bytes. `Date`, `DateTime`, and `DateTime64` values in shared data, both as scalars and inside arrays, now decode as well. Closes [#897](https://github.com/ClickHouse/clickhouse-connect/issues/897).
- `AsyncClient` no longer tears down the aiohttp response from the parser's executor thread when a query fails mid-stream. The synchronous cleanup cancelled the producer task and closed the response directly, which raced with the event loop handling the server's connection abort and could surface an `AttributeError` from asyncio's SSL shutdown on TLS connections instead of the real `StreamFailureError`. Cleanup is now scheduled onto the event loop with `call_soon_threadsafe`.

## 1.6.0, 2026-07-23

### Bug Fixes
- `AsyncClient` initialization no longer overwrites user-supplied session settings with generated defaults. A client created with `settings={'date_time_input_format': 'basic'}` previously had that value replaced by the generated `best_effort` default. User settings now always win, matching the sync client.
- An `AsyncClient` created with both client certificates and an access token now sends the mutual TLS authentication headers and the `Authorization: Bearer` header together, matching the sync client. The certificates previously suppressed the token at construction, while the `token_provider` option re-added its token right after initialization, so the two async token paths disagreed with each other. The server resolves the credential precedence.
- Dict-valued settings such as `additional_table_filters` no longer crash with `DB::Exception: Cannot parse quoted string` when passed through `query()`'s `settings` parameter. The value was rendered with Python's own `str()`/`repr()` of the dict, which mixes single and double quotes and is not valid ClickHouse map-literal syntax; it is now rendered as a properly single-quoted, escaped ClickHouse map literal. Closes [#501](https://github.com/ClickHouse/clickhouse-connect/issues/501).
- Explicit NaN and infinity values in nullable `BFloat16` row inserts are now stored instead of being written as 0.
- Inserting an `Array(Dynamic)` column no longer raises `ZeroDivisionError` when a sampled row holds an empty array. The insert block size estimate now treats an empty sample as minimal instead of dividing by its length.

### Improvements
- Async clients now emit URL query parameters in the same order as the sync client on every request. The parameter names and values are unchanged, so this is only visible to systems that match or sign the exact request URL.
- Client creation no longer fails when the `client_protocol_version` capability probe errors on the sync client. The client falls back to running without the newer native protocol features and logs the probe failure at debug level, matching the async client.
- Added an experimental in-process chDB backend. `get_client(interface='chdb')` or a `chdb://` DSN returns a standard client that runs queries against an embedded chDB engine instead of a ClickHouse server, supporting the full query, insert, streaming, and Arrow client surface. Use the `path` argument or a `chdb:///on/disk/path` DSN for a persistent database. Requires the `chdb` package, installable with `pip install clickhouse-connect[chdb]`. chDB allows one engine per process, has no async client, and does not support external data.
- Replaced the `zstandard` dependency with the stdlib `compression.zstd` module (Python 3.14+) and `backports.zstd` (Python 3.10-3.13), which provides the same API as the stdlib module. This gives a single consistent call surface across all supported Python versions and removes a dependency that diverges from the standard library. zstd compression remains fully supported on all standard Python installs. In the rare case of a custom CPython 3.14+ interpreter compiled without zstd support, the driver now still imports, drops zstd from the advertised compression methods, and raises a clear error only if zstd is explicitly requested. Closes [#577](https://github.com/ClickHouse/clickhouse-connect/issues/577).

## 1.5.0, 2026-07-15

### Bug Fixes

- SQLAlchemy: the Alembic `op.rename_table` now emits `RENAME TABLE old TO new`. It previously emitted the standard `ALTER TABLE old RENAME TO new`, which ClickHouse rejects. Standard SQLAlchemy indexes are now filtered from ClickHouse autogenerate output, and `Column(index=True)`, `Index(...)`, `op.create_index`, and `op.drop_index` raise a clear Alembic error before partially applying DDL. Use the ClickHouse-specific `op.add_clickhouse_index` and `op.drop_clickhouse_index` helpers for data-skipping indexes. Part of [#839](https://github.com/ClickHouse/clickhouse-connect/issues/839).
- SQLAlchemy: fixed several Alembic ClickHouse DDL helper edge cases. Raw SQL fragments containing `:name` are no longer parsed as SQLAlchemy bind parameters, dictionary comments now escape backslashes correctly, explicit schemas are honored for legal dotted table names, `CREATE MATERIALIZED VIEW` no longer accepts a misleading `clickhouse_settings` suffix that ClickHouse stores inside the SELECT definition, and custom ClickHouse operation objects now render through Alembic autogenerate instead of raising `ValueError`. Part of [#839](https://github.com/ClickHouse/clickhouse-connect/issues/839).
- SQLAlchemy: `ClickHouseSelect` now keeps its typed ClickHouse chainables after column-shape methods such as `add_columns()`, `with_only_columns()`, `column()`, and `reduce_columns()`. `cc_sqlalchemy.select()` also works on SQLAlchemy 1.4. Closes [#844](https://github.com/ClickHouse/clickhouse-connect/issues/844).
- SQLAlchemy: wrapping a ClickHouse type in a SQLAlchemy `TypeDecorator` no longer raises `TypeError: result_processor() takes 0 positional arguments but 2 were given` when reading results. Closes [#847](https://github.com/ClickHouse/clickhouse-connect/issues/847).
- SQLAlchemy: MergeTree engine key clauses (`order_by`, `partition_by`, `primary_key`, `sample_by`, `ttl`) now accept arbitrary SQL expressions such as `col.desc()`, `func.cityHash64(a, b)`, `tuple_(...)`, and interval TTL expressions, in scalar and list forms. Expressions were previously either rejected with a `TypeError` in list form or rendered through the wrong dialect in scalar form. Plain strings, `text()`, and bare `Column` inputs render exactly as before, and expression engines round-trip through `repr()` for Alembic autogeneration. Closes [#845](https://github.com/ClickHouse/clickhouse-connect/issues/845).
- SQLAlchemy: `has_database()` now uses `EXISTS DATABASE` instead of querying `system.databases`. On ClickHouse servers from 25.10 through 26.4 `system.databases` omitted DataLakeCatalog and other remote databases by default, so `has_database()` reported `False` for databases that actually exist and broke schema-existence checks. `EXISTS DATABASE` consults the database catalog directly and is correct on every server version. Closes [#849](https://github.com/ClickHouse/clickhouse-connect/issues/849).
- SQLAlchemy: `MATERIALIZED` and `ALIAS` columns now keep their `comment`, `codec`, and `ttl` options in generated DDL. Column clauses are also now emitted in the order ClickHouse requires, `COMMENT` then `CODEC` then `TTL`, which fixes a separate pre-existing case where any column that combined a codec with a comment produced invalid SQL that the server rejected. `DEFAULT`, `MATERIALIZED`, and `ALIAS` remain mutually exclusive. Closes [#856](https://github.com/ClickHouse/clickhouse-connect/issues/856).
- DB API `Cursor.executemany` no longer silently falls off the bulk insert fast path when an INSERT names backtick-quoted dotted columns, the wire form of `Nested` sub-columns such as `` `directory`.`id` ``. `unescape_identifier` stripped only the outermost backtick pair, so the normalized column names kept their inner backticks and never matched the row dict keys. The comparison always failed, so the operation degraded to slow per-row execution, and with dict rows and pyformat placeholders it could raise `ProgrammingError`. `unescape_identifier` now removes backtick quoting from compound identifiers correctly. Closes [#820](https://github.com/ClickHouse/clickhouse-connect/issues/820).
- The compiled Cython response buffer now decodes LEB128 varint values of 2^31 and larger correctly. Each 7-bit group was shifted in signed 32-bit arithmetic before being widened to the 64-bit accumulator, so any varint of 2^31 or more was truncated or corrupted. This affected string and nullable string column lengths and every other varint read on the compiled path. The pure Python reader was already correct. Closes [#828](https://github.com/ClickHouse/clickhouse-connect/issues/828).
- `command()` now returns an empty string for a read that produces an empty result set, instead of a truthy `QuerySummary` that made `if result:` misleading. Closes [#865](https://github.com/ClickHouse/clickhouse-connect/issues/865).
- Native inserts and reads of `QBit` columns with a dimension greater than 8 no longer corrupt the vector. Data written by earlier clients was stored incorrectly and should be re-inserted. Closes [#866](https://github.com/ClickHouse/clickhouse-connect/issues/866).

### Improvements
- SQLAlchemy: added runtime Alembic operations for ClickHouse-specific DDL. The new helpers cover skip indexes, projections, table settings, materialized views, and dictionaries, including plural add/drop helpers for indexes and projections. The plural index and projection helpers emit a single comma-joined `ALTER TABLE`, so replicated deployments avoid the `Code: 517 CANNOT_ASSIGN_ALTER` race that separate statements can trigger. Helpers render valid SQL in offline `--sql` mode, and helpers whose signature includes `clickhouse_settings` render that mapping as an inline `SETTINGS` clause. Closes [#839](https://github.com/ClickHouse/clickhouse-connect/issues/839).
- SQLAlchemy: added a chainable `Select.ch_join()` so ClickHouse JOIN modifiers can be written in normal SQLAlchemy chaining style instead of nesting the `ch_join()` helper inside `select_from()`. It takes the strictness modifiers ALL, ANY, ASOF, SEMI, and ANTI, the GLOBAL distribution modifier, plus USING and CROSS, all as keyword arguments, and chains so multi-join queries stay readable. The existing `ch_join()` factory is unchanged. Closes [#827](https://github.com/ClickHouse/clickhouse-connect/issues/827).
- SQLAlchemy: added `cc_sqlalchemy.select()` which returns a `ClickHouseSelect`. It exposes the ClickHouse chainable modifiers such as `ch_join`, `final`, `sample`, `array_join`, `prewhere`, and `limit_by` as typed methods so static type checkers accept them without suppressions. The existing `sqlalchemy.select()` path keeps working unchanged. Closes [#837](https://github.com/ClickHouse/clickhouse-connect/issues/837).
- SQLAlchemy: `execution_options(settings={...})` now forwards per-query ClickHouse settings through the dialect and DB-API cursor instead of silently ignoring them. This works for Core and `text()` statements, connection-level execution options, `execute`, `executemany`, and the bulk-insert path, while continuing to use the existing client settings validation. Settings set at the connection or engine level compose with per-statement settings, with the per-statement value taking precedence for any key set at both levels, so a connection or engine level default applies to every execution including implicit ORM queries such as `selectinload` and lazy attribute loads without overriding explicit per-query settings. Closes [#838](https://github.com/ClickHouse/clickhouse-connect/issues/838) and [#846](https://github.com/ClickHouse/clickhouse-connect/issues/846).
- Added a `typed` read format for `Variant` columns. When two members of a `Variant` share a Python type, such as `Variant(DateTime, DateTime64(3))` or `Variant(Float32, Float64)`, the decoded value alone did not record which member produced it, so the originating ClickHouse type was unrecoverable. Reading with the `typed` format wraps each value as a `TypedVariant` carrying both the value and its `type_name`, and these values feed straight back into inserts. The default read format stays `native` and returns bare values as before, so existing behavior is unchanged. Enable it per query with `query_formats={'Variant': 'typed'}` or globally with `set_read_format('Variant', 'typed')`. Closes [#825](https://github.com/ClickHouse/clickhouse-connect/issues/825).

## 1.4.2, 2026-07-06

### Bug Fixes
- Async inserts and queries with an in-memory body larger than 1 MiB no longer emit an aiohttp `ResourceWarning` about sending a large body directly with raw bytes. Closes [#850](https://github.com/ClickHouse/clickhouse-connect/issues/850).

## 1.4.1, 2026-06-30

### Bug Fixes
- SQLAlchemy: importing the ClickHouse Alembic integration no longer changes Alembic autogenerate output for other database dialects. The ClickHouse renderers for `CreateTableOp`, `AddColumnOp`, and `DropTableOp` were registered as process-wide replacements with no dialect guard, because Alembic renderers have no per-dialect dispatch. Any non-ClickHouse autogenerate run in the same process then used the ClickHouse renderers, which dropped the `nullable` argument from columns whose nullability was not set explicitly and injected `cc_sqlalchemy` imports. The renderers now fall back to Alembic's built-in rendering for non-ClickHouse dialects. Closes [#832](https://github.com/ClickHouse/clickhouse-connect/issues/832).
- Several public `AsyncClient` methods now carry the return-type annotations their sync `Client` counterparts already had. `close`, `close_connections`, `query_np`, `query_df`, `query_arrow`, `set_client_setting`, and `set_access_token` were missing them, so downstream projects running mypy with `--disallow-untyped-calls` got `no-untyped-call` errors on calls like `await client.close()` once the package began shipping `py.typed` in 1.4.0. The async client surface is now fully annotated. This is a type-only change with no runtime effect. Closes [#831](https://github.com/ClickHouse/clickhouse-connect/issues/831).

## 1.4.0, 2026-06-29

### Bug Fixes
- `QueryResult.first_item` and `QueryResult.first_row` now return `None` for an empty result set instead of raising `IndexError`. Both properties indexed element `[0]` without checking the row count, so they crashed when a query returned no rows. They now short-circuit on an empty result in both row-oriented and column-oriented mode. Closes [#824](https://github.com/ClickHouse/clickhouse-connect/issues/824).
- `Cursor.executemany` now correctly resets `rowcount` and reports the number of inserted rows after a bulk insert. Previously, `rowcount` retained the value from the previous operation. The insert summary is also appended to `cursor.summary`, consistent with the non-bulk path. In addition, passing a generator as `seq_of_parameters` no longer raises `TypeError`; the bulk-insert optimisation is now skipped for non-indexable iterables and the operation falls through to the row-by-row path as PEP 249 requires.
- Fixed a connection failure partway through reading a query result being silently treated as a complete result. The reader detected the broken stream but discarded the error once any rows had already been read, so a truncated result was returned as if it were whole. A mid-stream read failure now raises `StreamFailureError`, carrying the server-side error message when ClickHouse reported one. Closes [#802](https://github.com/ClickHouse/clickhouse-connect/issues/802).
- `Client.insert_arrow` and `AsyncClient.insert_arrow` no longer drop the `transport_settings` argument. It was passed positionally into the `compression` parameter, so transport settings were ignored and a non-empty value corrupted the request. It is now forwarded correctly.
- `command` now raises `ProgrammingError` when binary parameter binds are combined with command data or external data, instead of placing binary content into the URL query string. This applies to both the sync and async clients.
- Importing clickhouse-connect no longer emits a `DeprecationWarning` for the `array` `'u'` type code. The compiled buffer module built an unused `array.array('u', [])` template at import time. The `'u'` (wchar_t) code was deprecated and is scheduled for removal in 3.16, where this would have become an `ImportError`. The template is removed, which also lets projects that run with `-W error` import the package. Closes [#815](https://github.com/ClickHouse/clickhouse-connect/issues/815).
- The SQLAlchemy `Nullable` and `LowCardinality` DDL helpers are now functions that return a concrete `ChSqlaType`. They were classes whose `__new__` returned a different type, which type checkers cannot model, so `Array(LowCardinality(String))` raised a spurious mypy error despite working at runtime. Runtime behavior is unchanged. Closes [#819](https://github.com/ClickHouse/clickhouse-connect/issues/819).

### Improvements
- The Cython extension modules now declare free-threading compatibility, so importing clickhouse-connect on a free-threaded Python build such as 3.14t no longer silently re-enables the GIL. As part of this change, `ResponseBuffer.read_uint64` no longer uses a module level scratch buffer for its big-endian byte swap, which was the one piece of shared mutable state in the C modules. Building from source now requires Cython 3.1 or later. The CI test matrix now runs the full suite on free-threaded Python 3.14t as a non-blocking job. Free-threading support remains experimental.
- `QueryResult.query_id` now returns an empty string instead of `None` when the server reported no query id. This matches `QuerySummary` and makes the property consistently typed as `str`.
- clickhouse-connect now ships PEP 561 type information. The `py.typed` marker is included so downstream type checkers can use the package annotations. Closes [#692](https://github.com/ClickHouse/clickhouse-connect/issues/692).
- `create_client`, `create_async_client`, `connect()`, and the DB-API `Connection` constructor now accept `None` for `port` and `database` to request the driver's defaults, in addition to omitting them. Previously the public type hints exposed the internal sentinel values `0` for port and `"__default__"` for database, so callers had no clean way to say "not specified". `None` is now the documented, typed way to do that at every level. The old sentinel values are still accepted, so the change is backward compatible. Closes [#801](https://github.com/ClickHouse/clickhouse-connect/issues/801).

### Compatibility
- `Client.insert`, `AsyncClient.insert`, and `raw_insert` now require `column_names` to be a `Sequence` rather than a bare `Iterable`. A one-shot iterator such as a generator already failed at runtime because the column names are measured and iterated more than once, so the type hint now matches the real requirement.

## 1.3.0, 2026-06-11

### Improvements
- Build and publish Windows ARM64 `win_arm64` wheels for CPython 3.10 through 3.14, including the free-threaded 3.14 build. Closes [#785](https://github.com/ClickHouse/clickhouse-connect/issues/785).
- Server errors now expose structured fields on the raised exception. `DatabaseError` and `OperationalError` carry a numeric `code` attribute with the ClickHouse error code and a `name` attribute with the symbolic name such as `UNKNOWN_TABLE`, so callers can branch on `exc.code` instead of parsing the message string. `code` is set even when `show_clickhouse_errors` is disabled. `name` is only set when error detail is enabled. Both default to `None` when unavailable, such as on transport errors. Closes [#786](https://github.com/ClickHouse/clickhouse-connect/issues/786).

### Bug Fixes
- DB API `Cursor.executemany` no longer raises `AttributeError: 'tuple' object has no attribute 'keys'` when rows are passed as sequences instead of mappings. The bulk insert optimization assumed every row was a dict, but PEP 249 allows `seq_of_parameters` to contain sequences, and `cursor.execute` already accepted positional parameters. Sequence rows now use the same bulk insert path, taking column names from the INSERT statement when present. This fixes consumers like Airflow's `DbApiHook.insert_rows(executemany=True)`, which passes tuples.
- Large query parameter payloads are now automatically sent as form data in the request body instead of the URL query string. Server-side bind parameters were urlencoded into the request URL, so a large `IN` list or a high-dimensional vector embedding could produce a URL that HTTP intermediaries such as nginx, AWS ALB, and CloudFront reject with HTTP 414. The client now routes parameters to the POST body once their encoded length passes a threshold, which keeps the URL small. Setting `form_encode_query_params=True` still forces form encoding for all queries. Queries using binary parameter binds are never promoted automatically and only use form encoding when the flag is set. This does not change the server's per-value size limit, which is governed by `http_max_field_value_size`. Applies to both sync and async clients. Closes [#740](https://github.com/ClickHouse/clickhouse-connect/issues/740).
- `uuid.UUID`, `IPv4Address`, and `IPv6Address` values nested inside `Array`, `Tuple`, or `Map` server-side bind parameters are now quoted, matching client-side parameter formatting. Previously they rendered unquoted, so an `IN` list of UUIDs bound to `{name:Array(String)}` (as produced by SQLAlchemy `Column.in_` with `server_side_params=True`) was rejected by the server with `Code: 26 ... cannot be parsed as Array(String)`. Closes [#791](https://github.com/ClickHouse/clickhouse-connect/issues/791).
- A datetime parameter whose name genuinely ends in `_64` is no longer renamed when the query binds that exact name. `bind_query` treated any trailing `_64` as a DateTime64 precision hint and stripped it before looking at the query, so a placeholder like `{param_64:DateTime64(6)}` was left unbound and the server rejected the query. SQLAlchemy hits this with `server_side_params=True` once a statement reaches 64 anonymous parameters. The suffix is now only treated as a hint when the full name does not appear as a placeholder in the query, which leaves the documented `_64` convention working as before. Closes [#790](https://github.com/ClickHouse/clickhouse-connect/issues/790).

## 1.2.0, 2026-06-08

### Improvements
- SQLAlchemy: opt-in server-side bind parameters via `create_engine(url, server_side_params=True)`. The dialect then emits ClickHouse native `{name:Type}` / `{name:Array(Type)}` placeholders instead of client-side string interpolation. Off by default. Closes [#735](https://github.com/ClickHouse/clickhouse-connect/issues/735).
- Added a `token_provider` client option (sync and async). It accepts a callable returning an access token string; the callable is invoked once for the initial token and again to fetch a fresh token whenever the server rejects the current one (authentication failure), retrying the request once. Mutually exclusive with `access_token` and `username`/`password`.
- Added a `headers` option to `create_client`/`create_async_client` for attaching custom HTTP headers to every request, including the initialization queries sent during client creation. Useful for HTTP gateways that require auth headers such as Cloudflare Access service tokens.

### Bug Fixes
- A `datetime` bound to a server-side `{name:DateTime64(...)}` placeholder now keeps its sub-second precision instead of being truncated to seconds. The declared parameter type drives this, so no `_64` name suffix or manual `DT64Param` wrapper is needed, and it applies through `Array` and `Tuple` hints. Plain `DateTime` binds are unchanged. Closes [#739](https://github.com/ClickHouse/clickhouse-connect/issues/739).
- Strip `--` line comments that have no following space when classifying queries, so a DDL with a leading `--sql`-style comment is routed as a command instead of raising `StreamFailureError`. Closes [#499](https://github.com/ClickHouse/clickhouse-connect/issues/499).
- SQLAlchemy: implement reflection on the dialect itself so `MetaData.reflect()` and `Inspector.get_multi_columns()` work.
- SQLAlchemy: UDT-based types (`UUID`, `IPv4`/`IPv6`, `JSON`, `Nested`, geometry types, `AggregateFunction`, etc.) now return concrete `python_type` classes instead of `None`, matching SQLAlchemy's `TypeEngine.python_type` contract.
- SQLAlchemy: `Array` now subclasses `sqlalchemy.types.ARRAY` and exposes `item_type`.
- `bytes`/`bytearray` query parameters now render as ClickHouse string literals (each byte as `\xHH`) instead of the Python repr, fixing inserts into `FixedString`/`String` columns through the SQLAlchemy dialect. Closes [#777](https://github.com/ClickHouse/clickhouse-connect/issues/777).
- The `dsn` passed to `create_client`/`create_async_client` now percent-decodes the username, password, and database, so credentials containing reserved characters can be supplied URL-encoded (`pass%20word` becomes `pass word`). A literal `%` in a DSN must now be written as `%25`. A DSN with a username and no password now sends an empty password rather than the literal string `None`. Closes [#713](https://github.com/ClickHouse/clickhouse-connect/issues/713).

## 1.1.1, 2026-05-27

### Bug Fixes
- Async client: `ping()` now routes through the configured proxy, matching `_raw_request`. Previously the proxy was omitted, so `ping()` falsely returned `False` on networks where the server was only reachable via the proxy. Closes [#757](https://github.com/ClickHouse/clickhouse-connect/issues/757).
- Fix `query("SHOW ROW POLICIES")`/`query("SHOW POLICIES")` by routing these non-tabular statements without appending `FORMAT Native`. Empty row-policy `SHOW` command results now return `""` instead of `QuerySummary`. Closes [#761](https://github.com/ClickHouse/clickhouse-connect/issues/761).
- Async client: retry stale keep-alive resets surfaced by aiohttp as `ClientOSError` or `ClientConnectionResetError`, fixing large async inserts on killed pooled connections. Closes [#763](https://github.com/ClickHouse/clickhouse-connect/issues/763).
- Async client: do not retry aiohttp timeout, connector, or fingerprint errors as these can indicate the request was already delivered or a config issue, not a stale connection.
- Sync client: also retry stale keep-alive `BrokenPipeError` (in addition to `ConnectionResetError`), matching the async behavior.

## 1.1.0, 2026-05-26

### Compatibility
- Async client now requires `aiohttp>=3.9.0`. This is required to support TLS SNI override via `server_host_name`, because aiohttp added the per-request `server_hostname` option in 3.9.
- SQLAlchemy: the `alembic` extra now requires `alembic>=1.16` (previously `>=1.9`) so the documented `IF EXISTS` / `IF NOT EXISTS` Alembic operation kwargs are available.

### Bug Fixes
- SQLAlchemy: `op.add_column(..., clickhouse_settings={...})` now works through the public Alembic operations API, and rendered `AddColumnOp` migrations preserve extra ClickHouse kwargs.
- SQLAlchemy: Alembic migrations now handle comments with ClickHouse-compatible syntax. Column comments on `CREATE TABLE` / `ADD COLUMN` no longer emit rejected `COMMENT ON COLUMN` statements; table comments are now emitted in generated DDL, reflected for no-op autogenerate, and changed or dropped with `ALTER TABLE ... MODIFY COMMENT`.
- Async client: `server_host_name` now also overrides the TLS SNI / certificate hostname, matching the sync client. Previously the async path only applied it to the HTTP `Host` header, so connecting to host A while presenting SNI B (the 0.x `pool_mgr=urllib3.PoolManager(server_hostname=...)` pattern, useful for ClickHouse Cloud VPC endpoints reached via external DNS) was not expressible against the new aiohttp-based client. Both `_raw_request` and `ping()` now pass `ssl=self._ssl_context, server_hostname=self.server_host_name` per request when an SSL context is in use. Closes [#752](https://github.com/ClickHouse/clickhouse-connect/issues/752).
- Drain the full `retries` budget on connection-error retries in `_raw_request` instead of only retrying once. Previously both the sync and async clients gated network-error retries on `attempts == 1`, so two consecutive `aiohttp.ServerDisconnectedError`s (or `ConnectionResetError`s on the sync path) surfaced as `OperationalError` even when `query_retries` would have allowed another attempt. Read paths now drain `query_retries`; insert/command paths still get one retry (`retries=0` callers). Sync `raw_query` and `raw_stream` (the foundation for `query_arrow` / `query_arrow_stream`) now also pass `query_retries` so they match their async counterparts. Adds a `0.1 * attempts` backoff between connection-error retries to match the 429/503/504 branch. Closes [#754](https://github.com/ClickHouse/clickhouse-connect/issues/754).
- `quote_identifier` now re-escapes inputs that start and end with `` ` `` or `"` but contain unescaped inner occurrences of the same quote character, instead of passing them through unchanged. Validly pre-quoted identifiers like backslash or doubled-quote escaping still pass through untouched. Closes [#737](https://github.com/ClickHouse/clickhouse-connect/issues/737).
- SQLAlchemy: quote string-valued engine and operation settings as ClickHouse string literals when rendering `SETTINGS` clauses. Previously settings like `MergeTree(settings={"storage_policy": "hot_cold"})` or `op.add_column(..., clickhouse_settings={"mutations_sync": "2"})` emitted unquoted SQL (`storage_policy = hot_cold`), which ClickHouse rejected. Numeric and boolean settings are unchanged.
- SQLAlchemy: preserve engine `settings` on reflection. `build_engine()` previously hardcoded `engine.settings = {}` even when the reflected DDL contained a `SETTINGS` clause, so callers reading `engine.settings` after reflection saw an empty dict. `settings` is now populated from the parsed engine kwargs, decoding ClickHouse string-literal escapes (`\\`, `\'`, `\n`, etc.) and preserving float-valued settings as floats — round-trip parity with the construction path.
- SQLAlchemy: `Inspector` error messages from `get_table_metadata()` now report the resolved database name i.e. from `currentDatabase()` when `schema` was not provided instead of literal `None`.

## 1.1.0a2, 2026-05-07

Follow-up alpha to 1.1.0a1 with a fix for an ORM compile-path regression in the new ClickHouse Select modifiers, rebased on `1.0.0rc3` so the insert-retry fix from rc3 is also included.

### Bug Fixes
- SQLAlchemy: `FINAL`, `SAMPLE`, `PREWHERE`, and `LIMIT BY` modifiers are now preserved when a `select()` is built from ORM-mapped attributes (e.g. `select(Event.id)`) rather than Core columns. Previously the ORM compile path rebuilt the inner Select via `Select._create_raw_select`, which dropped the modifier instance attributes, so the compiled SQL silently emitted no modifier. The compiler now falls back to `compile_state.select_statement` (the original user-built Select) to recover the modifiers. Closes [#730](https://github.com/ClickHouse/clickhouse-connect/issues/730).

## 1.0.1, 2026-05-19

### Bug Fixes
- Recognize `Fixed/UTC±HH:MM:SS` timezones emitted by ClickHouse servers without an IANA tz database (in column types, `X-ClickHouse-Timezone`, and `SELECT timezone()`). Previously raised `ProgrammingError` on any column read, parameter bind, or client init touching one. The exact `±24:00:00` boundary remains rejected because Python's `datetime.timezone` cannot represent it. Closes [#702](https://github.com/ClickHouse/clickhouse-connect/issues/702).
- Async client: drain in-flight requests before closing the underlying aiohttp session. Sharing a single `AsyncClient` across concurrent coroutines previously raised `RuntimeError: Session is closed` (and related `Connection reset` / `QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING` cascades) whenever `max_connection_age` triggered a pool rotation while other tasks had requests in flight. `close_connections()` now installs the new session before retiring the old one, and waits for outstanding requests (including streaming responses) to release their lease before tearing it down. `close()` clears `self._session` so post-close calls fail with `ProgrammingError` instead of leaking aiohttp's `RuntimeError`. Closes [#744](https://github.com/ClickHouse/clickhouse-connect/issues/744)
- Async client: `ca_cert="certifi"` shorthand now resolves to `certifi.where()`, matching the sync client. Previously the async path passed the literal string to `ssl_context.load_verify_locations`, producing `FileNotFoundError`. Closes [#742](https://github.com/ClickHouse/clickhouse-connect/issues/742)
- Fix SQLAlchemy dialect rendering for `ILIKE` and `NOT ILIKE` expressions to use native ClickHouse syntax instead of the generic SQLAlchemy `lower(...) LIKE lower(...)` fallback.

## 1.0.0, 2026-05-13

No code changes since `1.0.0rc3`. See the `1.0.0rc1`, `1.0.0rc2`, and `1.0.0rc3` entries below for the full set of changes included in the 1.0.0 release.

Upgrading from a 0.15.x or earlier release? See [MIGRATION.md](MIGRATION.md) for a guide to the breaking changes and their replacements.

## 1.0.0rc3, 2026-05-07

### Bug Fixes
- Fix intermittent `Code: 62. Empty query. (SYNTAX_ERROR)` on inserts when a pooled keep-alive connection is reset between attempts. The retry path now rebuilds the insert body instead of replaying an already-drained generator. Affects both sync and async clients. Closes [#731](https://github.com/ClickHouse/clickhouse-connect/issues/731)

## 1.1.0a1, 2026-05-06

This is an **alpha preview** of the upcoming 1.1.0 release, published from the alembic integration branch for early testing. It includes everything in 1.0.0rc2 plus the items below. The new SQLAlchemy and Alembic APIs introduced here may change before 1.1.0 final.

### Improvements
- **SQLAlchemy: Alembic migration support.** Full Alembic integration for ClickHouse schema migrations: autogeneration of migration scripts from SQLAlchemy metadata, upgrade/downgrade lifecycle, and round-tripping of ClickHouse-specific DDL. Supported operations include create/drop table, add/alter/drop/rename column, type and nullability changes, defaults, comments, `IF EXISTS` guards, column placement with `AFTER`, and operation-level `clickhouse_settings`. ClickHouse table engines (`MergeTree`, `ReplacingMergeTree`, etc.) and dictionaries are preserved through the migration lifecycle. Install via `pip install clickhouse-connect[alembic]`. See `clickhouse_connect/cc_sqlalchemy/alembic/WORKED_EXAMPLE.md` for an end-to-end walkthrough.
- **SQLAlchemy: ClickHouse `Dictionary` type support.** Reflect, create, and drop ClickHouse dictionaries through SQLAlchemy and Alembic.
- **SQLAlchemy: `PREWHERE`, `LIMIT BY`, and lambda expressions** are now available as chainable Select constructs for ClickHouse-specific query shapes.
- **SQLAlchemy: Multi-column `ARRAY JOIN` label preservation.** `ARRAY JOIN` aliases now survive through compilation, fixing label-loss issues with parallel array expansion.
- **SQLAlchemy: Migration shim for `clickhouse-sqlalchemy` users.** New `cc_sqlalchemy.types` and `cc_sqlalchemy.engines` import-compatible modules ease migration from `clickhouse-sqlalchemy`. See `clickhouse_connect/cc_sqlalchemy/MIGRATING_FROM_CLICKHOUSE_SQLALCHEMY.md`.
- **SQLAlchemy 1.4 and 2.x compatibility improvements** across the dialect and DDL compiler paths.
- **Inspector: cloud quirk reflection fixes** for ClickHouse Cloud-specific schema reflection edge cases.
- **DDL compiler improvements** including better handling of nested container types and Tuple adaptation.

### Bug Fixes
- Fix Alembic autogenerated migrations rendering enum types (including nested container types) with the correct ClickHouse-compatible representation.

## 1.0.0rc2, 2026-05-05

### Improvements
- Order-of-magnitude faster `DateTime` and `DateTime64` reads for naive UTC and UTC-equivalent timezones. The Cython read paths now decode via epoch arithmetic and construct `datetime` objects directly via the CPython datetime C API, bypassing `datetime.fromtimestamp` and the Python-level `datetime(...)` constructor. Also fixes Cython `DateTime` conversion bugs and expands epoch-arithmetic test coverage.
- Significantly faster `Map` reads and writes. The read path avoids materializing an intermediate pair tuple, with the win scaling with entries per row. The write path moves into a new Cython `build_map_columns` helper.
- Order-of-magnitude faster fixed-width numeric inserts from numpy arrays, with significantly lower peak memory. A new Cython `write_native_col` helper writes 1-D C-contiguous numpy arrays of matching dtype directly into the output buffer via `memcpy`, avoiding the per-element conversion the previous path required.
- Significantly faster `Decimal` and `BigDecimal` reads. The decode path no longer constructs intermediate strings per row, building values directly from the integer column via `Decimal.scaleb`.

### Bug Fixes
- Async client: retry once when a pooled keep-alive connection is closed by the server and aiohttp raises `ServerDisconnectedError` with the default `"Server disconnected"` message. The existing retry path covered `"Connection reset"` and `"Remote end closed"`, but not the bare `ServerDisconnectedError()` produced by recent aiohttp versions, which surfaced as an `OperationalError("Network Error: Server disconnected")` on the first request after an idle period.
- SQLAlchemy `Bool` type now accepts and forwards `**kwargs` to the underlying `SqlaBoolean` constructor. SQLAlchemy's `SchemaType` machinery passes internal kwargs (e.g., `_create_events`) when copying or adapting the type during ORM model use or `Table.to_metadata()`, which previously raised a `TypeError`. Fixes [#705](https://github.com/ClickHouse/clickhouse-connect/issues/705)
- SQLAlchemy: `CreateDatabase` with `engine="Replicated"` now emits a closing `)` after the `(zoo_path, shard, replica)` arguments, fixing previously invalid DDL on this path. The same arguments and the `system.tables` lookup in `get_engine` now go through bound parameters and the existing `format_str` helper instead of raw f-string interpolation.

## 1.0.0rc1, 2026-04-22

### Breaking Changes
- Dropped the `pytz` dependency in favor of the standard library `zoneinfo`. On Windows, `tzdata` is pulled in automatically. On slim Linux containers without a system tzdb, install `pip install clickhouse-connect[tzdata]`.
- Unknown timezone strings from `query_tz`, `column_tzs`, or the server now surface `zoneinfo.ZoneInfoNotFoundError` internally (previously `pytz.exceptions.UnknownTimeZoneError`). User-visible `ProgrammingError`/log messages suggest the `tzdata` extra. Closes [#714](https://github.com/ClickHouse/clickhouse-connect/issues/714).
- Remove the legacy executor-based async client. The `AsyncClient(client=...)` constructor pattern, `executor_threads`, and `executor` parameters are no longer supported. Use `clickhouse_connect.get_async_client()` (or `create_async_client()`) which creates a native aiohttp-based async client directly. The `pool_mgr` parameter is also rejected on the async path. `aiohttp` remains an optional dependency, installed via `pip install clickhouse-connect[async]`.
- The internal `AiohttpAsyncClient` class has been renamed to `AsyncClient` and the module `clickhouse_connect.driver.aiohttp_client` has been removed. Import `AsyncClient` from `clickhouse_connect.driver` as before.
- Removed the deprecated `utc_tz_aware` parameter entirely. Use `tz_mode` instead: `"naive_utc"` (default, was `False`), `"aware"` (was `True`), or `"schema"` (unchanged). Closes [#654](https://github.com/ClickHouse/clickhouse-connect/issues/654), [#665](https://github.com/ClickHouse/clickhouse-connect/issues/665)
- Removed the deprecated `apply_server_timezone` parameter entirely. Use `tz_source` instead: `"auto"` (default), `"server"` (was `True`), or `"local"` (was `False`).
- Dropped pandas 1.x support. Minimum pandas version is now 2.0. Users with pandas < 2.0 will get a `NotSupportedError` at import time. Non-pandas usage is unaffected. Closes [#661](https://github.com/ClickHouse/clickhouse-connect/issues/661)
- Removed the `preserve_pandas_datetime_resolution` common setting. Datetime columns now always return their natural resolution, e.g. `datetime64[s]` for `DateTime`, `datetime64[ms]` for `DateTime64(3)`, instead of coercing everything to `datetime64[ns]`. Closes [#662](https://github.com/ClickHouse/clickhouse-connect/issues/662)
- Dropped Python 3.9 support. The minimum supported Python version is now 3.10. 0.15.x is the last series supporting Python 3.9.

### Bug Fixes
- Fix Dynamic/JSON column reads when a path's inferred type sorts alphabetically after `"SharedVariant"`. ClickHouse's `DataTypeVariant` constructor sorts its members alphabetically by name, and discriminator bytes on the wire index into that sorted order. The client appended `SharedVariant` to the variant list without sorting, so affected paths were read as the wrong variant. Closes [#712](https://github.com/ClickHouse/clickhouse-connect/issues/712)
- Fix async streaming race condition that caused unhandled `InvalidStateError` exceptions on early stream termination. When breaking out of an async stream early, `shutdown()` scheduled a `set_result` callback for pending futures via `call_soon_threadsafe`, but `Task.cancel()` could cancel the future before the callback ran. The done-check is now deferred into the callback itself so it sees the actual future state at execution time.
- SQLAlchemy: Wrap raw SQL strings in `text()` in `ChClickHouseDialect.get_schema_names()` and `get_table_names()`, so `Inspector.get_schema_names()` and `get_table_names()` work on SQLAlchemy 2.x instead of raising `ObjectNotExecutableError`.

### Development
- Replaced pylint with [Ruff](https://docs.astral.sh/ruff/) for linting and formatting. Double quotes are now the standard quote style. Bulk formatting commits are listed in `.git-blame-ignore-revs`. CI lint job no longer requires building C extensions or installing project dependencies, significantly reducing lint check time.

### Improvements
- Package version is now exposed as `clickhouse_connect.__version__` (a string), following Python packaging conventions. The version remains single-sourced from `clickhouse_connect/_version.py`. Users can access version information via `clickhouse_connect.__version__`, `importlib.metadata.version("clickhouse-connect")`, or the `clickhouse_connect.common.version()` helper.
- Lazy loading of optional dependencies (numpy, pandas, pyarrow, polars) now applies to the async client as well, matching the pattern established in 0.15.0 for the sync client.
- Clearer error message when attempting to use the async client without aiohttp installed.
- The `generic_args` parameter is now properly parsed on the async client creation path, matching the sync client behavior.
- Pandas 3.x compatibility. Removed deprecated `copy=False` parameter from `Series()`, `concat()`, and `astype()` calls. Updated datetime insert path to use vectorized numpy conversion instead of element-by-element nanosecond arithmetic.

## 0.15.1, 2026-03-30

### Bug Fixes
- Use timezone from parameter type hint instead of `server_tz` when formatting tz-aware datetimes in `{param:Type}` bind expressions. Previously, `bind_query` always converted datetimes to the server timezone, ignoring explicit timezone declarations in type hints like `DateTime64(6, 'UTC')`. This caused incorrect query results when `server_tz` differed from the hint timezone. Handles `LowCardinality`, `Nullable`, and container type wrappers. Fixes [#697](https://github.com/ClickHouse/clickhouse-connect/issues/697)

## 0.15.0, 2026-03-26

### Improvements
- SQLAlchemy: Comprehensive ClickHouse JOIN support via the new `ch_join()` helper. All strictness modifiers (`ALL`, `ANY`, `SEMI`, `ANTI`, `ASOF`), the `GLOBAL` distribution modifier, and explicit `CROSS JOIN` are now available. Use with `select_from()` to generate ClickHouse-specific join syntax like `GLOBAL ALL LEFT OUTER JOIN`. Closes [#635](https://github.com/ClickHouse/clickhouse-connect/issues/635)
- SQLAlchemy: `array_join()` now supports multiple columns for parallel array expansion. Pass a list of columns and a matching list of aliases to generate `ARRAY JOIN col1 AS a, col2 AS b, col3 AS c`. Single-column usage is unchanged. Closes [#633](https://github.com/ClickHouse/clickhouse-connect/issues/633)
- SQLAlchemy: `ch_join()` now supports `USING` syntax via the new `using` parameter. Pass a list of column name strings to generate `USING (col1, col2)` instead of `ON`. This is important for `FULL OUTER JOIN` where `USING` merges the join column correctly while `ON` produces default values (0, '') for unmatched sides. Closes [#636](https://github.com/ClickHouse/clickhouse-connect/issues/636)
- SQLAlchemy: Add missing Replicated table engine variants: `ReplicatedReplacingMergeTree`, `ReplicatedCollapsingMergeTree`, `ReplicatedVersionedCollapsingMergeTree`, and `ReplicatedGraphiteMergeTree`. Closes [#687](https://github.com/ClickHouse/clickhouse-connect/issues/687)
- Lazy imports for optional dependencies (numpy, pandas, pyarrow, polars). If installed, these heavy libraries are no longer imported at `import clickhouse_connect` time. They are only imported when features that need them are actually used. The C/Numpy optimization bridge is also deferred. This speeds up bare import time of `clickhouse-connect` about 4X in environments where all four are installed. Closes [#589](https://github.com/ClickHouse/clickhouse-connect/issues/589)

### Other
- Remove `py.typed` marker file. The package does not have comprehensive type annotations, so the PEP 561 marker was causing false type errors for mypy/pyright users. Closes [#691](https://github.com/ClickHouse/clickhouse-connect/issues/691)

### Bug Fixes
- SQLAlchemy: Fix `.final()` and `.sample()` silently overwriting each other when chained. Both methods now store modifiers as custom attributes on the `Select` instance and render them during compilation, replacing the previous `with_hint()` approach that only allowed one hint per table. Chaining in either order (e.g. `select(t).final().sample(0.1)`) correctly produces `FROM t FINAL SAMPLE 0.1`. Also fixes rendering for aliased tables (`FROM t AS u FINAL`) and supports explicit table targeting in joins. Fixes [#658](https://github.com/ClickHouse/clickhouse-connect/issues/658)
- SQLAlchemy: Fix `sqlalchemy.values()` to generate ClickHouse's `VALUES` table function syntax. The compiler now emits `VALUES('col1 Type1, col2 Type2', ...)` with the column structure as the first argument, instead of the standard SQL form that places column names after the alias. Generic SQLAlchemy types are mapped to ClickHouse equivalents (e.g. `Integer` to `Int32`, `String` to `String`). Also handles CTE usage by wrapping in `SELECT * FROM VALUES(...)`. Fixes [#681](https://github.com/ClickHouse/clickhouse-connect/issues/681)
- SQLAlchemy: Fix `GraphiteMergeTree` and `ReplicatedGraphiteMergeTree` to properly single-quote the `config_section` argument as ClickHouse requires.

## 0.14.1, 2026-03-11

### Bug Fixes
- Fix JSON and Dynamic column read paths to properly decode shared variant data instead of returning raw binary with discriminator byte prefixes. Shared data values, used when paths exceed `max_dynamic_paths` or types exceed `max_dynamic_types` are now decoded from ClickHouse's binary variant encoding. Scalar types like integers, floats, strings, booleans, and nulls as well as nested objects are now fully decoded. Compound types like Array, Tuple, Map, DateTime, Date, Decimal, and UUID are not yet decoded and will be returned as raw bytes. Fixes [#599](https://github.com/ClickHouse/clickhouse-connect/issues/599), [#615](https://github.com/ClickHouse/clickhouse-connect/issues/615), and [#674](https://github.com/ClickHouse/clickhouse-connect/issues/674)
- SQLAlchemy: Fixed empty ORM/DBAPI SELECT results so `cursor.description` is still populated when ClickHouse Native format returns no data blocks. This restores correct handling for empty result sets, including parameterized and limited queries. Closes [#675](https://github.com/ClickHouse/clickhouse-connect/issues/675)
- Restore the default Cython runtime path so compiled `driverc` modules are used again unless `CLICKHOUSE_CONNECT_USE_C=0` is set. Fix C/Python parity issues in streaming exception handling, `FixedString` string reads, nullable array helpers, and numpy conversion helpers, and expand CI and unit parity coverage to keep the optimized and pure-Python paths in sync. Addresses [#676](https://github.com/ClickHouse/clickhouse-connect/issues/676)
- Simplify `pivot` in the Cython data conversion module to use `tuple(zip(*...))` instead of a manual tuple-building loop which matches the pure-Python implementation and provides significant insert speedup.

## 0.14.0, 2026-03-09

### Breaking Changes
- Renamed `apply_server_timezone` parameter to `tz_source` across Client and HttpClient. The new `tz_source` parameter accepts string values: `"auto"` (default, was `None`), `"server"` (was `True` or `"always"`), and `"local"` (was `False`). The old `apply_server_timezone` parameter is still accepted but emits a `DeprecationWarning` and will be removed in 1.0. Passing both `tz_source` and `apply_server_timezone` raises `ProgrammingError`. The `"always"` value (which had no distinct runtime behavior from `True`) maps to `"server"`.
- Renamed `utc_tz_aware` parameter to `tz_mode` across Client, QueryContext, and all query methods. The new `tz_mode` parameter accepts string values: `"naive_utc"` (default, was `False`), `"aware"` (was `True`), and `"schema"` (unchanged). The old `utc_tz_aware` parameter is still accepted but emits a `DeprecationWarning` and will be removed in 1.0. Passing both `tz_mode` and `utc_tz_aware` raises `ProgrammingError`. Closes [#654](https://github.com/ClickHouse/clickhouse-connect/issues/654)
- Removed the deprecated `Object('json')` type. This was the legacy experimental JSON type that has been superseded by the new `JSON` type in ClickHouse. Closes [#556](https://github.com/ClickHouse/clickhouse-connect/issues/556)

### Deprecations
- Pandas 1.x support is now deprecated and will be removed in v1.0.0. A `DeprecationWarning` is emitted at import time for pandas 1.x users.

### Improvements
- Added support for the `SAMPLE` clause in SQLAlchemy statements. Note: Due to a SQLAlchemy limitation, only one hint (SAMPLE or FINAL) can be applied per table; chaining both will silently ignore one. For now, this change enables use of sample(), but chaining with final() is not yet supported.  Closes [#634](https://github.com/ClickHouse/clickhouse-connect/issues/634)
- **Experimental:** Added Python 3.14 free-threading (cp314t) wheel builds for all platforms. The full test suite currently (as of 2 MAR, 2026) passes under free-threaded Python, but is not added to the CI test matrix at this time nor has it been otherwise tested to any degree. Free-threading support should be considered experimental with no guarantees of correctness at this time. Closes [#573](https://github.com/ClickHouse/clickhouse-connect/issues/573)

## 0.13.0, 2026-02-26

### Improvements
- BREAKING CHANGE: Implement native write path for `Variant` data type with type-aware dispatching.
Previously, all values inserted into a `Variant` column were stringified and sent to the server, which
would store them in the `String` member if present, or attempt server-side conversion otherwise. Values
are now serialized using their native ClickHouse types client-side (e.g. inserting `100` into
`Variant(Int64, String)` stores `Int64(100)` instead of `String("100")`). Key changes:
  - Values that don't match any variant member now raise `DataError` instead of being stringified and
  delegated to the server.
  - A `typed_variant(value, 'TypeName')` helper is provided for cases where automatic dispatch
  cannot resolve the target type, such as when multiple variant members map to the same Python
  type (e.g. `Array(UInt32)` vs `Array(String)`).
- Added `utc_tz_aware="schema"` mode which returns timezone-aware datetimes only when the server's column schema explicitly defines a timezone (e.g. `DateTime('UTC')`), and naive datetimes for bare `DateTime` columns. This matches the ClickHouse schema definition exactly. Not yet supported for Arrow-based query methods. Closes [#645](https://github.com/ClickHouse/clickhouse-connect/issues/645)
- Add type annotations to public API methods in `Client`, `AsyncClient`, `HttpClient`, and `QueryResult`. Ref [#567](https://github.com/ClickHouse/clickhouse-connect/issues/567)

### Bug Fixes
- Fix `dict_add` parameter typed as builtin `any` instead of `typing.Any`.
- Recognize `UPDATE` as a command so lightweight updates work correctly via `client.query()` and SQLAlchemy.
- SQLAlchemy: `GROUP BY` now renders label aliases instead of full expressions which avoids circular reference errors when an alias shadows a source column name in ClickHouse.

## 0.12.0rc1, 2026-02-11
- Implement a native async client. Closes [#141](https://github.com/ClickHouse/clickhouse-connect/issues/141)

## 0.11.0, 2026-02-10

### Python 3.9 Deprecation
Python 3.9 EOL'd Oct 2025. Support for Python 3.9 is now softly deprecated and has been removed from our CI test matrix but
distribution wheels will continue to be built until the 1.0 release or until the builds naturally fail, whichever comes first.
A `DeprecationWarning` will now be displayed when initializing the client on Python 3.9. Users should plan to upgrade to
Python 3.10+ as 3.9 compatibility may break unexpectedly in future updates.

### Bug Fixes
- Fix issue where settings matching server defaults were not stored on client during initialization. Explicitly setting a default value is now respected (e.g., to prevent ClickHouse from auto-enabling optimizations). Closes [#638](https://github.com/ClickHouse/clickhouse-connect/issues/638)
- Raise OperationalError when ResponseSource hits network failure before any data is received. Previously, empty result would be returned. Closes [#620](https://github.com/ClickHouse/clickhouse-connect/issues/620)
- Fix issue with DROP table in client temp table test.
- Fixed a bug where InsertContext state was not reset on insert failure, leading to reuse errors when data was passed separately.
- Fixed UTC-equivalent timezone recognition issue where servers returning `Etc/UCT`, `GMT`, or other UTC-equivalent timezone names caused inconsistent behavior with `utc_tz_aware=False`. DateTime columns with explicit UTC timezones now correctly return naive datetimes when `utc_tz_aware=False` regardless of the specific UTC-equivalent timezone name returned by the server. Closes [#629](https://github.com/ClickHouse/clickhouse-connect/issues/629)
- Fixed percent sign (`%`) double encoding in SQLAlchemy string literals when using `text()` queries with `formatDateTime` and similar functions. The cursor now correctly unescapes `%%` back to `%` for non-parameterized queries. Closes [#297](https://github.com/ClickHouse/clickhouse-connect/issues/297)

### Improvements
- Add support for mid-stream exceptions. Closes [#626](https://github.com/ClickHouse/clickhouse-connect/issues/626)
- Add support for QBit data type. Closes [#570](https://github.com/ClickHouse/clickhouse-connect/issues/570)
- Add the ability to create table from PyArrow objects. Addresses [#588](https://github.com/ClickHouse/clickhouse-connect/issues/588)
- Always generate query_id from the client side as a UUID4 if it is not explicitly set. Closes [#596](https://github.com/ClickHouse/clickhouse-connect/issues/596)
- Extend support for creating tables from PyArrow objects to include datetime/timestamp types. Closes [#605](https://github.com/ClickHouse/clickhouse-connect/issues/605)
- Add pre-commit hooks for auto-linting contributions at commit time. Addresses [#607](https://github.com/ClickHouse/clickhouse-connect/issues/607)
- Add missing type annotation. Closes [#567](https://github.com/ClickHouse/clickhouse-connect/issues/567)
- Auto-enable `cancel_http_readonly_queries_on_client_close` setting for HTTP clients to ensure SELECT queries are cancelled on the server when the client disconnects. Closes [#641](https://github.com/ClickHouse/clickhouse-connect/issues/641)

## 0.10.0, 2025-11-14

### Bug Fixes
- Fixed DST fallback bug in DateTime and DateTime64 types caused by passing potentially ambiguous times to pd.DateTimeIndex constructor. Closes [#585](https://github.com/ClickHouse/clickhouse-connect/issues/585)
- Fixed issue with JSON key dot escaping. Closes [#571](https://github.com/ClickHouse/clickhouse-connect/issues/571)

### Improvements
- Added SQLAlchemy core API support for `ARRAY JOIN` and `FINAL` modifier. Closes [#579](https://github.com/ClickHouse/clickhouse-connect/issues/579)
- Added Python 3.14 support (non-free-threaded build only; free-threaded builds are not yet supported). Closes [#574](https://github.com/ClickHouse/clickhouse-connect/issues/574)
- Added `utc_tz_aware` parameter to client and query methods to opt in to returning timezone-aware UTC objects for DateTime/DateTime64 columns. Default behavior remains the same and returns tz naive objects for backward compatibility. Note: this parameter will likely be removed and only return tz-aware dts in some future release. Closes [#566](https://github.com/ClickHouse/clickhouse-connect/issues/566)
- Added `executor` parameter to `AsyncClient` constructor to allow passing a custom executor for async operations. This allows users to control the concurrency and thread pool used by the async client.

## 0.9.2, 2025-09-25

- Updated `python_requires` to drop Python 3.8 and advertise support for 3.9–3.13
- Allow passing `role` as a field in the `settings` keyword argument to set a role for a specific query

## 0.9.1, 2025-09-16

- Fix problem with typing that forced numpy to be installed.

## 0.9.0, 2025-09-16

### Breaking Changes
- **WARNING: BREAKING CHANGE** — Removed support for sqlalchemy 1.3 which reached its EOL in 2021. The minimum required version is now 1.4.40.
- **WARNING: BREAKING CHANGE** — Behavior for reading from IPv6 columns has changed:
  - With `read_format='native'`, the client will **always** return [`ipaddress.IPv6Address`](https://docs.python.org/3/library/ipaddress.html#ipaddress.IPv6Address) objects, even for IPv4-mapped addresses (e.g., `"::ffff:192.168.1.1"`). Previously, the client returned [`ipaddress.IPv4Address`](https://docs.python.org/3/library/ipaddress.html#ipaddress.IPv4Address) objects for these cases. This change enforces type consistency and avoids surprising implicit conversions. If your application requires IPv4 objects, you can explicitly convert using the [`ipv4_mapped`](https://docs.python.org/3/library/ipaddress.html#ipaddress.IPv6Address.ipv4_mapped) attribute of `IPv6Address`.
  - With `read_format='string'`, the client will **always** return IPv6 string representations, e.g., `"::ffff:192.168.1.1"` instead of `"192.168.1.1"`, for the same reasons as above. If you require only the IPv4 string, you can parse or truncate this in your application code.
  - Closes [#493](https://github.com/ClickHouse/clickhouse-connect/issues/493)

### Major Features
- Added support for SQLAlchemy 2.x. The minimum required version is 1.4.40. Closes [#263](https://github.com/ClickHouse/clickhouse-connect/issues/263)
- Added Polars support for Arrow-based query and insert methods (`query_df_arrow`, `query_df_arrow_stream`, `insert_df_arrow`). This initial implementation provides basic dataframe conversion through the Arrow format, similar to how we support the pyarrow-backed pandas dataframes. Closes [#111](https://github.com/ClickHouse/clickhouse-connect/issues/111) and [#542](https://github.com/ClickHouse/clickhouse-connect/issues/542)
- Added support for querying/inserting pyarrow-backed DataFrames:
  - `query_df_arrow()`: returns a pandas DataFrame with PyArrow dtype backend. Note that Arrow data types are preserved without additional conversions.
  - `query_df_arrow_stream()`: Streaming version of `query_df_arrow()` for processing large result sets.
  - `insert_df_arrow()`: Optimized insertion method for pandas DataFrames with PyArrow backend, which should provide better performance than standard `insert_df()`.
- Added Time and Time64 type support. Closes [#509](https://github.com/ClickHouse/clickhouse-connect/issues/509)
- Support for both pandas 1.x and 2.x.
- Added support for Nullable(JSON) types
- Added support for BFloat16 types

### Improvements
- Add support for lightweight `DELETE` in sqlalchemy. Closes [#382](https://github.com/ClickHouse/clickhouse-connect/issues/382)
- Added support for `SELECT`/`JOIN` operations via SQLAlchemy's core API (table operations and explicit statements--not ORM sessions-based queries)
- Added client connection option `rename_response_column` (default `None`) that allows the user to define how response columns are automatically renamed according to a predefined scheme. Helpful for stripping alias prefixes, etc. in potentially complex queries. Closes [#228](https://github.com/ClickHouse/clickhouse-connect/issues/228)
- Add third-party library identifiers (name/version) in the User-Agent, e.g. pandas/2.2.5. Users can opt out by changing the common setting `send_integration_tags` to `False`.
- Added support for form encoding query parameters when using HTTP interface. This addresses [#342](https://github.com/ClickHouse/clickhouse-connect/issues/342). Query parameters can now be sent as form-encoded data in the request body by setting `form_encode_query_params=True` when creating the client. This is particularly useful for queries with large parameter payloads that might exceed URL length limits.
- Added support for special [interval types](https://clickhouse.com/docs/en/sql-reference/data-types/special-data-types/interval). Closes [#391](https://github.com/ClickHouse/clickhouse-connect/issues/391)
- Added new common setting option "preserve_pandas_datetime_resolution" (default is `False`) allowing pandas 2.x users to opt into (when set to `True`) using the additional pandas 2.x datetime64/timedelta64 resolutions of "s", "ms", "us". If set to `False` or using pandas 1.x, all datetime64/timedelta64 resolutions will be coerced to "ns". (See [here](https://pandas.pydata.org/docs/whatsnew/v2.0.0.html#construction-with-datetime64-or-timedelta64-dtype-with-unsupported-resolution) for more info). Closes [#165](https://github.com/ClickHouse/clickhouse-connect/issues/165) and [#531](https://github.com/ClickHouse/clickhouse-connect/issues/531)
- Tightens up type consistency of date-like objects when using `query_df`
- When writing to an IPv6 column type, the client will "promote" IPv4 addresses to IPv4-mapped IPv6 addresses to prevent write errors. Closes [#498](https://github.com/ClickHouse/clickhouse-connect/issues/498)
- Changed `AsyncClient.settings` typing to `Optional[Dict[str, Any]]` to accept None inputs.
- Added more robust error handling and tests. Closes [#508](https://github.com/ClickHouse/clickhouse-connect/issues/508)
- Replace the use of deprecated `datetime.utcfromtimestamp`

### Bug Fixes
- Fixed an AttributeError on `http.client` when importing `clickhouse_connect` under certain circumstances
- Fixes problem with df inserts of Time and Time64 types. Closes [#524](https://github.com/ClickHouse/clickhouse-connect/issues/524)

## 0.8.18, 2025-06-24

### Improvements
- Added a standalone test file (`tests/unit_tests/test_driver/test_cursor.py`) for testing cursor behavior

### Bug Fixes
- Fix SQLAlchemy execution error by using text() function by @lakako in https://github.com/ClickHouse/clickhouse-connect/pull/491
- Test fixes for main by @genzgd in https://github.com/ClickHouse/clickhouse-connect/pull/497
- Ensure types are returned even if there are no rows by @orian in https://github.com/ClickHouse/clickhouse-connect/pull/500
- Added a standalone test file (`tests/unit_tests/test_driver/test_cursor.py`) for testing cursor behavior
- Fix some issues with cursor behavior by @joe-clickhouse in https://github.com/ClickHouse/clickhouse-connect/pull/506
    - Reset cursor location after performing an execute.
    - Fix behavior of `fetchall` to only return rows from the current cursor location.
    - Fixes logic of `fetchmany` to respect size parameter.

## 0.8.17, 2025-04-10

### Improvements
- The parameter `transport_settings` has been added to the Client query and insert methods.  For the HTTP client (currently
the only  option), this dictionary of string is directly translated into additional HTTP headers at a query level.  This can
be used to provide additional proxy directives or other extra 'non-ClickHouse' information that is passed via headers.
Thanks to [Paweł Szczur](https://github.com/orian) of PostHog for the original PR!
- There was previously no way to add a path to the ClickHouse server host in cases where the ClickHouse server was
behind a proxy that used path based routing (such as `https://big_proxy:8080/clickhouse).  The new `proxy_path`
`get_client` argument can now be used to set that path.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/486

### Bug Fix
- Version 0.8.16 introduced a bug where changing a Client setting value and then changing that setting value back to the
  original server value would fail to restore the original setting.  This has been fixed.  Closes
  https://github.com/ClickHouse/clickhouse-connect/issues/487

## 0.8.16, 2025-03-28
### Bug Fixes
- Don't send a setting value if the setting is already correct according to the `system.settings` table. 
Closes https://github.com/ClickHouse/clickhouse-connect/issues/469
- Ensure that the http `user_agent` header is in ascii.  Note this could lead to an incorrectly encoded `os_user` if the
os_user is not an Ascii string.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/484
- Fix "cannot access local variable" exception where the http client encounters an unexpected streaming error.  Also
log that unexpected streaming error to assist debugging.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/483
- Check that arrow/pandas is installed when calling `query_df` and `query_arrow` and raise a more meaningful exception
if the required library is absent.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/477

### Improvements
- Some typing hints have been corrected.  Thanks to [Avery Fischer](https://github.com/biggerfisch) for the PR!
- The docker based tests have been fixed to work with security improvements in recent ClickHouse releases
- Query string cleanup is now (in theory) microseconds faster.  Thanks to [Sviatoslav Bobryshev](https://github.com/sbobryshev)
for the optimization

## 0.8.15, 2025-01-25
### Bug Fix
- The async client was not shutting down its associated executor thread pool, result in a memory leak if multiple
async clients were created.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/424.  Note that the `close`
function for the async client is now async to cleanly close down the pool.  The recommended way to use an async client
is now within an AsyncContext.  See the associated [PR](https://github.com/ClickHouse/clickhouse-connect/pull/457) for details.
Thanks to ClickHouse core developer @pufit for the fix!  

## 0.8.14, 2025-01-13
### Bug Fix
- Fix an edge case where a Pandas dataframe that contains _only_ Int64 (or smaller) values would cause an exception when
inserting into a ClickHouse "big int" table of U/Int128/256.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/452

## 0.8.13, 2025-01-07
### Bug Fix
- Fix missing default for new access_token parameter.  Thanks to [Lukas Thaler](https://github.com/lukasthalerINNIO) for the PR.

## 0.8.12, 2025-01-06
### Improvement
- Added support for JWT authentication (ClickHouse Cloud feature). 
It can be set via the `access_token` client configuration option for both sync and async clients. 
The token can also be updated via the `set_access_token` method in the existing client instance.
NB: do not mix access token and username/password credentials in the configuration; 
the client will throw an error if both are set.

## 0.8.11, 2024-12-21
### Improvement
- Support of ISO8601 strings for inserting values to columns with DateTime64 type was added.  If the driver detects
that the inserted data for a DateTime64 is a string, it will attempt to parse an ISO-8601 datetime from that string.
Other string formats are not currently supported.  Thanks to [Nikita Reznikov](https://github.com/rnv812) for the PR!

### Bug Fix
- Correctly handled native format column prefixes and insert names for Variant/Dynamic/JSON.
Fixes https://github.com/ClickHouse/clickhouse-connect/issues/441 and likely some other issues with experimental types Variant,Dynamic, and JSON.

## 0.8.10, 2024-12-14
### Bug Fixes
- The experimental JSON type would break in some circumstances with ClickHouse server version 24.10 and later.  This has
been fixed.  The fix is incompatible with ClickHouse version 24.8 and 24.9 however, so see the above WARNING about
mixing JSON types
- Experimental JSON types within a Tuple was broken.  This has been fixed; however, the fix fails on ClickHouse server
versions 24.8 and 24.9.  If you need Tuple(JSON) support, you must use ClickHouse server version 24.10 or later.
Closes https://github.com/ClickHouse/clickhouse-connect/issues/436.

## 0.8.9, 2024-12-02
### Bug Fix
- Roll back some timezone changes that caused incorrect usage of "local time" objects for some ClickHouse queries.  Note that
has deprecated "naive" timestamps; however converting everything to timezone aware objects (with the UTC timezone as appropriate)
causes some numpy and possibly Pandas side effects.  Eventually naive datetime object support will be deprecated/eliminated,
but it will take some time to ensure no breaking changes.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/433

## 0.8.8, 2024-11-27
### Improvement
- Handle low level HTTP errors as "Stream Complete".  This provides better compatibility with the most recent
ClickHouse version when the HTTP stream is abruptly closed after a server error.

## 0.8.7, 2024-11-21
### Improvement
- Added basic support for ClickHouse geometric types Ring, Polygon, MultiPolygon, LineString, and MultiLineString.
Closes https://github.com/ClickHouse/clickhouse-connect/issues/427

### Bug Fix
- Settings/parameters from one Client will no longer leak into later client instantiations.  Fixes
https://github.com/ClickHouse/clickhouse-connect/issues/426

## 0.8.6, 2024-11-01
### Bug Fixes
- Correctly stream unchunked HTTP responses.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/417.
- Don't use `wait_end_of_query` for any streaming requests.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/416

## 0.8.5, 2024-10-24
### Bug fix
- Inserts into a Nullable integer/float column could throw an exception if the first value was `None` and the column
required conversion to the numeric type (such as Python str to float).  This has been fixed.  Note that "mixed" Python
types in an insert data set will still throw an exception (i.e., Python strings and ints should not be combined into
the same column for insert.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/414

## 0.8.4, 2024-10-23
### Improvement
- Python 3.13 is now included in CI tests and 3.13 wheels are built for distribution.  Note that PyArrow is not yet
available for Python 3.13.

### Bug fixes
- ClickHouse errors are now detected and throw an exception even if the HTTP status code returned by ClickHouse is a 200.
This can happen when there is a long-running query (such as a large `INSERT INTO ... SELECT FROM ...`) and `send_progress_in_http_headers`
is enabled to keep the HTTP connection open.
- Pandas NA (which is equivalent to Float NaN for Float values) is now inserted as NULL into Nullable(Float*) columns.  Closes
https://github.com/ClickHouse/clickhouse-connect/issues/412

## 0.8.3, 2024-10-07
### Improvement
- Add an optional `executor_threads` argument to the `get_async_client` method.  This controls the number of concurrent
threads that each AsyncClient has available for queries.  Defaults to "number of CPU cores plus four".  Closes
https://github.com/ClickHouse/clickhouse-connect/issues/407

## 0.8.2, 2024-10-04
### Bug Fix
- Ensure lz4 compression does not exit on an empty block.  May fix https://github.com/ClickHouse/clickhouse-connect/issues/403.

### Improvement
- Compress Arrow inserts (using pyarrow compression) if compression is set to `lz4` or `zstd`.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/267.

## 0.8.1, 2024-09-29
### Bug Fix
- Fixed an edge case where the HTTP buffer could theoretically return empty blocks.  

## 0.8.0, 2024-09-26
### Experimental Feature - "New" JSON/Dynamic/Variant DataTypes
#### Usage Notes
- JSON data can be inserted as either a Python dictionary or a JSON string containing a JSON object `{}`.  Other
forms of JSON data are not supported
- Valid formats for the JSON type are 'native', which returns a Python dictionary, or 'string', which returns a JSON string
- Any value can be inserted into a Variant column, and ClickHouse will try to correctly determine the correct Variant
Type for the value, based on its String representation.
- More complete documentation for the new types will be provided in the future.

#### Known limitations:
- Each of these types must be enabled in the ClickHouse settings before using.  The "new" JSON type is available started
with the 24.8 release
- Returned JSON objects will only return the `max_dynamic_paths` number of elements (which defaults to 1024).  This
will be fixed in a future release.
- Inserts into `Dynamic` columns will always be the String representation of the Python value.  This will be fixed
in a future release.
- The implementation for the new types has not been optimized in C code, so performance may be somewhat slower than for
simpler, established data types.

This is the first time that a new `clickhouse_connect` features has been labeled "experimental", but these new
datatypes are complex and still experimental in ClickHouse server.  Current test coverage for these types is also
quite limited.  Please don't hesitate to report issues with the new types.

### Bug Fixes
- When operating ClickHouse Server in `strict` TLS mode, HTTPS connections [require](https://github.com/ClickHouse/poco/blob/master/NetSSL_OpenSSL/include/Poco/Net/Context.h#L84-L89) a client certificate even if that
certificate is not used for authentication.  A new client parameter `tls_mode='strict'` can be used in this situation where
username/password authentication is being used with client certificates.  Other valid values for the new `tls_mode` setting
are `'proxy'` when TLS termination occurs at a proxy, and `'mutual'` to specify mutual TLS authentication is used by
the ClickHouse server.  If `tls_mode` is not set, and a client certificate and key are provided, `mutual` is assumed.
- The server timezone was not being used for parameter binding if parameters were sent as a list instead of a dictionary.
This should fully fix the reopened https://github.com/ClickHouse/clickhouse-connect/issues/377.
- String port numbers (such as from environmental variables) are now correctly interpreted to determine the correct interface/protocol.
Fixes https://github.com/ClickHouse/clickhouse-connect/issues/395
- Insert commands with a `SELECT FROM ... LIMIT 0` will no longer raise an exception.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/389.

### Improvements
- Some low level errors for problems with Native format inserts and queries now include the relevant column name in the
error message.  Thanks to [Angus Holder](https://github.com/angusholder) for the PR!
- There is a new intermediate buffer for HTTP streaming/chunked queries.  The buffer will store raw data from the HTTP request
until it is actually requested in a stream.  This allows some lag between reading the data from ClickHouse and processing
the same data.  Previously, if processing the data stream fell 30 seconds behind the ClickHouse HTTP writes to the stream,
the ClickHouse server would close the connection, aborting the query and stream processing.  This will now be mitigated by
storing the data stream in the new intermediate buffer.  By default, this buffer is set to 10 megabytes, but for slow
processing of large queries where memory is not an issue, the buffer size can be increasing using the new `common` setting
`http_buffer_size`.  This is a fix in some cases of https://github.com/ClickHouse/clickhouse-connect/issues/399, but note that
slow processing of large queries will still cause connection and processing failures if the data cannot be buffered.
- It is now possible to correctly bind `DateTime64` type parameters when calling Client `query` methods through one of two approaches:
  - Wrap the Python `datetime.datetime` value in the new DT64Param class, e.g.
  ```python
    query = 'SELECT {p1:DateTime64(3)}'  # Server side binding with dictionary
    parameters={'p1': DT64Param(dt_value)}
  
    query = 'SELECT %s as string, toDateTime64(%s,6) as dateTime' # Client side binding with list 
    parameters=['a string', DT64Param(datetime.now())]
  ```
  - If using a dictionary of parameter values, append the string `_64` to the parameter name
  ```python
    query = 'SELECT {p1:DateTime64(3)}, {a1:Array(DateTime(3))}'  # Server side binding with dictionary
  
    parameters={'p1_64': dt_value, 'a1_64': [dt_value1, dt_value2]}
  ```
  This closes https://github.com/ClickHouse/clickhouse-connect/issues/396, see also the similar issue https://github.com/ClickHouse/clickhouse-connect/issues/212


## 0.7.19, 2024-08-23
### Bug Fix
- Insertion of large strings was triggering an exception. This has been fixed.

## 0.7.18, 2024-07-30
### Bug Fix
- In some cases retrieving the os_user as part of the `client data` in the HTTP User-Agent header could throw an exception.  This
has been fixed (os_user will not be sent in those cases).  Closes https://github.com/ClickHouse/clickhouse-connect/issues/380.

## 0.7.17, 2024-07-24
### Bug Fix
- The client server_tz was not being correctly set if the server timezone was not UTC.  This should close https://github.com/ClickHouse/clickhouse-connect/issues/377

### Improvement
- The os user can now be sent as part of the User-Agent HTTP header.  To disable this functionality for privacy reasons,
set the new common/global setting `send_os_user` to False.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/371.

## 0.7.16, 2024-07-08
### Improvement
- Added the `AsyncClient` wrapper which is intended for `asyncio` environment usage. `AsyncClient` has the same methods 
with the same parameters as the standard `Client`, but they are coroutines when applicable. Internally, these methods 
from the `Client` that perform I/O operations are wrapped in a 
[run_in_executor](https://docs.python.org/3/library/asyncio-eventloop.html#asyncio.loop.run_in_executor) call. 
See also the updated [run_async example](./examples/run_async.py).

## 0.7.15, 2024-07-01
### Bug Fix
- If the ClickHouse server was behind an https proxy that required mutual TLS authentication, the client would incorrectly
attempt to use ClickHouse mutual TLS instead and authentication would fail.  It should now be possible to authenticate
correctly in this situation by settings the `verify` parameter to `proxy`.  This should close https://github.com/ClickHouse/clickhouse-connect/issues/370

## 0.7.14, 2024-06-24
### Bug Fix
- Fix insert of UUID strings including dashes.  Closes #368

## 0.7.13, 2024-06-24
### Bug Fixes
- Set required minimum version for optional tzlocal dependency.  Thanks to [drew-talon](https://github.com/drew-talon) for
reporting the issue and submitting the fix.  Closes #360.
- Extended the effect of the `show_clickhouse_errors` client setting to exclude showing hostname and port for errors
when that setting is False.  Thanks to [Andy](https://github.com/andy1xx8) for the PR!

### Improvement
- Add the ability to bind arbitrary, "heredoc" data (including binary data) into the query, as described
[here](https://clickhouse.com/docs/en/sql-reference/syntax#heredoc).  To use this functionality, use a single heredoc
tag, such as `$my_tag$`, in the query, and add that tag and the associated data into the query method `parameters` argument.
For some examples, see the `test_embedded_binary` test in [test_client.py](https://github.com/ClickHouse/clickhouse-connect/blob/main/tests/integration_tests/test_client.py).
Closes #363.

## 0.7.12, 2024-06-04
### Bug Fix
- When using `query_df` with a FixedString column with a read format of 'string' (and the default `query_df` setting
`use_extended_dtypes=True`), the resulting column in the dataframe will now be correctly set to the (extended) String dtype.
Fixes https://github.com/ClickHouse/clickhouse-connect/issues/356

## 0.7.11, 2024-05-26
### Improvement
- Python or Pandas float value to ClickHouse Decimal now correctly rounds Float values for more accurate conversions.  Thanks
to [Frederik Eychenié](https://github.com/feychenie) for the investigation and PR!

## 0.7.10, 2024-05-22
### Bug Fix
- Clean up pandas series concatenation issue

## 0.7.9, 2024-05-21
### Bug Fixes 
- query_df would raise a deprecation warning with recent Pandas version if there were empty blocks.  This should be fixed.
https://github.com/ClickHouse/clickhouse-connect/issues/349
- avoid a warning in timezone handling using the tzlocal library.  Thanks to [Tanner](https://github.com/tstenson) for the
fix

### Improvement
- The new client keyword argument `show_clickhouse_errors` controls whether the full ClickHouse error (including possibly
sensitive information) is displayed when there is an error in ClickHouse processing.  It defaults to True.  If False,
the simple string 'The ClickHouse server returned an error.' will be displayed.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/344.
- Updated to Cython 3.0.10

### Improvement

## 0.7.8, 2024-04-14
### Breaking Change
- The default behavior of applying the client timezone if the GMT offset of the client matched the GMT offset
of the server for the current time has been changed.  The new default is to **always** apply the server timezone
unless the optional `apply_server_timezone` `get_client` parameter is explicitly set to `False`.  The previous behavior
could cause confusing results where datetime values would be rendered in a Daylight Savings Time/Summer Time zone when
DST was not active, and vice versa.

## 0.7.7, 2024-04-03
### Bug Fix
- Fixed client side binding for complex types containing floats or integers that was broken in version 0.7.5.
Closes https://github.com/ClickHouse/clickhouse-connect/issues/335.
### Improvement
- Added a `raw_stream` method to the Client the returns an io.Base.  Use this instead of the `raw_query` method
with the (now removed) optional `stream` keyword boolean.  Thanks to [Martijn Thé](https://github.com/martijnthe) for
the PR that highlighted the somewhat messy public API.

## 0.7.6, 2024-04-01
### Bug Fix
- Fixed issue with SQLAlchemy Point type.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/332.

## 0.7.5, 2024-03-28
### Bug Fixes
- Fixed client side binding for Python format strings using `%d` (int) and `%f` (float) format patterns.  Closes
https://github.com/ClickHouse/clickhouse-connect/issues/327
- Allows empty `data` argument in the initializer of `ExternalFile` / `ExternalData` objects. Thanks to
  [martijnthe](https://github.com/martijnthe) for the PR!

## 0.7.4, 2024-03-24
### Improvement
- Added the new client method `query_arrow_stream` for streaming PyArrow queries from ClickHouse.  Big thanks to
[NotSimone](https://github.com/NotSimone) for the feature and tests!  Closes https://github.com/ClickHouse/clickhouse-connect/issues/155.

## 0.7.3, 2024-03-14
### Improvement
- Add summary field to Cursor object to retrieve the result of 'X-Clickhouse-Summary' header.  Thanks to 
[elchyn-cheliabiyeu](https://github.com/elchyn-cheliabiyeu) for the PR!

## 0.7.2, 2024-03-07
### Bug Fixes
- Inserts into columns with multibyte UTF-8 names were broken.  This has been fixed.  https://github.com/ClickHouse/clickhouse-connect/issues/312
- If the result of applying the precedence of timezones to a column results in an explicit UTC timezone, the datetime object returned
should now be timezone naive.  This should make the behavior consistent with the [documentation](https://clickhouse.com/docs/en/integrations/python#time-zones).
Closes https://github.com/ClickHouse/clickhouse-connect/issues/308 (except for a documentation update)
- Extraneous semicolons are automatically removed from the end of queries.  Addresses the most basic behavior in https://github.com/ClickHouse/clickhouse-connect/issues/310.

### Performance Improvement
- Pandas DataFrame returned from the client `query_df` method should be constructed somewhat faster in cases where the data returned in ClickHouse
is in many small blocks.  Note that performance gains in this use case are somewhat limited because of the memory and copying cost of
building a large DataFrame from many smaller ClickHouse Native block structures, so such performance problems should normally be addressed at the
query or ClickHouse data storage level (by for example, reducing the number of partitions and/or shards referenced by the query).  This may partially
address https://github.com/ClickHouse/clickhouse-connect/issues/307.

## 0.7.1, 2024-02-28
### Bug Fixes
- Changed type hint of the `query` parameter in Client `query*` methods to `Optional[str]` to work correctly with type analyzers.
This also highlights that using a query_context instead of a query in these methods is supported (and preferred for repeated queries).
Thanks to [Avery Fischer](https://github.com/biggerfisch) for the PR!
- Fixed sending a full table name to the `insert_file` tools function.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/305

## 0.7.0, 2024-01-22
### Breaking Change
- Python 3.7 builds are no longer part of the wheels deployed to PyPI

### Bug Fix
- Due to a change in default ClickHouse settings, inserts with "named" Tuple types no longer worked with ClickHouse
version 24.1 and later.  This has been fixed.

### Improvements
- Some types of security and other proxies require additional query parameters on any call to ClickHouse server behind
such a proxy.  Because the HTTPClient makes certain initialization queries to ClickHouse before any query parameters
are set, it was difficult or impossible to create a Client successfully.  You can now modify the HTTPClient class level
properties `params` and `valid_transport_settings` before calling `get_client` so that such "special" query parameters will be
included even on initialization queries.  Thanks to [Aleksey Astafiev](https://github.com/aastafiev) for highlighting
the problem and contributing a PR.
- In some cases the user make want to disable urllib3 timeout settings `connect_timeout` and `send_receive_timeout` by
setting them to none.  The same PR from Aleksey Astafiev now allows setting to values to `None`
- Update to Cython 3.0.8


## 0.6.23, 2023-12-15
### Bug Fix
- Add missing Nothing SQLAlchemy datatype, which fixes some edge case Superset queries.
Thanks to [elchyn-cheliabiyeu](https://github.com/elchyn-cheliabiyeu) for the PR!

### Improvement
- Avoid concatenation of empty dataframes during `query_df` due to Pandas future warning.  Thanks to [Dylan Modesitt](https://github.com/DylanModesitt)
for the PR!

## 0.6.22, 2023-12-01
### Improvements
- Fix typo in log message for bad inserts.  Thanks to [Stas](https://github.com/reijnnn) for the fix.
- Allow non ClickHouse Cloud tests to run on community Pull Requests
- Update to Cython 3.0.6

### Bug Fix
- `ATTACH` queries were not be correctly processed as "commands".  Thanks to [Aleksei Palshin](https://github.com/alekseipalshin)
for the PR!


## 0.6.21, 2023-11-23
### Improvements
- Added support for Point type.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/151.  Thanks to
[Dhruvit Maniya](https://github.com/Dhruvit96) for the PR!
- Upgraded to Cython 3.0.5
- Change exception handling in C API to stop spamming stderr

## 0.6.20, 2023-11-09
### Bug Fix
- Fixed an issue where client side binding of datetimes with timezones would produce the incorrect time string if
timezones differed between the client and ClickHouse server.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/268

## 0.6.19, 2023-11-07
### Bug Fixes
- In some circumstances it was possible to insert a `None` value into a non-Nullable String column.  As this could mask
invalid input data, any attempt to insert None into a non-Nullable String or LowCardinality(String) will now throw
a DataError
- Reading a named Tuple column where the Tuple element names contained spaces would fail. In particular this would
cause expected failures reading the experimental JSON column type with spaces in the keys.  This has been fixed.  Closes
https://github.com/ClickHouse/clickhouse-connect/issues/265.  Note that handling spaces in column types is tricky and
fragile in several respects, so the best approach remains to use simple column names without spaces.

## 0.6.18, 2023-10-25
### Bug Fixes
- Reduce the estimated insert block size from 16-32MB to 1-2MB for large inserts.  The large data transfers could cause
"write timeout" errors in the Python code or "empty query" responses from ClickHouse over HTTPS connections.
Should fix https://github.com/ClickHouse/clickhouse-connect/issues/258
- Ensure that the internal client _progress_interval is positive even if a very small `send_receive_timeout` value is specified.
Closes https://github.com/ClickHouse/clickhouse-connect/issues/259.  Note that a very short `send_receive_timeout` is not recommended.

## 0.6.17, 2023-10-21
### Bug Fix
- Fix "negative" Date32 (before 1970-01-01) values for numpy and Pandas queries.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/254

## 0.6.16, 2023-10-18
### Bug Fix
- Remove bad private import to fix C Linkage.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/252

## 0.6.15, 2023-10-16
### Improvement
- Added Python 3.12 wheels and CI tests.  Note that PyArrow is not yet available for 3.12, but should be soon.  See https://github.com/apache/arrow/issues/37880
- The main `clickhouse-connect.get_client` method now displays type hints and ignores non-keyword arguments.  Thanks to
[Avery Fischer](https://github.com/biggerfisch) for the usability improvement!
- Log messages regarding C optimization availability and JSON library selection have been change from INFO to DEBUG.  Closes
https://github.com/ClickHouse/clickhouse-connect/issues/249

## 0.6.14, 2023-09-22
### Bug Fixes
- Fixed insert error when inserting a zero length string into a FixedString column.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/244
- Removed unnecessary validate_entrypoints import from top level package __init__ that was breaking Python 3.7.  Note that Python 3.7 is EOL
and will no longer be supported as of January 1, 2024.

## 0.6.13, 2023-09-20
### Bug Fix
- Fixed an issue with the automatic retry of "connection reset errors".  This should prevent exceptions when the
ClickHouse server closes a Keep Alive connection while a new request is in flight.

### Improvement
- Improved support for typing tools by adding a `py.typed` file.  Thanks to [Avery Fischer](https://github.com/biggerfisch)
for the contribution.

## 0.6.12, 2023-08-30
### Bug Fix
- Nested empty Maps would return an IndexError when queried.  https://github.com/ClickHouse/clickhouse-connect/issues/239.  Thanks
to [Ashton Hudson](https://github.com/CaptainCuddleCube) for the report and the fix

## 0.6.11, 2023-08-30
### Bug fixes
- Inserts using Pandas 2.1 would fail due to a removed method in the Pandas library.  There is now a workaround/fix for
this.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/234
- Inserts into a FixedString column that were not the expected size could cause corrupt insert blocks and mysterious errors
from the ClickHouse server.  Validation has been added so that more meaningful error messages are generated if a fixed string
value is an invalid size.  A reminder that strings which are "too short" for a FixedString column will be padded with 0 bytes, while
strings that are "too long" will generate an exception during the insert.

## 0.6.10, 2023-08-27
### Improvement
- Add support and tests for the `Object(Nullable('json'))` type, which is sometimes detected by schema inference.

## 0.6.9, 2023-08-21
### Improvements
- Logging and exception handling for failed insert transformations has been reworked.  If an exception is thrown when attempting to
convert Python, Pandas, or Numpy data into ClickHouse Native format, the column name and type will be logged, as well as a
stack trace of actual exception (note this may be in the C/Cython code, so the exception data may still be difficult to interpret).
This partially addresses https://github.com/ClickHouse/clickhouse-connect/issues/229.  Unfortunately determining data errors on a row level in
addition to the column level is not practical in most cases without seriously impacting performance.
- Version information has been moved from a top level `VERSION` to a Python `__version__` file in the package.  This removes the Python 3.7 dependency
on importlib_metadata.
- Cython `.pyx`, and `.pxd` files are now included in the PyPI source distribution to improve compatibility with 3rd party build tools.

## 0.6.8, 2023-07-18
### Bug Fix
- Fixed client `raw_insert` method when a compression method specified.  https://github.com/ClickHouse/clickhouse-connect/issues/223

### Improvement
- Add compression parameter to the clickhouse `tools.insert_file` method.  '.gz' and '.gzip' extensions are automatically
recognized.  

## 0.6.7, 2023-07-18
### Bug Fixes
- Fixed an issue for older versions of ClickHouse where the server would send an initial block of 0 rows for larger queries.
This would break some queries with LowCardinality columns.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/221 
- Fixed the`compression` alias for the `compress` client setting in SQLAlchemy/Superset DSN urls.

### Improvements
- Upgraded to Cython 3.0.0 final release!
- Reversed the internal variable names of keys and indexes for low cardinality columns to be consistent with the ClickHouse server nomenclature.

## 0.6.6, 2023-07-07
### Bug Fix
- Inserting into an Enum column from a Pandas DataFrame with integer values only inserted 0 values.  This is fixed.
https://github.com/ClickHouse/clickhouse-connect/issues/219

## 0.6.5, 2023-07-06
### Bug Fixes
- The Client min_version method now ignores unrecognized "text" elements.  This could cause issues for unofficial
ClickHouse releases. Thanks to [Diego Nieto](https://github.com/lesandie) for the fix!
- In most cases insert query is now sent as part of the POST body instead of as a query parameter.  This fixes
https://github.com/ClickHouse/clickhouse-connect/issues/213.  Note that this does not happen for direct file inserts
using the `driver.tools` module, since these rely on an unmodified buffered input stream to efficiently upload files.
In that case the actual insert query will still be passed as a query parameter.
- All datetime objects returned from a query will now be timezone aware.  This fixes https://github.com/ClickHouse/clickhouse-connect/issues/210.
There remains one exception to this -- if the calculated timezone and the local timezone are both UTC, then naive timezones
will be used to improve performance in such "all UTC" environments.
- Inserting Python dictionaries into a ClickHouse "named" Tuple column now works correctly.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/215.
Note that using dictionaries for inserts will be noticeably slower than inserting the equivalent Python tuple value
(with elements in the correct order)

### Improvements
- Client error messages used to be cut off at 240 characters to avoid creating huge log files.  This value is now
configurable using the `common.max_error_size` setting.  Use `0` for this setting to get the full ClickHouse
error message.  In addition, the default has been changed to `1024` to capture more SQL errors without needing to
modify the global setting value.  Thanks to [Ramlah Aziz](https://github.com/RamlahAziz) for the update!
- All Client insert methods now return a simple QuerySummary object, which includes properties `written_rows`,
`written_bytes`, and `query_id` calculated from ClickHouse HTTP response headers.  A QuerySummary object is also
returned from the Client `command` method if the command does not return other data. Closes https://github.com/ClickHouse/clickhouse-connect/issues/216
- Version determination no longer indirectly depends on the setuptools `pkg_resources` package.  This also
avoids some indirect dependency problems.  Thanks to [cwegener](https://github.com/cwegener) for the PR!

## 0.6.4, 2023-06-22
### Bug Fixes
- Quote database name when retrieving tables via SQLAlchemy.  Fixes the Superset issue https://github.com/apache/superset/issues/24372
for recent versions of Superset using clickhouse-connect
- Don't rely on the ClickHouse currentDatabase() function to set an explicit database parameter.  This should not change functionality
when no database is specified in Client creation since ClickHouse will use the user's default database in that situation regardless.
Fixes https://github.com/ClickHouse/clickhouse-connect/issues/207

## 0.6.3, 2023-06-16
### Bug Fix
- Inserts into decimal columns first convert the source value to a Python Decimal to work around floating point
rounding issues.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/203
- DateTime64 values were broken for dates before 01-01-1970.  This is fixed.  https://github.com/ClickHouse/clickhouse-connect/issues/204

## 0.6.2, 2023-06-10
### Improvements
- Cython version upgraded to 3.0.0b3
- Inserts for string columns are now C optimized (approximately 2x faster)

### Bug Fix
- Very long running queries could break because ClickHouse returned too many progress headers.  Thanks to
[Ivan](https://github.com/istrebitel-1) for the fix

## 0.6.1, 2023-06-06
### Improvements
Minor documentation clean up regarding Superset compatibility

## 0.6.0, 2023-06-05
### Bug Fixes
- Use uuid4 instead of uuid1 for generating client level session_ids, as well as use a new urllib3 PoolManager
when multiprocessing mode is detected.  This should fix https://github.com/ClickHouse/clickhouse-connect/issues/194.
Thanks to [Guillaume Matheron](https://github.com/guillaumematheron) for filing the issue and digging into details.
The underlying problem is that the Python uuid1() is not guaranteed to be unique in a `forked` multiprocessing environment.
- Change log warning to debug message if numpy is not available for C bindings.  This check is harmless if numpy
is not installed and should not have produced a warning.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/195

### Improvements
- Cython version upgraded to 3.0.0b2
- The block size (number of rows) for chunked/streaming inserts is now dynamically determined based on sample of
the insert data.  This allows more efficient streaming of large inserts and significantly improves insert performance
in some circumstances.
- Pivoting row based data to native columns for inserts has been optimized in C.  This improves insert performance
for large inserts of row oriented data.

## 0.5.25, 2023-05-23
### Bug Fix
- The client will now validate that the `client_protocol_version` query parameter is actually received and used by the ClickHouse
server before assuming that data returned confirms to the expected protocol version.  This fixes an incompatibility with the
current versions of CHProxy (and possibly other proxies that restrict the query parameters passed to the ClickHouse Server).
Note that other features that require the use of query parameters (such as server side bound query parameters) may also fail
because of this behavior in CHProxy.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/191

## 0.5.24, 2023-05-11
### Bug Fixes
- The client `command` method now accepts ClickHouse "external data."  Closes https://github.com/ClickHouse/clickhouse-connect/issues/186
- Arrays of Python date and datetime objects are now correctly formatted when use as server side parameters.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/188
- Fixed inserts of SimpleAggregateFunction columns with a LowCardinality type parameter.  https://github.com/ClickHouse/clickhouse-connect/issues/187

## 0.5.23, 2023-05-03
### Bug Fixes
- SQLAlchemy table reflection threw an exception for `SimpleAggregateFunction` columns.  This has been fixed.
https://github.com/ClickHouse/clickhouse-connect/issues/180
- The client no longer logs an invalid warning for query types that did not return a timezone header.
https://github.com/ClickHouse/clickhouse-connect/issues/181
- Querying `SimpleAggregateFunction` columns with a LowCardinality type parameter was broken.  This has been fixed.
https://github.com/ClickHouse/clickhouse-connect/issues/182
- The `query_arrow` method now correctly accepts the external_data parameter.  https://github.com/ClickHouse/clickhouse-connect/issues/183
- The `query_arrow` method has been fixed for read only queries/settings.  https://github.com/ClickHouse/clickhouse-connect/issues/184

### New Feature
- A common setting `max_connection_age` has been added, which will ensure that HTTP connections are not reused forever (this
can help with certain load balancing issues.  It defaults to 10 minutes

## 0.5.22, 2023-04-27
### Bug Fix
- There was a critical issue when using zstd compression (the default) with urllib3 version 2.0+.  This has been fixed.

## 0.5.21, 2023-04-26
### Bug Fix
- Logging "Unexpected Http Driver Exception" only as WARNING instead of ERROR. Use the raised OperationalError if you depend on this.  Thanks to
[Alexandro Sandre](https://github.com/alexandrosandre) for the fix.
- The `wait_end_of_query` setting is no longer automatically sent with inserts.  This caused unnecessary buffering on the ClickHouse server file system, especially
in the case of many small inserts.  It can still be added using the `settings` dictionary of the client `*insert` methods if needed for some reason.
- The query setting `use_na_values` has been renamed to `use_extended_dtypes` and now applies to all extended/special Pandas dtypes (except the Pandas Timestamp type).
Set this to `False` to limit  the dtypes returned in Pandas dataframes to the "basic" numpy types.  (Note that this will force the use of numpy object arrays
for most "nullable types")  This should allow creating "basic" dataframes for greater compatibility. Closes https://github.com/ClickHouse/clickhouse-connect/issues/172.  

## 0.5.20, 2023-04-06
### Bug Fixes
- Fix Pandas dataframe inserts where the Dataframe index does not match the data values (after, for example, creating a new DataFrame from
a subset of the original.)   https://github.com/ClickHouse/clickhouse-connect/issues/167  Thanks to [Georgi Peev](https://github.com/georgipeev) for
the report and suggested fix, and his continued stress testing of Pandas functionality.
- Compression and other control settings were not properly sent with the request if the corresponding setting was not enabled on the server.
Many thanks to [Alexander Khmelevskiy](https://github.com/khmelevskiy) for the extended investigation and subsequent fix.  https://github.com/ClickHouse/clickhouse-connect/issues/157


## 0.5.19, 2023-04-05
### Bug Fixes
- Fix quoting and escaping of array literals in server parameters.  See [#159](https://github.com/ClickHouse/clickhouse-connect/issues/159).  Big thanks to
[Joachim Jablon](https://github.com/ewjoachim) for the report and the fix.
- Pandas and numpy Date values were incorrect for values after 2050.  This has been fixed.  https://github.com/ClickHouse/clickhouse-connect/issues/164
- Fixed server side parameter binding of the NULL value for Nullable types
- Added support for `no_proxy`/`NO_PROXY` environment variable.  Also added support for lower case `http_proxy` and `https_proxy` variables.  Note that
lower case versions have precedence over upper case versions.  Fixes https://github.com/ClickHouse/clickhouse-connect/issues/163

## 0.5.18, 2023-03-30
### Performance Improvement
- The server timezone will not be applied (and Python datetime types will be timezone naive) if the client and server timezones match
and the `get_client` apply_server_timezone parameter is True (the default).  This improves performance where client and server
have the same (non-UTC) timezone.  To override this behavior and always apply a server timezone to the result, use `apply_server_timezone='always'`.
This should fix https://github.com/ClickHouse/clickhouse-connect/issues/157


## 0.5.17, 2023-03-26
### Timezone Improvements
- The client `query_df` and `query_df_stream` methods now accept `query_tz` and `column_tzs` parameters like other
`query*` methods.
- A new boolean parameter `apply_server_timezone` has been added to the main `get_client` method.  Setting this
parameter to `True` (the default) will apply the server timezone (if not UTC) to values returned by the client `query*`
methods.  The previous behavior would always return timezone naive, UTC based Python and Pandas `datetime` objects for
ClickHouse DateTime and DateTime64 columns without a defined timezone.  To revert to the previous behavior, set the
`apply_server_timezone` parameter to `False`.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/152
- The timezone logic applied to query results has been simplified and now uses the following order of precedence:
  - Use the column timezone for the column if it is specified using the `column_tzs` parameter
  - Use the column timezone for the column if specified in the ClickHouse column definition (only works for ClickHouse versions 23.2 and later)
  - Use the query timezone for the query if it is set using the `query_tz` parameter
  - Use the "response" timezone for the query as read from the `X-ClickHouse-Timezone` header if different from the server timezone.  This closes https://github.com/ClickHouse/clickhouse-connect/issues/138.
  - Use the ClickHouse server timezone (if the client parameter `apply_server_timezone` is `True`)
- Note if the detected timezone according to the above precedence is UTC, `clickhouse-connect` will always return a naive datetime object with no timezone information

### New Feature
- ClickHouse external data is now support for all client `query` methods.  To send external data, construct a `driver.external.ExternalData` object and
send it as the `external_data` parameter in the appropriate query method.  See the [ClickHouse documentation](https://clickhouse.com/docs/en/engines/table-engines/special/external-data)
for additional details.  There are also examples in the [test file ](https://github.com/ClickHouse/clickhouse-connect/blob/main/tests/integration_tests/test_external_data.py).
Closes https://github.com/ClickHouse/clickhouse-connect/issues/98


## 0.5.16, 2023-03-15
### Bug Fix
- Creating a client would fail if for some reason the user did not have access to the `system.settings` table.  Thanks
to [Filipp Balakin](https://github.com/Barsoomx) for the fix.

### Improvements
- String columns now accept values of bytes-like objects (bytes/bytearray/etc.) for inserts (as with other inserts, all
values for the inserted column should be the same types, either a bytes-like object or `str`).  A corresponding `bytes`
read format has been enabled for String columns as well.  Thanks to [Tim Nooran](https://github.com/TimNooren) for opening
the issue and providing unit tests.  https://github.com/ClickHouse/clickhouse-connect/issues/148
- Cython version upgraded to 3.0.0b1


## 0.5.15, 2023-03-10
### Bug Fix
- Remove unnecessary addition of the client database to the table name for inserts. Fixes
https://github.com/ClickHouse/clickhouse-connect/issues/145

### Improvement
- The driver should now work for older versions of ClickHouse back to 19.16.  Note that older versions are not
officially tested or supported (like the main ClickHouse database, we officially support the last three monthly ClickHouse
releases and the last two LTS ClickHouse releases).  For versions prior to 19.17, you may want change the new `readonly`
`clickhouse_connect.common` setting to '1' to allow sending ClickHouse settings with individual queries (if the user has
write permissions).  Thanks to [Aleksey Astafiev](https://github.com/aastafiev) for this contribution and for
updating the tests to run with these legacy versions!


## 0.5.14, 2023-03-02
### Bug Fix
- Remove direct pandas import that caused an unrecoverable error when pandas was not installed.
https://github.com/ClickHouse/clickhouse-connect/issues/139


## 0.5.13, 2023-02-27

### Improvements
- By default, reading Pandas Dataframes with query_df and query_df_stream now sets a new QueryContext property
of `use_pandas_na` to `True`.  When `use_pandas_na` is True, clickhouse_connect will attempt to use Pandas "missing"
values, such as pandas.NaT and pandas.NA, for ClickHouse NULLs (in Nullable columns only), and use the associated
extended Pandas dtype.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/132
- There are new low level optimizations for reading some Nullable columns, and writing Pandas dataframes

### Bug Fixes
- Timezone information from ClickHouse DateTime columns with a timezone was lost.  There was a workaround implemented
for this issue in v0.5.8 that allowed assigned timezones to the query or columns on the client side.  ClickHouse now
support sending this timezone data with the column, but only in server versions 23.2 and later.  If such a version is
detected, clickhouse-connect will return timezone aware DateTime values without a workaround.  Fixes
https://github.com/ClickHouse/clickhouse-connect/issues/120
- For certain queries, an incorrect, non-zero "zero value" would be returned for queries where `use_none` was set
to `False`.  All NULL values are now properly converted.
- Timezone data was lost when a DateTime64 column with a timezone was converted to a Pandas DataFrame.  This has been
fixed.  https://github.com/ClickHouse/clickhouse-connect/issues/136
- send_progress headers were not being correctly requested, which could result in unexpected timeouts for long-running
queries.  This has been fixed.


## 0.5.12, 2023-02-16
### Improvement
- A new keyword parameter `server_host_name` is now recognized by the `clickhouse_connect.get_client` method.  This identifies
the "real" ClickHouse server hostname that should be used for HTTPS/TLS certificate validation, in cases where access to
the server is through an ssh tunnel or other proxy with a different hostname.  For examples of how to use the new parameter,
see the updated file https://github.com/ClickHouse/clickhouse-connect/blob/main/examples/ssh_tunnels.py.

### Bug fix
- The `database` element of a DSN was not recognized when present in the `dsn` parameter of `clickhouse_connect.get_client`.
This has been fixed.


## 0.5.11, 2023-02-15

### Bug Fix
- Referencing the QueryResult `named_results` property after other properties such as `row_count` would incorrectly
raise a StreamClosedError.  Thanks to [Stas](https://github.com/reijnnn) for the fix.

### Improvement
- A better error message is returned when trying to read a "non-standard" DateTime64 column function for a numpy array
or Pandas DataFrame.  "non-standard" means a DateTime64 precision not conforming to seconds, milliseconds, microseconds,
or nanoseconds (0, 3, 6, or 9 respectively).  These DateTime64 types are not supported for numpy or Pandas because there is
no corresponding standard numpy datetime64 type and conversion would be unacceptably slow (supported numpy types are 
`datetime64[s]`, `datetime64[ms]`, `datetime64[us]`, and `datetime64[ns]`).  A workaround is to cast the DateTime64 type
to a supported type, i.e. `SELECT toDateTime64(col_name, 3)` for a millisecond column.
- The base configuration required for a urllib PoolManager has been broken out into its own help method,
`clickhouse_connect.driver.http_util.get_pool_manager_options`.  This makes it simpler to configure a SOCKSProxyManager
as in the new example file https://github.com/ClickHouse/clickhouse-connect/blob/main/examples/ssh_tunnels.py


## 0.5.10, 2023-02-13

### Improvement
- Reading Nullable(String) columns has been optimized and should be approximately 2x faster.  (This does yet not include
LowCardinality(Nullable(String)) columns.)
- Extraction of ClickHouse error messages included in the HTTP Response has been improved

### Bug Fixes
- When reading native Python integer columns, the `use_none=False` query parameter would not be respected,
and ClickHouse NULLS would be returned as None instead of 0.  `use_none=False` should now work correctly for
Nullable(*Int*) columns
- Starting with release 0.5.0, HTTP Connection pools were not always cleanly closed on exit.  This has been fixed.


## 0.5.9, 2023-02-11

### Bug Fixes
- Large query results using `zstd` compression incorrectly buffered all incoming data at the start of the query,
consuming an excessive amount of memory. This has been fixed. https://github.com/ClickHouse/clickhouse-connect/issues/122
Big thanks to [Denny Crane](https://github.com/den-crane) for his detailed investigation of the problem.  Note that
this affected large queries using the default `compress=True` client setting, as ClickHouse would prefer `zstd` compression
in those cases.
- Fixed an issue where a small query_limit would break client initialization due to an incomplete read of the `system.settings`
table.  https://github.com/ClickHouse/clickhouse-connect/issues/123

### Improvement
- Stream error handling has been improved so exceptions thrown while consuming a stream should be correctly propagated.
This includes unexpected stream closures by the ClickHouse server.  Errors inserted into the HTTP response by ClickHouse
during a query should also be reported as part of a StreamFailureError

## 0.5.8, 2023-02-10

### Bug Fix
- Return empty dataframe instead of empty list when no records returned from `query_df` method  Fixes
https://github.com/ClickHouse/clickhouse-connect/issues/118

### Default parameter change
- The client `query_limit` now defaults to 0 (unlimited rows returned), since the previous default of 5000 was unintuitive
and led to confusion when limited results were returned.

### New Feature
- Allow client side control of datetime.datetime timezones for query results.  The client `query` methods for native
Python results now accept two new parameters: `query_tz` is the timezone to be assigned for any DateTime or DateTime64
objects in the results, while timezones can be set per column using the `column_tzs` dictionary of column names to
timezones.  See the [test file](https://github.com/ClickHouse/clickhouse-connect/blob/main/tests/integration_tests/test_timezones.py)
for simple examples.  This is a workaround for https://github.com/ClickHouse/clickhouse-connect/issues/120 and the
underlying ClickHouse issue https://github.com/ClickHouse/ClickHouse/issues/40397  Note that this issue only affects DateTime
columns, not DateTime64, although the query context parameters will override the returned DateTime64 timezone as well.

## 0.5.7, 2023-02-01

### Bug Fix
- Http proxies did not work after removing the requests library. https://github.com/ClickHouse/clickhouse-connect/issues/114.
This should be fixed.  Note that socks proxies are still not supported directly, but can be added by creating a correctly
configured urllib3 SOCKSProxyManager and using it as the `pool_mgr` argument to teh `clickhouse_connect.create_client` method.


## 0.5.6, 2023-02-01

### Bug Fix
- Dataframe inserts would incorrectly modify null-like elements of the inserted dataframe.  https://github.com/ClickHouse/clickhouse-connect/issues/112.
This should be fixed

## 0.5.5, 2023-02-01

### Bug Fix
- Queries of LowCardinality columns using pandas or numpy query methods would result in an exception.  https://github.com/ClickHouse/clickhouse-connect/issues/108
This has been fixed.


## 0.5.4, 2023-01-31

### New Features
* Several streaming query methods have been added to the core ClickHouse Connect client.  Each of these methods returns a StreamContext object, which must be used as a Python `with` Context to stream data (this ensures the underlying
streaming response is properly closed/consumed.)  For simple examples, see the basic [tests](https://github.com/ClickHouse/clickhouse-connect/blob/main/tests/integration_tests/test_streaming.py).
  * `query_column_block_stream` -- returns a generator of blocks in column oriented (Native) format.  Fastest method for retrieving data in native Python format
  * `query_row_block_stream` -- returns a generator of blocks in row oriented format.  Used for processing data in a "batch" of rows at time while limiting memory usage
  * `query_rows_stream` -- returns a convenience generator to process rows one at a time (data is still loaded in ClickHouse blocks to preserve memory)
  * `query_np_stream` -- returns a generator where each ClickHouse data block is transformed into a Numpy array
  * `query_df_stream` -- returns a generator where each ClickHouse data block is transformed into a Pandas Dataframe
* The `client_name` is now reported in a standardized way to ClickHouse (as the `http_user_agent`).  For better tracking of your
Python application, use the new `product_name` common setting or set `client_name` `get_client` parameter to identify your product
as `<your-product-name>/<product-version>`.

### Performance Improvements
* C/Cython optimizations for transforming ClickHouse data to Python types have been improved, and additional datatypes have been
optimized in Cython.  The performance increase over the previous 0.5.x version is approximately 10% for "normal" read queries.
* Transformation of Numpy arrays and Pandas Dataframes has been completely rewritten to avoid an intermediate conversion to
Python types.  As a result, querying in Numpy format, and especially Pandas format, has been **significantly** improved -- from 2x
for small datasets to 5x or more for very large Pandas DataFrames (even without streaming).  Queries including Numpy datetime64 or
Pandas Timestamp objects have particularly benefited from the new implementation.

### Bug Fixes
* The default `maxsize` for concurrent HTTP connections to a single host was accidentally dropped in the 0.5.x release.  It
has been restored to 8 for better performance when using multiple client objects.
* A single low level retry has been restored for HTTP connections on ConnectionReset or RemoteDisconnected exceptions.  This
should reduce connection errors related to ClickHouse closing expired KeepAlive connections.

### Internal Changes
* As noted above, streaming, contexts and exception handling have been tightened up to avoid leaving HTTP responses open
when querying streams.
* Previous versions used `threading.local()` variables to store context information during query processing.  The architecture
has been changed to pass the relevant Query or Insert Context to transformation methods instead of relying on thread local
variables.  This is significantly safer in an environment where multiple queries can conceivably be open at the same on the
same thread (for example, if using async functions).
* Per query formatting logic has moved from `ClickHouseType` to the `QueryContext`.
* `ClickHouseType` methods have been renamed to remove outdated references to `native` format (everything is native now)
* Upgraded Cython Build to 3.0.11alpha release

## 0.5.3, 2023-01-23

### Bug Fix
* Correctly return QueryResult object when created as a context using a `with` statement.  This fixes examples and
the preferred context syntax for processing query results.  Thanks to [John McCann Cunniff Jr](https://github.com/wabscale)

## 0.5.2, 2023-01-17

### Bug fix
* Fix issue where client database is set to None (this normally only happens when deleting the initial database)

## 0.5.1, 2023-01-16

### Bug fix
* Fix ping check in http client.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/96.

## 0.5.0, 2023-01-14

### WARNING -- Breaking Change -- Removing get_client Arbitrary Keyword Arguments
The clickhouse_connect `get_client` method (which proxies the driver.Client constructor) previously accepted arbitrary
keyword arguments that were interpreted as ClickHouse server settings sent with every request.  To be consistent with
other client methods, `get_client` now accepts an optional `settings` Dict[str, Any] argument that should be used instead
to set ClickHouse server settings.

### WARNING -- Breaking Change -- HttpClient argument http_adapter replaced with pool_mgr
The driver.HttpClient constructor previously accepted the optional keyword argument `http_adapter`, which could be used to
pass a custom `requests.adapter.HttpAdapter` to the client.  ClickHouse Connect no longer uses the `requests` library (see
Dependency Changes below).  Instead, the HttpClient constructor now accepts an optional `pool_mgr` keyword argument which
can be used to set a custom `urllib.poolmanager.PoolManager` for the client.  In most cases the default PoolManager is
all that is needed, but multiple PoolManagers may be required for advanced server/proxy applications with many client instances.

### Dependency Changes 
* ClickHouse Connect no longer requires the popular `requests` library.  The `requests` library is built on
[urllib3](https://pypi.org/project/urllib3/), but ClickHouse Connect was utilizing very little of the added functionality.
Requests also has very restricted access to the `urllib3` streaming API, which made adding additional compression methods
difficult.  Accordingly, the project now interfaces to `urllib3` directly.  This should not change the public API (except as
noted in the warning above), but the HttpClient internals have changed to use the lower level library.
* ClickHouse Connect now requires the [zstandard](https://pypi.org/project/zstandard/) and [lz4](https://pypi.org/project/lz4/)
binding libraries to support zstd and lz4 compression.  ClickHouse itself uses these compression algorithms extensively and
is optimized to work with them, so ClickHouse Connect now takes advantages of them when compression is desired.

### New Features
* The core client `query` method now supports streaming.  The returned `QueryResult` object has new streaming methods:
  * `stream_column_blocks` - returns a generator of smaller result sets matching the ClickHouse blocks returned by the native interface.
  * `stream_row_blocks` - returns a generator of smaller result sets matching the ClickHouse blocks returned by the native interface,
but "pivoted" to return data rows.
  * `stream_rows` - returns a generator that returns a row of data with each iteration.  
These methods should be used within a `with` context to ensure the stream is properly closed when done.  In addition, two new properties
`result_columns` and `result_rows` have been added to `QueryResult`.  Referencing either of these properties will consume the stream
and return the full dataset.  Note that these properties should be used instead of the ambiguous `result_set`, which returns
the data oriented based on the `column_oriented` boolean property.  With the addition of `result_rows` and `result_columns` the
`result_set` property and the `column_oriented` property are unnecessary and may be removed in a future release.
* More compression methods.  As noted above, ClickHouse Connect now supports `zstd` and `lz4` compression, as well as brotli (`br`),
if the brotli library is installed.  If the client `compress` method is set to `True` (the default), ClickHouse Connect will request compression
from the ClickHouse server in the order `lz4,zstd,br,gzip,deflate`, and will compress inserts to ClickHouse using `lz4`.  Otherwise,
the client `compress` argument can be set to any of `lz4`, `zstd`, `br`, or `gzip`, and the specific compression method will be
used for both queries and inserts.  While `gzip` is available, it doesn't perform as well as the other options and should normally not
be used.

### Performance Improvements
* More data conversions for query data have been ported to optimized C/Cython code.  Rough benchmarks suggest that this improves
query performance approximately 20% for standard data types.
* Using the new streaming API to process data in blocks significantly improves performance for large datasets (largely because Python has to
allocate significantly less memory and do much less internal data copying otherwise required to build and hold the full dataset).  For datasets
of a million rows or more, streaming can improve query performance 2x or more.

### Bug Fixes
* As mentioned, ClickHouse `gzip` performance is poor compared to `lz4` and `zstd`.  Using those compression methods by default
avoids the major performance degradation seen in https://github.com/ClickHouse/clickhouse-connect/issues/89.
* Passing SqlAlchemy query parameters to the driver.Client constructor was broken by changes in release 0.4.8.
https://github.com/ClickHouse/clickhouse-connect/issues/94. This has been fixed.

## 0.4.8, 2023-01-02
### New Features
* [Documentation](https://clickhouse.com/docs/en/integrations/language-clients/python/intro) has been expanded to cover recent updates.
* File upload support.  The new `driver.tools` module adds the function `insert_file` to simplify
directly inserting data files into a table.  See the [test file](https://github.com/ClickHouse/clickhouse-connect/blob/main/tests/integration_tests/test_tools.py) 
for examples.  This closes https://github.com/ClickHouse/clickhouse-connect/issues/41.
* Added support for server side [http query parameters](https://clickhouse.com/docs/en/interfaces/http/#cli-queries-with-parameters) 
For queries that contain bindings of the form `{<name>:<datatype>}`, the client will automatically convert the query* method
`parameters` dictionary to the appropriate http query parameters.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/49.
* The main `clickhouse_connect.get_client` command will now accept a standard Python `dsn` argument and extract host, port,
user, password, and settings (query parameters) from the dsn.  Note that values for other keyword parameters will take
precedence over values extracted from the dsn.
* The QueryResult object now contains convenience properties for the `first_item`, `first_row`, and `row_count` in the result.

## 0.4.7, 2022-12-05

### Bug Fixes
* JSON inserts with the ujson failed, this has been fixed.  https://github.com/ClickHouse/clickhouse-connect/issues/84

### New Features
* The JSON/Object datatype now supports writes using JSON strings as well as Python native types

## 0.4.6, 2022-11-29

### Bug Fixes
* Fixed a major settings issue with connecting to a readonly database (introduced in v0.4.4)
* Fix for broken database setup dialog with recent Superset versions using SQLAlchemy 1.4

## 0.4.5, 2022-11-24

### Bug Fixes
* Common settings were stored in an immutable named tuple and could not be changed.  This is fixed.
* Fixed issue where the query_arrow method would not use the client database

## 0.4.4, 2022-11-22

### Bug Fixes
* Ignore all "transport settings" when validating settings.  This should fix https://github.com/ClickHouse/clickhouse-connect/issues/80 
for older ClickHouse versions


## 0.4.3, 2022-11-22

### New Features
* The get_client method now accepts a http_adapter parameter to allow sharing a requests.HTTPAdapter (and its associated
connection pool) across multiple clients.
* The VERSION file is now included in every package installation.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/76

## 0.4.2, 2022-11-22

### New Features
* Global/common configuration options are now available in the `clickhouse_connect.common` module.  The available settings are:
  * `autogenerate_session_id`  [bool]  Whether to generate a UUID1 session id used for every client request.  Defaults to True. Disabling this can facilitate client sharing and load balancing in some use cases.
  * `dict_parameter_format` [str]  Options are 'json' and 'map'.  This controls whether parameterized queries convert a Python dictionary to JSON or ClickHouse Map syntax.  Default to `json` for insert into Object('json') columns.
  * `invalid_setting_action` [str]  Options are 'send' and 'drop'.  Client Connect normally validates and drops (with a warning any settings that aren't recognized by the Server or are readonly).
Changing this setting to 'send' will include such settings with the request anyway -- which will normally result in an error being returned.
* The `clickhouse_connect.get_client` method now accepts a `settings` dictionary argument for consistency with other client methods.

### Bug Fixes
* Fixed insert of Pandas Dataframes for Timestamp columns with timezones  https://github.com/ClickHouse/clickhouse-connect/issues/77
* Fixed exception when inserting a Pandas Dataframes with NaType values into ClickHouse Float column (see known issue)

### Known Issue
When inserting Pandas DataFrame values into a ClickHouse `Nullable(Float*)` column, a Float NaN value will be converted to a ClickHouse NULL.
This is a side effect of a Pandas issue where `df.replace` cannot distinguish between NaT and NaN values:  https://github.com/pandas-dev/pandas/issues/29024

## 0.4.1, 2022-11-14

### Bug Fixes
* Numpy array read and write compatibility has been refined and performance has been improved.  This fixes https://github.com/ClickHouse/clickhouse-connect/issues/69
* Pandas Timestamp objects are now correctly handled for all supported ClickHouse Date* types.  This fixes https://github.com/ClickHouse/clickhouse-connect/issues/68
* SQLAlchemy datatypes are now correctly mapped to the underlying ClickHouse type regardless of case.  This fixes an issue with migrating Superset datasets and queries from
clickhouse-sqlalchemy to clickhouse-connect.  Thanks to [Eugene Torap](https://github.com/EugeneTorap)


## 0.4.0, 2022-11-07

### New Features
* The settings, table information, and insert progress used for client inserts has been centralized in a new reusable InsertContext object.  Client insert methods can now accept such objects to simplify code and reduce overhead
* Query results can now be returned in a column oriented format.  This is useful to efficiently construct other objects (like Pandas dataframes) that use column storage internally
* The transformation of Pandas data to Python types now bypasses Numpy.  As a result compatibility for ClickHouse date, integer, and NULL types has been significantly improved

### Bug Fixes
* An insert using chunked transfer encode could fail in progress during serialization to ClickHouse native format.  This would "hang" the request after throwing the exception, leading to ClickHouse reporting
"concurrent session" errors.  This has been fixed.
* Pandas DataFrame inserts into tables with a "large" integer column would throw an exception.  This has been fixed.
* Pandas DataFrame inserts with NaT/NA/nan values would fail, even if inserted into Nullable column types.  This has been fixed.

### Known Issues
* Numpy inserts into large integer columns are not supported.  https://github.com/ClickHouse/clickhouse-connect/issues/69
* Insert of Pandas timestamps with nanosecond precision will lose the nanosecond value.  https://github.com/ClickHouse/clickhouse-connect/issues/68


## 0.3.8, 2022-11-03

### Bug Fixes
* Fix read compression typo


## 0.3.7, 2022-11-03

### New Features
* Insert performance and memory usage for large inserts has been significantly improved
  * Insert blocks now use chunked transfer encoding (by sending a generator instead of a bytearray to the requests POST method)
  * If the client is initialized with compress = True, gzip compression is now enabled for inserts
* Pandas DataFrame inserts have been optimized by keep the data in columnar format during the entire insert process

### Bug Fixes
* Fix inserts for date and datetime columns from Pandas dataframes.
* Fix serialization issues for Decimal128 and Decimal256 types



## 0.3.6, 2022-11-02

### Bug Fixes
* Update QueryContext.updated_copy method to preserve settings, parameters, etc.  https://github.com/ClickHouse/clickhouse-connect/issues/65


## 0.3.5, 2022-10-28

### New Features
* Build Python 3.11 Wheels


## 0.3.4, 2022-10-26

### Bug fixes
* Correctly handle insert into JSON/Object('json') column via SQLAlchemy
* Fix some incompatibilities with SQLAlchemy 1.4


## 0.3.3, 2022-10-21

### Bug fix
* Fix 'SHOW CREATE' issue.  https://github.com/ClickHouse/clickhouse-connect/issues/61


## 0.3.2, 2022-10-20

### Bug fix
* "Queries" that do not return data results (like DDL and SET queries) are now automatically treated as commands.  Closes https://github.com/ClickHouse/clickhouse-connect/issues/59

### New Features
* A UUID session_id is now generated by default if `session_id` is not specified in `clickhouse_connect.get_client`
* Test infrastructure has been simplified and test configuration has moved from pytest options to environment files

## 0.3.1, 2022-10-19

### Bug Fixes
* UInt64 types were incorrectly returned as signed Python ints even outside of Superset.  This has been fixed
* Superset Engine Spec will now format (U)Int256 and (U)Int128 types as strings to avoid throwing a conversion exception

## 0.3.0, 2022-10-15

### Breaking changes
* The row_binary option for ClickHouse serialization has been removed.  The performance is significantly lower than Native format and maintaining the option added complexity with no corresponding benefit

### Bug Fixes
* The Database Connection dialog was broken in the latest Superset development builds.  This has been fixed
* IPv6 Addresses fixed for default Superset configuration

## 0.2.10, 2022-09-28

### Bug Fixes
* Add single retry for HTTP RemoteDisconnected errors from the ClickHouse Server.  This prevents exception spam when requests (in particular inserts) are sent at approximately the same time as the ClickHouse server closes a keep alive connection.

## 0.2.9, 2022-09-24

### Bug Fixes
* Fix incorrect validation errors in the Superset connection dialog


## 0.2.8, 2022-09-21

### New Features
* This release updates the build process to include binary wheels for the majority of platforms, include MacOS M1 and Linux Aarch64.  This should also fix installation errors on lightweight platforms without build tools.
* Builds are now included for Python 3.11

### Known issues
* Docker images built on MacOS directly from source do not correctly build the C extensions for Linux.  However, installing the official wheels from PyPI should work correctly.

## 0.2.7, 2022-09-10

### New Features
* The HTTP client now raises an OperationalError instead of a DatabaseError when the HTTP status code is 429 (too many requests), 503 (service unavailable), or 504 (gateway timeout) to make it easier to determine if it is a retryable exception
* Add `query_retries` client parameter (default 2) for "retryable" HTTP queries.  Does not apply to "commands" like DDL or to inserts

## 0.2.6, 2022-09-08

### Bug Fixes
* Fixed an SQLAlchemy dialect issue with SQLAlchemy 1.4 that would cause problems in the most recent Superset version

## 0.2.5, 2022-08-30

### Bug Fixes
* Fixed an issue where DBAPI cursors returned an invalid description object for columns.  This would cause `'property' object has no attribute 'startswith'` errors for some SqlAlchemy and SuperSet queries.  
* Fixed an issue where datetime parameters would not be correctly rendered as ClickHouse compatible strings

### New Features
* The "parameters" object passed to client query methods can now be a sequence instead of a dictionary, for compatibility with query strings that contain simple format unnamed format directives, such as `'SELECT * FROM table WHERE value = %s'`

## 0.2.4, 2022-08-19

### Bug Fixes
* The wait_end_of_query parameter/setting was incorrectly being stripped.  This is fixed

## 0.2.3, 2022-08-14

### Bug Fixes
* Fix encoding insert of multibyte characters

### New Features
* Improve identifier handling/quoting for Clickhouse column, table, and database names
* Add client arrow_insert method to directly insert a PyArrow Table insert ClickHouse using Arrow format


## 0.2.2, 2022-08-06

### Bug Fixes
* Fix issue when query_limit set to 0


## 0.2.1, 2022-08-04

### Bug Fixes
* Fix SQL comment problems in DBAPI cursor

## 0.2.0, 2022-08-04

### New Features

* Support (experimental) JSON/Object datatype.  ClickHouse Connect will take advantage of the fast orjson library if available.  Note that inserts for JSON columns require ClickHouse server version 22.6.1 or later
* Standardize read format handling and allow specifying a return data format per column or per query.
* Added convenience min_version method to client to see if the server is at least the requested level
* Increase default HTTP timeout to 300 seconds to match ClickHouse server default

### Bug Fixes
* Fixed multiple issues with SQL comments that would cause some queries to fail
* Fixed problem with SQLAlchemy literal binds that would cause an error in Superset filters
* Fixed issue with parameterized queries
* Named Tuples were not supported and would result in throwing an exception.  This has been fixed.
* The client query_arrow function would return incomplete results if the query result exceeded the ClickHouse max_block_size.  This has been fixed.  As part of the fix query_arrow method returns a PyArrow Table object.  While this is a breaking change in the API it should be easy to work around.


## 0.1.6, 2022-07-06

### New Features

* Support Nested data types.

### Bug Fixes

* Fix issue with native reads of Nullable(LowCardinality) numeric and date types.
* Empty inserts will now just log a debug message instead of throwing an IndexError.
