---
name: issue-priority
description: >
  Decide the priority of a `ClickHouse/clickhouse-connect` issue: `Urgent`,
  `High`, `Medium`, or `Low`, for the org issue field **Priority**. Use this
  skill when the task is to "prioritize", "set the priority of", "rate", or
  "triage" an issue, or to explain why an issue has a given priority. It
  defines the reach tiers of the public API, the severity rows, the base-level
  matrix, the modifiers, and the confidence.
---

# Issue priority

This skill is the single source of truth for the **Priority** of
`ClickHouse/clickhouse-connect` issues. People and automated triage use the
same rules.

The value goes into the org issue field **Priority** (`Urgent`, `High`,
`Medium`, `Low`). The field is visible to org members only. An automated tool
sets the value once, never changes a value that is already set, and keeps the
level and its reason out of public comments.

## When to set no priority

Set no priority when one of these is true:

- A maintainer can close the issue with no further action: it is already fixed
  on `main`, a duplicate, works as intended, already supported, answered, or
  obsolete. This includes an issue about another package, for example
  `clickhouse-sqlalchemy` (`clickhouse+native://` URLs) or `clickhouse-driver`.
- Only a deprecated public API reaches the defect: a parameter or a setting
  that the docstring or the docs call deprecated. Examples: the `send_progress`
  argument of `get_client`, the common setting `readonly`, the `column_oriented`
  argument of the query methods, the `use_na_values` alias of
  `use_extended_dtypes`, and the module attribute
  `clickhouse_connect.datatypes.dynamic.json_serialization_format`. Fixes to
  deprecated code are not released.
- The issue is a question, or it is about CI, the release process, or a
  discussion.

## Vulnerabilities that are not public yet

A security issue must not stay public with a description of how to reproduce
it. This section applies when a reproduction or code inspection confirms a
vulnerability that is not public yet, as the classification skill of this
repository defines it
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md), "A
vulnerability that is not public yet"). It applies to every package of this
repository, also to `clickhouse-connect-core`.

- Report it in a private GitHub vulnerability report for this repository
  (**Security** -> **Report a vulnerability**), never in a public issue,
  comment, or pull request. If a public issue reports it, copy the title, the
  text, and the comments of the issue into the report first.
- Set no Priority on the public issue. Close it with a comment that gives no
  details, and ask a repository administrator to delete it: closing does not
  hide the text of the issue.
- Rate the vulnerability with the rules below, and put the level and its reason
  into the private report as the proposed severity.

A vulnerability that is already public (a published CVE or GHSA, for example in
a dependency such as `urllib3`, `certifi`, `aiohttp`, `lz4`, or a Rust crate of
`rust/ch-core-py`), and an authentication method that does not work or is
missing, get a Priority on the issue as usual.

## 1. Reach

**Reach** tells how many applications can hit the defect. It comes from the
public API that leads to the code with the defect: an API that almost every
application calls has a high reach, an API that few applications use has a low
reach. There are four tiers, highest first:

- **Core:** almost every application calls this API.
- **Common:** many applications use it, but not all.
- **Narrow:** few applications use it (rare types, experimental APIs, special
  setups).
- **Satellite:** applications do not import it (examples, tests, docs, tools).

To find the tier, find the most-used public API that reaches the defect, and
look it up in the table below. Use the API, not the file that contains the
defect: a defect in `read_variant_column` (`datatypes/dynamic.py`) that only a
`Variant` column reaches is Narrow, and the same defect is Common when a `JSON`
or `Dynamic` column also reaches it (both read their values with that
function). A parameter or an option that the table puts into Common or Narrow
has that tier, also when its method is in Core.

The defaults decide the Core paths. A client reads and writes `FORMAT Native`
with the Python codec (`native_codec="python"`), and with the Cython code of
`driverc/` when the installed wheel has it (`CLICKHOUSE_CONNECT_USE_C` is on).
It compresses requests and responses (`compress=True`: lz4, or zstd when lz4 is
not installed; the base install has them). The sync client makes a session ID
for each client and a query ID for each query (the common settings
`autogenerate_session_id` and `autogenerate_query_id`). The async client uses
the same contexts, binding, codecs, and data types as the sync client: a defect
in that shared code has the tier of the sync path that reaches it. The DB-API
layer and the SQLAlchemy dialect run on the sync client: a defect of the client
that a SQLAlchemy application hits has the tier of the client path. A defect of
a published wheel (for example a missing compiled extension) has the tier of
the API that fails with it.

| Tier      | Public paths |
| --------- | ------------ |
| Core      | the sync client: `clickhouse_connect.get_client` and `create_client` (`HttpClient`) with the options of `get_client` and their parsing (`host`, `port`, `interface`, `secure`, `dsn`, `database`, `settings`, `client_name`, the `generic_args` of DB-API and SQLAlchemy URLs), the HTTP transport (`driver/_backend/http_sync.py`, `httpcommon.py`, `driver/httputil.py`), the shared connection pool (`max_connection_age`), `connect_timeout`, `send_receive_timeout`, the retries of the HTTP transport (`http_retries`), TLS (`verify`, `ca_cert`), username and password authentication; `query` and `QueryResult` (`result_rows`, `result_columns`, `named_results`, `first_row`), `command`, `insert` with rows or columns, `ping`, `close`; ClickHouse settings for the client and for a query (`settings`, `set_client_setting`, `invalid_setting_action`) and the settings that the client sends on its own; the common settings (`clickhouse_connect.common`); client-side binding (`parameters` with `%(name)s` or `%s`, `driver/binding.py`) and server-side binding (`{name:Type}`); errors (`clickhouse_connect.driver.exceptions`: `DatabaseError`, `OperationalError`, `ProgrammingError`, `DataError`), also a server error in the middle of a response; the session ID and query ID that the client makes; the default compression (`compress=True`); the Python codec of `FORMAT Native` (`driver/transform.py`, `driver/buffer.py`, `driver/dataconv.py`, `driverc/`), the type-name parser (`driver/parser.py`, `datatypes/registry.py`), the time zone of `DateTime` and `DateTime64` values (`tz_source`, `tz_mode`), and these column types: integers up to 64 bits, `Float32`, `Float64`, `Bool`, `String`, `FixedString`, `Date`, `Date32`, `DateTime`, `DateTime64`, `Decimal`, `UUID`, `Enum8`, `Enum16`, `Nullable`, `LowCardinality`, `Array`, `Map`, `Tuple` |
| Common    | the async client (`get_async_client`, `AsyncClient`, the `async` extra: `aiohttp`, `connector_limit`, `connector_limit_per_host`, `keepalive_timeout`); pandas and NumPy (`query_df`, `query_np`, `insert_df`, their stream variants, `use_extended_dtypes`, `max_str_len`); Arrow (`query_arrow`, `query_arrow_stream`, `query_df_arrow` with pandas, `insert_arrow`, `insert_df_arrow`); streaming (`query_row_block_stream`, `query_rows_stream`, `query_column_block_stream`, `StreamContext`); raw and file methods (`raw_query`, `raw_stream`, `raw_insert`, `insert_file`); `create_query_context`, `create_insert_context`, and `data_insert`; the read and write formats (`query_formats`, `column_formats`, `set_read_format`, `set_write_format`); a time zone that the application sets (`query_tz`, `column_tzs`); a compression method that the application selects (`compress` with `"zstd"`, `"br"`, or `"gzip"`), `compress=False`; sessions that the application uses (`session_id`, temporary tables, `SET`), roles (`role`), `query_id`, `quota_key`; a ClickHouse setting that the application sets for asynchronous inserts (`async_insert`); the logging of the package (`clickhouse_connect` loggers), `QuerySummary`; the DB-API layer (`clickhouse_connect.dbapi`: `connect`, `Connection`, `Cursor`); the SQLAlchemy dialect for SQLAlchemy Core (`create_engine` with `clickhousedb://` or `clickhousedb+connect://`, `select`, `insert`, `text`, `exec_driver_sql`, the SQLAlchemy types in `cc_sqlalchemy/datatypes/`, `metadata.create_all` with the table engines of `cc_sqlalchemy/engines.py`, reflection with the inspector, which Superset uses); the column types `JSON`, `Dynamic`, `IPv4`, `IPv6`, `Int128`, `Int256`, `UInt128`, `UInt256`, `Nested`, `SimpleAggregateFunction` |
| Narrow    | the experimental chDB backend (`interface="chdb"`, `chdb://`, the `chdb` extra, `driver/_chdbclient.py`, `driver/_backend/chdb_backend.py`); the Rust codec (`native_codec="rust"` or `"rust_strict"`, `CLICKHOUSE_CONNECT_NATIVE_CODEC`, the `rust` extra, the package `clickhouse-connect-core`, `driver/rustcodec.py`, `driver/rustnumpy.py`); the pure Python versions of the `driverc/` code (`CLICKHOUSE_CONNECT_USE_C=0`, or no compiled extension for the platform), when only they have the defect; free-threaded Python (`3.14t`); Polars (`dataframe_library="polars"`); Alembic (`cc_sqlalchemy/alembic/`: the operations, autogenerate, offline SQL); the async SQLAlchemy dialect (`clickhousedb.async`, `cc_sqlalchemy/asyncio.py`); the ClickHouse DDL extensions of the dialect (dictionaries, projections, indexes, refreshable materialized views in `cc_sqlalchemy/ddl/`), the ClickHouse query extensions of the dialect (`final`, `sample`, `array_join`, `prewhere`, `limit_by`, `ch_join`, `json_subcolumn`), and ORM use; the other column types: `Variant` (also `typed_variant`), Geo (`Point`, `Ring`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`, `MultiPoint`, `Geometry`), `Time`, `Time64`, `BFloat16`, `QBit`, `AggregateFunction`, `Interval*`, `Nothing`; external data (`external_data`, `ExternalData`); raw binary parameters (`$name$` with `bytes`); `form_encode_query_params`, `query_limit`; the other authentication methods (`access_token`, `token_provider`, `set_access_token`, client certificates with `client_cert` and `client_cert_key`, authentication through `headers`); proxies (`http_proxy`, `https_proxy`, the `HTTP_PROXY` and `HTTPS_PROXY` variables), `server_host_name`, `pool_mgr`, `dedicated_pool`; the JSON library (`set_json_library`, `orjson`); `create_table` and `create_table_from_arrow_schema` (`driver/ddl.py`); `clickhouse_connect.tools` (`datagen`, `testing`) |
| Satellite | `examples/`, `docs/`, `README.md`, `MIGRATION.md`, the changelogs, the test code (`tests/`, also `tests/clickhouse-test-runner/`, and `rust/ch-core-py/tests/`), `scripts/`, the benchmark workflow (`.github/workflows/stresshouse-benchmark-compare.yml`), the agent files in `.agents/`, `.claude/`, and `.codex/` |

## 2. Severity

First name the **impacts** of the issue with the classification skill of this
repository
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md)): none,
one, or more of Security (part vulnerability or part authentication), Data
integrity, Stability, and Performance. Most issues have none.

Then use the first severity row that fits. With more than one impact, the
highest row applies:

| Severity                | Use when |
| ----------------------- | -------- |
| Wrong data or security  | impact **Data integrity**: the client returns or stores wrong or incomplete data with no error, or reports success for a query that failed; or impact **Security** with a vulnerability (for a vulnerability in a dependency: only when the client calls the vulnerable code) |
| Broken, no workaround   | the feature fails (an exception, a hang, a crash, a leak that ends in a `MemoryError` or in exhausted connections), and the caller has no reasonable workaround; also a wrong or incomplete error with no workaround: the failure is reported, but its type, code, or message is wrong or lost. The impact **Stability** (a hang, a crash, such a leak) uses this row when the caller has no reasonable workaround |
| Workaround exists       | the feature fails, but the caller can avoid the failure with a small change in their own code (name the workaround in the reason); also impact **Performance** of a defect: a result that is correct but slow or uses too much memory (a request to make an operation faster is a feature request: last row) |
| Cosmetic, docs, feature | wrong log or message text, documentation, a feature request; also a request to make an operation faster, and a dependency update (also one for a vulnerability in a dependency, in code that the client does not call) |

**An exception that shows a defect in the client.** The client reports errors
with the subclasses of `ClickHouseError` in
`clickhouse_connect.driver.exceptions` (the PEP 249 classes `DatabaseError`,
`OperationalError`, `ProgrammingError`, `DataError`, and the others). For an
argument of a wrong type or value, it can also raise `TypeError` or
`ValueError`, as Python APIs do. Sometimes the code of the client raises a
different exception that only a defect explains, for example an
`AttributeError`, `KeyError`, `IndexError`, `UnboundLocalError`,
`struct.error`, or `UnicodeDecodeError`, or a `TypeError` or `ValueError` for an
argument that the API accepts. A caller that catches `ClickHouseError` does not
catch it. To catch all exceptions is not a reasonable workaround, so such a
failure uses the row "Broken, no workaround". When the caller can prevent the
failure with a different small change, use "Workaround exists". These are not
this case: an exception that the docstring or the docs document for the call,
an `ImportError` that names the extra to install, and an exception from the
caller's own code (for example from a `token_provider` or from a generator that
the caller passes to `insert`).

An issue that has the impact Security with no vulnerability (an authentication
method that does not work or is missing) does not use the first row. Rate an
authentication method that does not work by its failure ("Broken, no
workaround" or "Workaround exists"), and a request for a missing method as a
feature request.

## 3. Base level

| Severity ↓ / Reach →    | Core   | Common | Narrow | Satellite |
| ----------------------- | ------ | ------ | ------ | --------- |
| Wrong data or security  | Urgent | Urgent | High   | Medium    |
| Broken, no workaround   | High   | High   | Medium | Low       |
| Workaround exists       | Medium | Medium | Low    | Low       |
| Cosmetic, docs, feature | Low    | Low    | Low    | Low       |

## 4. Modifiers

Apply them in this order:

1. **Security with a shown path from untrusted input.** The issue or a
   reproduction shows how a value that an application takes from its users
   reaches the defect: `Urgent` at any reach. Skip the other modifiers. A
   defect that puts a caller-supplied value into SQL without quoting or
   escaping is a candidate: look for such a path. Examples: client-side
   binding (`format_query_value` and `quote_identifier` in
   `driver/binding.py`, the SQL scanner `driverc/sqlscan.pyx`), raw binary
   parameters (`$name$`), the table and column names of the insert methods and
   of `create_table`, and the literals, identifiers, and settings that the
   SQLAlchemy dialect and the Alembic operations put into SQL
   (`cc_sqlalchemy/sql/`). If none is shown, rate the defect by the failure that
   it shows. A vulnerability that is not public yet goes to a private
   vulnerability report, not to a public issue (see "Vulnerabilities that are
   not public yet").
2. **Crash of the process.** The process stops in compiled code of this
   repository: a segmentation fault or an abort in a Cython extension
   (`driverc/`) or in `_ch_core` (`rust/ch-core-py`, and the ch-core-rs code
   that it calls), or a Rust panic that reaches Python as
   `pyo3_runtime.PanicException`. The level is at least `High`, at any reach.
   The caller cannot handle a segmentation fault or an abort, and
   `except Exception` does not catch a `PanicException`. A crash in a third-party
   extension (NumPy, pandas, PyArrow, chDB, greenlet) is not this case, unless
   code of this repository causes it.
3. **Ingestion.** The defect is on the insert path (`insert`, `insert_df`,
   `insert_arrow`, `insert_df_arrow`, `raw_insert`, `insert_file`, `data_insert`
   with `create_insert_context`, `INSERT` through DB-API `execute` and
   `executemany`, the SQLAlchemy `insert()`, Alembic `bulk_insert`, asynchronous
   inserts), and the client stores data that is lost, corrupted, or different
   from the given value, with no error. This includes a missing value, and a
   column that gets a default value in place of the given value, or does not get
   its `DEFAULT` when the value is not given: up one level. This can give
   `Urgent`. Wrong data in a table stays wrong after the fix; a defect on the
   read path does not change the stored data.
4. **Regression in the latest published release:** up one level. This can give
   `Urgent`. It is a regression only when the latest release shows the problem
   and the release before it does not. For `clickhouse-connect`, the tags are
   `vX.Y.Z` (for example `v1.13.0`); the latest release is the highest version
   that is not a pre-release (`vX.Y.ZrcN`). For `clickhouse-connect-core`, use
   the versions on PyPI, which `rust/ch-core-py/CHANGELOG.md` lists (this
   package has no tags).
5. **Customer request in Linear.** The issue links (`linear.app`) a Linear
   issue for a customer request: up one level, but never to `Urgent` (`High`
   stays `High`).

A defect on the query path (`query`, `query_df`, `query_np`, `query_arrow`,
the stream methods, the DB-API `fetch*` methods) that does not crash the
process gets neither of rules 2 and 3. So at the same reach and severity, a
query defect ranks below a crash and below an ingestion defect.

## 5. Confidence

A missing reproduction lowers the confidence, not the level. Record the
confidence with the value when the tool that sets it supports it:

| Confidence | Use when |
| ---------- | -------- |
| `HIGH`     | a run shows the problem (or, for a feature, code inspection confirms its absence on `main`) |
| `MEDIUM`   | code inspection shows a defect, but no reproduction was run (for example, it needs ClickHouse Cloud) |
| `LOW`      | the report lacks what a reproduction needs, or a run did not show the problem |

## 6. Reason

Write one line with the value:

`<tier> (<path>) · <impacts, or "no impact"> · <severity> · <modifiers, or "no modifier"> → <level>.`

Name the workaround when the severity is "Workaround exists". When the
confidence is `LOW`, say what is missing.

## 7. Root cause in ch-core-rs

When the root cause is in `ClickHouse/ch-core-rs` (a ch-core-rs-only program
shows the problem, or the defect is in ch-core-rs code), the fix goes into
ch-core-rs. It reaches clickhouse-connect users only after a new ch-core-rs tag
in `rust/ch-core-py/Cargo.toml` and a release of `clickhouse-connect-core`, so
the issue stays open until that update is merged and released. The priority
stays as the table gives it for the clickhouse-connect path.
