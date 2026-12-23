# Migrating from `clickhouse-sqlalchemy` to `clickhouse-connect`'s `cc_sqlalchemy`

For projects using [`clickhouse-sqlalchemy`](https://github.com/xzkostyan/clickhouse-sqlalchemy) (TCP via `clickhouse-driver`) that want to move to `clickhouse-connect`'s `cc_sqlalchemy` dialect (HTTP, Alembic support).

## Install

```sh
pip install clickhouse-connect[sqlalchemy]
pip install clickhouse-connect[alembic]  # if you use Alembic for migrations
```

## Engine URL

```python
# Before
create_engine("clickhouse+native://user:pass@host:9000/db")
create_engine("clickhouse+http://user:pass@host:8123/db")

# After
create_engine("clickhousedb+connect://user:pass@host:8443/db")  # HTTPS port
create_engine("clickhousedb://user:pass@host:8443/db")  # short form alias

# Importing clickhouse_connect.cc_sqlalchemy also registers clickhouse+connect://.
# The bare clickhouse:// alias is available only when no other provider claims it.
```

If `clickhouse-sqlalchemy` is still installed, `clickhouse://` keeps selecting that
package. Use `clickhousedb://` or `clickhousedb+connect://` to select ClickHouse
Connect explicitly. This also applies when another part of an application loads
our dialect during driver discovery. If another installed provider prevents our
alias registration, the import emits a `UserWarning`. Existing runtime
registrations are left untouched without a warning.

## Schema options

Use the `clickhousedb_` prefix for ClickHouse Connect table and column options:

```python
from sqlalchemy import Column, MetaData, Table, text
from clickhouse_connect.cc_sqlalchemy import engines, types

events = Table(
    "events",
    MetaData(),
    Column("id", types.UInt32),
    Column("derived", types.UInt32, clickhousedb_materialized=text("id + 13")),
    clickhousedb_engine=engines.MergeTree(order_by="id"),
)
```

ClickHouse Connect also reads explicit legacy `clickhouse_*` options, but
SQLAlchemy validates them against the dialect that owns `clickhouse`. In a mixed
install, use `clickhousedb_engine`, `clickhousedb_ttl`, `clickhousedb_settings`,
`clickhousedb_table_type`, and `clickhousedb_dictionary_*`. The corresponding
`clickhouse_*` names can raise `ArgumentError`. Shared options such as
`clickhouse_codec`, `clickhouse_materialized`, `clickhouse_alias`, and
`clickhouse_after` remain accepted when that dialect supports them.

Driver-generated metadata and Alembic revisions use `clickhousedb_*`, including
metadata produced by positional table engines and reflection. Public reflection
dictionaries, such as `Inspector.get_columns()` results, retain their existing
`clickhouse_*` keys.

ClickHouse Connect reads defaults only from `clickhousedb`. Register them under
`clickhousedb`, for example `Column.argument_for("clickhousedb", "codec", "LZ4")`.
Alembic operation arguments such as `op.add_column(..., clickhouse_settings={...})`
keep their existing names.

## Import rewrite table

| `clickhouse-sqlalchemy` import                                          | Action  | Replacement                                                                                                                                                                                                                                                                                                                                                                                                         |
|-------------------------------------------------------------------------|---------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `from clickhouse_sqlalchemy import Table`                               | Alias   | `from clickhouse_connect.cc_sqlalchemy import Table`. Pure alias for `sqlalchemy.Table`. The dialect picks up the engine via `construct_arguments`.                                                                                                                                                                                                                                                                 |
| `from clickhouse_sqlalchemy import select as ch_select`                 | Rewrite | `from sqlalchemy import select`. Once `clickhouse_connect.cc_sqlalchemy` has been imported anywhere in the process, plain `select` has our chainables (`.final()`, `.sample()`, `.array_join()`, `.left_array_join()`, `.prewhere()`, `.limit_by()`, `.ch_join()`) attached.                                                                                                                                                      |
| `from clickhouse_sqlalchemy import get_declarative_base`                | Rewrite | Use standard SQLAlchemy declarative setup. For a version-generic form across SQLAlchemy 1.4 and 2.x: `from sqlalchemy.orm import declarative_base; Base = declarative_base()`.                                                                                                                                                                                                                                      |
| `from clickhouse_sqlalchemy.orm.query import Query` (`ClickHouseQuery`) | Drop    | Remove `query_cls=ClickHouseQuery` from your `sessionmaker(...)` call. `clickhouse-sqlalchemy`'s Query subclass adds ClickHouse-specific behavior to `session.query(...)`. In `clickhouse-connect`, the ClickHouse select helpers are attached to `sqlalchemy.select` instead. Your own `query_cls=YourQuery` still works for legacy `session.query(...)` usage, but it is separate from the `select(...)` helpers. |
| `from clickhouse_sqlalchemy import types`                               | Alias   | `from clickhouse_connect.cc_sqlalchemy import types`. Provides `types.DateTime`, `types.UInt32`, `types.LowCardinality`, etc.                                                                                                                                                                                                                                                                                       |
| `from clickhouse_sqlalchemy import engines`                             | Alias   | `from clickhouse_connect.cc_sqlalchemy import engines`. Provides `engines.MergeTree`, `engines.ReplacingMergeTree`, etc.                                                                                                                                                                                                                                                                                            |
| `from clickhouse_sqlalchemy.drivers.http.escaper import Escaper`        | Skip    | See [Escaper](#escaper).                                                                                                                                                                                                                                                                                                                                                                                            |
| `from clickhouse_sqlalchemy.orm.session import make_session`            | Rewrite | Use standard SQLAlchemy session setup directly, for example `Session = sessionmaker(bind=engine); session = Session()`.                                                                                                                                                                                                                                                                                             |

## Type construction

### `DateTime` / `DateTime64`

`timezone=` and `tz=` are aliases. Both work. Passing both raises. `timezone=True` raises. ClickHouse requires a concrete IANA zone string. `timezone=False` is accepted silently because SQLAlchemy passes it during internal type adaptation.

```python
from clickhouse_connect.cc_sqlalchemy.types import DateTime, DateTime64

DateTime(timezone="UTC")
DateTime(tz="UTC")
DateTime64(3, timezone="America/New_York")
```

### `Tuple`

Variadic positional args and the `elements=[...]` list form both work. Use an `elements` mapping for named fields. Fields keep the mapping's iteration order, and names are quoted automatically.

```python
from clickhouse_connect.cc_sqlalchemy.types import Tuple, UInt32, UInt64, UUID

Tuple(UInt32, UUID, UInt64)
Tuple(elements=[UInt32, UUID, UInt64])
Tuple(elements={"user_id": UInt32, "event_id": UUID})
```

## Select-level chainables

Importing `clickhouse_connect.cc_sqlalchemy` attaches the chainables to plain `sqlalchemy.select`.

```python
import clickhouse_connect.cc_sqlalchemy  # side-effect import: registers chainables on Select
from sqlalchemy import column, func, select
from clickhouse_connect.cc_sqlalchemy import Lambda

select(tbl).array_join(tbl.c.tags)
select(tbl).left_array_join(tbl.c.tags, tbl.c.metric_values)
select(tbl).left_array_join(tbl.c.tags, alias="tag")

select(tbl).final()
select(tbl).sample(0.1)

select(tbl).prewhere(tbl.c.active == 1)
select(tbl).limit_by([tbl.c.user_id], 5)

# Chained ClickHouse joins. The left side is the prior join or the single FROM/select_from target.
(
    select(authors.c.name, publishers.c.name)
    .select_from(books)
    .ch_join(authors, authors.c.id == books.c.author_id, isouter=True, strictness="ANY")
    .ch_join(publishers, publishers.c.id == books.c.publisher_id, isouter=True, strictness="ANY")
)
# Do not mix .ch_join() with SQLAlchemy's native .join() on the same statement. Use .ch_join() throughout.
# When chaining, the tracked join root is the left side, so a select_from() placed after a .ch_join()
# does not become the left of the next .ch_join().

func.arrayMap(Lambda("x", column("x") * 2), tbl.c.nums)

select(tbl).final().prewhere(tbl.c.active == 1).left_array_join(tbl.c.tags).limit_by([tbl.c.user_id], 3)
```

`final()`, `sample()`, and `limit_by()` use the same calling convention as `clickhouse-sqlalchemy`. `prewhere()` and explicit `Lambda(...)` are available on `sqlalchemy.select` in `clickhouse-connect`.

### Typed entry point for the chainables

`sqlalchemy.select(...)` gets the chainables by monkey-patch, so they work at runtime but static type checkers do not see them and flag calls like `.ch_join(...)`. Use `clickhouse_connect.cc_sqlalchemy.select` instead. It returns a `ClickHouseSelect` that declares `.ch_join()`, `.final()`, `.sample()`, `.array_join()`, `.left_array_join()`, `.prewhere()`, and `.limit_by()` as typed methods, so they type-check without suppressions. The subclass stays itself through SQLAlchemy generative methods like `.where()` and `.select_from()`, so a mixed chain keeps the typed methods.

```python
from clickhouse_connect.cc_sqlalchemy import select

select(authors.c.name).select_from(books).ch_join(
    authors, authors.c.id == books.c.author_id, isouter=True, strictness="ANY"
).final(books)
```

The native `.join(..., strictness=...)` spelling that carries ClickHouse JOIN modifiers on SQLAlchemy's own `.join()` is future work.

The dialect compiles these modifiers on SQLAlchemy Select statements, but the ClickHouse server still enforces its own rules. For example, the server rejects `FINAL` on a plain `MergeTree` and `PREWHERE` against `FROM (SELECT ...)`.

## Engine expressions accept `Column` objects

MergeTree-family engines (`partition_by`, `order_by`, `primary_key`, `sample_by`, `ttl`) accept `Column` objects in addition to strings.

```python
partition_date = Column("partition_date", Date)
Table("events", metadata,
    Column("id", UInt64),
    partition_date,
    MergeTree(partition_by=partition_date, order_by="id"),
)
```

Covers the same use case as `clickhouse-sqlalchemy`'s `KeysExpressionOrColumn`. Alembic autogen renders the `Column` as its string name so generated migrations re-import cleanly.

## Cursor identity check

```python
from clickhouse_connect.cc_sqlalchemy import Cursor

if isinstance(cursor, Cursor):
    ...
```

Re-exported from `clickhouse_connect.dbapi.cursor`.

## Patterns to stop using

### Session unit-of-work for writes

ClickHouse does not behave like a row-store OLTP database with meaningful row-level transaction semantics. Even if simple ORM write flows can appear to work, `session.add(obj); session.commit()` is not the pattern to depend on for OLAP workloads. Prefer one of:

- Bulk INSERT: `engine.connect().execute(t.insert(), list_of_row_dicts)`
- Pandas / Arrow: `client.insert_df("t", df)` or `client.insert_arrow("t", arrow_table)`
- Schema changes: Alembic `op.execute(...)`

`clickhouse-connect` also accepts explicit multi-row Core inserts, such as `engine.connect().execute(t.insert().values(list_of_row_dicts))`. Rows can be dictionaries, tuples in table column order, or rows with SQL expressions. Pandas `to_sql(method="multi")` uses this form. It inserts the rows but returns `0` because textual INSERT statements report a row count of `0` through the DB-API cursor. SQLAlchemy determines the column list from the first row. Extra dictionary keys in later rows and tuple values outside that selected column list are ignored. A later row missing a selected value fails compilation. Give every row the same columns.

With the default HTTP form limits in ClickHouse 26.4 and newer, `server_side_params=True` is suitable only for small explicit batches, below about 1000 bind values with headroom for other fields. Server configuration can raise this ceiling. For large plain batches, keep the rows as the second `execute()` argument so the driver can use its Native bulk insert path.

Session for reads (`session.execute(select(...))`) is fine. Custom `Session` or `Query` subclasses for event hooks, telemetry, or filter helpers (not `clickhouse-sqlalchemy`'s `ClickHouseQuery`, which you drop per the rewrite table) still compose: `sessionmaker(bind=engine, class_=YourSession, query_cls=YourQuery)`.

### Escaper

`clickhouse-sqlalchemy` ships `drivers/http/escaper.py` because its HTTP connector performs client-side DBAPI-style parameter substitution into SQL text, so it needs explicit value-escaping helpers. `clickhouse-connect` has its own query binding and formatting helpers, including support for ClickHouse HTTP external parameters (`{name:Type}`) when you use that syntax directly, so a separate `Escaper` compatibility class is not needed.

| Use case                                 | Replacement                                                                                                                                                                                                                    |
|------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Parameterized SELECT                     | `session.execute(text("... WHERE id = :id"), {"id": value})` for normal SQLAlchemy binds. If you specifically want ClickHouse HTTP external parameters, use `text("... WHERE id = {id:UInt64}")` with the same parameter dict. |
| Identifier quoting                       | `from clickhouse_connect.driver.binding import quote_identifier`                                                                                                                                                               |
| DDL literal (`DEFAULT`, array constants) | `from clickhouse_connect.driver.binding import str_query_value, format_str`                                                                                                                                                    |
| Alembic literal rendering                | Handled by the dialect's ClickHouse type literal rendering. `compile(..., compile_kwargs={"literal_binds": True})` works for supported ClickHouse types.                                                                       |

### `make_session`

`clickhouse-sqlalchemy`'s `make_session(engine)` creates a session and wires in a custom `Query` class. We don't have a custom `Query` class, so use standard SQLAlchemy session setup directly.

```python
# Before
from clickhouse_sqlalchemy import make_session
session = make_session(engine)

# After
from sqlalchemy.orm import sessionmaker
Session = sessionmaker(bind=engine)
session = Session()

# With your own Session/Query subclasses for event hooks or telemetry
# (not clickhouse-sqlalchemy's ClickHouseQuery, which you drop):
Session = sessionmaker(bind=engine, class_=MyOwnSession, query_cls=MyOwnQuery)
session = Session()
```

## Not provided (by design)

- `Escaper` class. See [Escaper](#escaper).
- `KeysExpressionOrColumn`. Covered by native `Column` support in engine params.
- `Lambda(lambda x: 2*x)` AST-introspection form. Use the explicit `Lambda('x', column('x') * 2)` form instead. AST introspection of Python lambdas is brittle across closures and default args.
