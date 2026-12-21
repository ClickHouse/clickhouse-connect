# ClickHouse Connect Core ChangeLog

This changelog covers the `clickhouse-connect-core` Python package, which provides the `_ch_core` Rust binding.
Its versions are independent of both `clickhouse-connect` and the bundled `ch-core-rs` crate.
Release dates are the first PyPI upload dates in UTC.
Driver integration changes and core version requirements belong in the [driver changelog](../../CHANGELOG.md).

## UNRELEASED

### Improvements

- `ColBatch.to_python_columns_with_json_shared` returns Python columns and the indexes of JSON-containing columns with raw shared cells. It always reports JSON-containing columns with a `FixedString` or `AggregateFunction` leaf. Drivers can detect this method through `JSON_SHARED_COLUMNS_API_VERSION = 1`.
- `TCP_BLOCK_API_VERSION = 1` adds `TcpConnection(owned_blocks=True)` and `TcpBlockDecoder`. With this option, Data, Totals, and Extremes carry `TcpBlock` objects with read-only buffers. The decoder reads each block in place and checks the schema across blocks.
- IPv6 inserts of `IPv6Address` objects and strings are faster.
- Added the optional `leaf_materializer` callback to `ColBatch.column_data`. It receives each flat typed leaf before containers and Variant or Dynamic rows are assembled. Temporal leaves retain raw ticks, and shared Dynamic and JSON values retain their encoded bytes. Non-nullable primitive leaves use copied native buffers except for Bool and BFloat16. This lets the driver apply NumPy and pandas value policies without losing type metadata or timestamp precision.
- Added the `TcpConnection` binding for the native TCP protocol. It accepts `client_version_major`, `client_version_minor`, `os_user`, and `client_hostname` to identify the client. Supply a nonzero major or minor version for distributed queries. `TCP_API_VERSION = 1` identifies this capability in core 0.3.0.
- `TcpConnection.query` and `TcpConnection.insert` accept `"important"`, `"optional"`, or `"custom"` as the third item in a setting tuple. Pairs use `"important"`.
- `TcpConnection.insert_data` accepts blocks before the server sends the insert schema, and `finish_insert` can then end the upload before the schema. A server Exception or EndOfStream before the schema after early data makes the connection unusable.
- Native decoders and `encode_native_block` accept `protocol_revision` for TCP block framing. Existing calls keep their previous framing.
- Type names with insignificant whitespace, such as `Nothing ` or `Array( Int8 )`, now parse the same way the server parses them. Before, they raised `NotImplementedError`.

### Bug Fixes

- Fixed inserts of JSON strings in `Nullable(Tuple(...))` columns when some tuples are null. [#1326](https://github.com/ClickHouse/clickhouse-connect/issues/1326)
- Native decoding preserves the server's Variant member order. `TcpConnection` returns the original insert schema type names and raises `ValueError` when an insert block orders the same Variant members differently.
- `encode_native_block` accepts `type_names_from_server` to preserve the member order in server type names. The binding advertises this capability as `VARIANT_WIRE_ORDER_API_VERSION = 1`.
- When used with an older driver, the Native encoder raises `ValueError` if the driver's Variant dispatch order differs from the block type.
- If the Rust and Python codecs order declared `Variant` members differently, the Native encoder raises `NotImplementedError` to allow Python fallback. It raises the driver's `NotSupportedError` when the declared types are unsafe for the Python codec.
- Fixed Python object output for values in Dynamic shared storage whose type contains Dynamic, such as `Array(Dynamic)`, `Map`, `Tuple`, and JSON typed paths. Before, these values returned encoded bytes.
- Fixed Python object output for JSON inside Dynamic columns, including JSON in shared storage and containers that hold JSON. Before, these values returned encoded bytes.
- Fixed inserts of `Nullable(Tuple(...))` values with `Dynamic` fields, including through `Array`, `Map`, and `SimpleAggregateFunction` wrappers.
- Native type parsing accepts bare keyword field names such as `values` in `Tuple(values UInt8)`. Previously they could raise `NotImplementedError`.
- Fixed inserts of `SimpleAggregateFunction(f, Nullable(T))` values inside Array, Tuple, Map, Nested, and Variant columns. Encoding and decoding also support deeply nested `SimpleAggregateFunction` aliases.
- Fixed `pandas.Timestamp` inserts into `DateTime64` columns. Nanoseconds were dropped, and a value in the last half microsecond of a second was stored one second late. For example, `2024-01-02 03:04:05.999999999` was stored as `2024-01-02 03:04:06.999999000`. Row inserts and object columns in `insert_df` were affected.
- NumPy `datetime64` day scalars can now be inserted into `Date` and `Date32` columns with NumPy 2.1 or later, including inside arrays, tuples and `LowCardinality`. Before, the insert raised `DataError`. The stored values match the Python codec.

### Compatibility

- Drivers can detect optional typed leaf conversion through `LEAF_MATERIALIZER_API_VERSION = 1`.
- Bumped bundled `ch-core-rs` from 0.2.0 to [0.3.6](https://github.com/ClickHouse/ch-core-rs/blob/v0.3.6/CHANGELOG.md). Binding API 3 and column-buffer API 1 are unchanged.
- Building the wheel from source now needs a C compiler, because `ch-core-rs` builds libzstd.

## 0.2.4, 2026-12-01

### Bug Fixes

- DateTime and DateTime64 inserts now accept NumPy datetime64 scalars, including nested and nullable values. Conversion uses exact UTC epoch ticks. NaT is NULL in a Nullable column and an error otherwise.

## 0.2.3, 2026-10-16

### Improvements

- Added CPython 3.15 and free-threaded 3.15t wheels for Linux, macOS, and Windows.
- `StreamDecoder`, `BlockDecoder`, `PipeDecoder`, and `ColBatch.decode_native` accept `default_timezone`, an IANA zone name applied to timezone-less `DateTime` and `DateTime64` values when batches materialize Python objects. Intake validates `default_timezone` with `zoneinfo.ZoneInfo` and canonicalizes UTC equivalents to `None`. `ColBatch.default_timezone` exposes the resolved zone, and `ColBatch.from_batches` validates that every merged batch carries the same value. Explicit column timezones still win. Schemas, type names, column buffers, and the Arrow export are unchanged. The module advertises this through `DEFAULT_TIMEZONE_API_VERSION = 1`, so the driver can use it to serve ambient-timezone queries.

### Compatibility

- Binding API 3, column-buffer API 1, and the bundled `ch-core-rs` 0.2.0 are unchanged. The new capability is additive, and drivers that don't pass `default_timezone` behave as before.

## 0.2.2, 2026-09-30

### Improvements

- Added free-threaded CPython 3.14t wheels for Linux, macOS, and Windows. Installing the codec on a free-threaded interpreter no longer builds it from the sdist.
- Declared free-threaded Python support explicitly. Importing the core extension doesn't re-enable the GIL.

### Bug Fixes

- Fixed crashes, panics, and incorrect insert values when another thread mutates Python input containers on free-threaded Python builds. Closes [#1075](https://github.com/ClickHouse/clickhouse-connect/issues/1075).
- Fixed insert crashes when a converted value's finalizer resizes the input list.

### Compatibility

- Binding API 3, column-buffer API 1, and the bundled `ch-core-rs` 0.2.0 are unchanged. Existing `clickhouse-connect` 1.9.0 installations can upgrade the core independently.

## 0.2.1, 2026-09-24

[PyPI release](https://pypi.org/project/clickhouse-connect-core/0.2.1/) | [Source](https://github.com/ClickHouse/clickhouse-connect/tree/5864cd3559244e1c730343389e996e4e80f08745/rust/ch-core-py)

### Improvements

- Added private, read-only column buffers for supported numeric, temporal, Array, and LowCardinality columns, including null masks. Exported views keep their decoded chunk alive after the batch or stream closes. These buffers let the driver construct NumPy and Pandas results without requiring PyArrow.

### Bug Fixes

- Musllinux wheels now compile for musl instead of GNU libc, fixing Rust codec imports on Alpine Linux and other musl-based systems.

### Compatibility

- Added column-buffer API 1 while retaining compatibility with drivers that use binding API 3. The bundled `ch-core-rs` remains at 0.2.0. The driver must adopt the new buffer API to remove its NumPy/Pandas dependency on PyArrow. Upgrading core alone does not change that requirement in older drivers.

## 0.2.0, 2026-09-02

[PyPI release](https://pypi.org/project/clickhouse-connect-core/0.2.0/) | [Source](https://github.com/ClickHouse/clickhouse-connect/tree/d1228f137093471f0f6184f97776897157f4e544/rust/ch-core-py)

### Improvements

- Added `MultiPoint` query decoding, insert encoding, and Arrow export, including `MultiPoint` values inside `Geometry` and containers. `MultiPoint` inserts require ClickHouse 26.8 or later.
- Geometry inserts now use the driver's Geometry member selection rules, including inside containers.

### Bug Fixes

- The bundled codec now rejects Native protocol revisions above its supported maximum of 54485 instead of attempting to decode or encode them.

### Compatibility

- Bumped the binding API from 2 to 3 and bundled `ch-core-rs` from 0.1.1 to [0.2.0](https://github.com/ClickHouse/ch-core-rs/blob/v0.2.0/CHANGELOG.md). The Geometry Arrow schema adds a `MultiPoint` child. This core release requires a driver that supports binding API 3.

## 0.1.0, 2026-08-12

[PyPI release](https://pypi.org/project/clickhouse-connect-core/0.1.0/) | [Source](https://github.com/ClickHouse/clickhouse-connect/tree/a2b48ed442ee4c8568873fb84ee50166eb4860dd/rust/ch-core-py)

### Improvements

- Initial experimental Rust binding, distributed separately from the driver and installed through `clickhouse-connect[rust]`.
- Added Native block and stream decoding, insert encoding, Python row and column conversion, and Arrow C Stream export.
- Published wheels for CPython 3.10 through 3.14 on Linux, macOS, and Windows.

### Compatibility

- Requires Python 3.10 or later. Provides binding API 2 and bundles `ch-core-rs` [0.1.1](https://github.com/ClickHouse/ch-core-rs/blob/v0.1.1/CHANGELOG.md), including its resumable streaming scan optimization.
