# The _ch_core binding

How the PyO3 binding layer works and how ClickHouse Connect integrates it.
The core's wire and Arrow contract is documented in ch-core-rs
`DECODER_CONTRACT.md`. This document covers the binding crate `ch-core-py`
and the integration layer above it.

## Design

The core turns ClickHouse Native wire bytes into immutable columnar memory,
one decoded chunk per Native block, with the type system resolved into a
schema. The binding moves that memory into Python along the cheapest legal
path for what the caller wants. It contains no decode logic and never
inspects wire bytes.

```
                      network bytes
                           |
              [intake: decode_native or StreamDecoder.feed]
                  GIL released while the core decodes
                           |
                        ColBatch
          Arc-shared, immutable, chunked columnar memory
            /                     |                      \
      [Arrow exit]       [Column buffer exit]      [Python object exit]
   __arrow_c_stream__      column_buffers          to_python_rows / columns
   pointer handoff         read-only buffers       one PyObject per cell
            |                     |                      |
   Arrow consumers       memoryview / np.frombuffer   tuples / lists
```

Three ideas carry the design:

1. **One result object, many views.** `ColBatch` wraps an `Arc` over the
   decoded chunks. Every consumption path is a view or conversion of the
   same memory. Nothing is re-decoded, chunks are never concatenated, and
   merging streamed batches with `ColBatch.from_batches` is reference
   counting only.

2. **You pay only at the exit you choose.** The Arrow exit hands consumers
   raw buffer pointers and costs near zero at any row count. The Python
   object exit allocates one object per cell and dominates decode itself.
   The driver uses the private column buffer exit for primitive numeric
   NumPy/Pandas conversion. It exposes decoded memory without an Arrow
   Python package. Pandas strings use the Arrow exit when PyArrow is installed.
   Use these exits for buffer-compatible dataframe columns. Never round-trip
   those columns through Python objects to reach a dataframe.

3. **The GIL is released wherever Python memory is not touched.** Intake
   copies each fed chunk out of Python-owned memory, then decodes with the
   GIL released. That is what lets a producer thread keep reading the
   socket while Rust decodes.

The division of labor is strict:

| layer | owns | examples |
|---|---|---|
| core (ch-core-rs) | ClickHouse knowledge | wire framing, type parsing, schema rules, Arrow layout |
| binding (ch-core-py) | Python value policy | what a `DateTime64(6,'America/New_York')` becomes, GIL rules, exception types |
| integration (driver `rustcodec.py`) | transport | HTTP, decompression, threads, queues, connection cleanup |

The core knows nothing about Python, the binding knows nothing about HTTP,
and the integration layer never sees a wire byte. The binding is the layer
rewritten per language.

## Intake

Four entry points, all funneling into the same core decode:

| surface | shape | use |
|---|---|---|
| `ColBatch.decode_native(data)` | whole payload to whole result | buffered fetch |
| `StreamDecoder.feed/finish` | push chunks, get completed blocks | async or thread streaming |
| `BlockDecoder(data)` | iterate blocks of an in-memory buffer | block at a time over buffered bytes |
| `PipeDecoder(read_fd)` | iterate blocks read from a pipe fd | producer writes to a pipe |

`StreamDecoder` copies each fed chunk before releasing the GIL. The copy is
mandatory for correctness: with the GIL released, another thread may mutate
or free a `bytearray` mid-decode. `decode_native` makes the one exception,
a `bytes` input is immutable so it decodes from the borrowed buffer with no
copy at the price of holding the GIL, the right trade for a one-shot
buffered call.

Pass `has_block_info=True` whenever the request pinned
`client_protocol_version`, which preserves bare DateTime timezones. All four
entry points also accept `default_timezone=None` to stamp an IANA zone on
emitted batches for timezone-less `DateTime`/`DateTime64` Python
materialization. Intake validates the zone with `zoneinfo.ZoneInfo` and
canonicalizes UTC equivalents to `None`. `ColBatch.default_timezone` exposes
the resolved zone name or `None`.

All four entry points also accept `protocol_revision`. An explicit revision
selects the Native framing and overrides `has_block_info`. When omitted, the
decoder uses revision 1 for `has_block_info=True` and 0 otherwise.
`encode_native_block` defaults to revision 0. Pass `protocol_revision=54460`
to encode a TCP block with BlockInfo and the per-column serialization byte.
Only revision 0 accepts a SQL prefix.

`VARIANT_WIRE_ORDER_API_VERSION = 1` advertises the optional keyword
`type_names_from_server` on `encode_native_block`. It takes one boolean per
column type name. `True` keeps the printed `Variant` member order for that
column. `False` and the default use the current ClickHouse rules for
explicit type declarations.

Schema uniformity across blocks is enforced in the core for every surface.
A mid-stream schema change raises `ValueError` rather than producing a
result that would corrupt row materialization. `from_batches` validates
schema and `default_timezone` equality across inputs and keeps working
column names and types even when every chunk is empty.

## Exits

### Typed leaf materialization

`ColBatch.column_data(index, leaf_materializer=callback)` adds an optional exit
before typed leaves are assembled into containers or scattered into Variant/Dynamic.
The callback receives `(type_name, values, storage)` and returns a sized iterable
with the same number of cells. Empty leaves do not invoke it. The binding retains
completed child values until their parents are assembled.
Results use iteration order. Default sequence iterators can use indexed reads
without changing that order.

`storage` is `native` for a list of native leaf values. Temporal values in
`native` lists are raw integer ticks. Nullable temporal leaves always use
`native`. `native_buffer` carries `(kind, bytes, rows)`
with owned primitive bytes.
`dynamic_shared` and `json_shared` carry lists of original self-describing binary
values and use the pseudo type names `Dynamic` and `JSON`. `json_shared_path`
carries path-name bytes with pseudo type name `String`. Native String leaves
are already decoded UTF-8 strings, with invalid bytes rendered as hex.
LowCardinality dictionaries are converted once and gathered by dictionary index.
Their callbacks receive dictionary slots. Nullable dictionaries pass `None` in
slot zero when a row references it. Otherwise, the binding omits slot zero.

The Python driver caches each typed leaf policy for the query. It owns NumPy
scalar classes, temporal units, Pandas finalization, and null sentinels. Top-level
leaves that already match Python keep `column_data(index)` and their existing
finalizer. Drivers that use binding API 3 remain compatible with this core.

### Private column buffers

`COLUMN_BUFFER_API_VERSION = 1` identifies an additive capability alongside
binding API 3, first packaged in core 0.2.1. Both remain required for Rust.
The separate optional `LEAF_MATERIALIZER_API_VERSION = 1` capability enables
NumPy/Pandas typed leaf conversion. Without it, the driver routes these queries
to Python or rejects them in strict mode. Plain queries and inserts remain
available.

Non-nullable 8-64-bit integer, Float32/64, and Boolean converters
consume these buffers directly.
Extended Pandas output uses the public `IntegerArray` values/mask constructor
for nullable integers and float64 arrays with NaN for nullable Float32/64.
Primitive numeric SimpleAggregateFunction aliases retain their existing null-promotion
rules. BFloat16 converters widen the little-endian words to float32 in bulk.
Nullable extended Pandas BFloat16 output uses the public `FloatingArray`
values/mask constructor and preserves the active Pandas NaN policy.
Interval converters view signed Int64 counts and reuse the
nullable integer adapter for extended Pandas output. Existing nested alias
representations and errors are preserved. Scalar Date, Date32, DateTime,
DateTime64, Time, and Time64 adapters widen physical integers or view Int64
buffers with the units from driver metadata. They preserve timezone decisions,
precision validation, and nullable duration output. Outer nullable
SimpleAggregateFunction aliases of Time64 use this temporal path, so values keep
their integer ticks and NULLs become NaT. Conversion of nullable scalar
DateTime64(9), including SimpleAggregateFunction aliases, reads the buffers to
preserve nanoseconds. NumPy object fields contain numpy.datetime64 scalars in
UTC without timezone metadata, with None only at SQL NULL positions. This also
preserves valid NaT scalars separately from SQL NULL. Pandas retains the existing
all-null and timezone policies.
Timezone-local values outside the nanosecond range keep the original object
conversion, including its Pandas-version-dependent range errors.
Other nullable date and timestamp adapters also use typed buffers when their dtype and null policy permit it.
Scalar DateTime64 precision validation also covers nullable and alias forms.
Array(Time/Time64) adapters rebuild nested lists from offsets and duration
leaves. LowCardinality(Time) adapters gather duration values through each
chunk's dictionary indices and mark dictionary slot 0 as NaT when the chunk
contains NULLs. Both read descriptors once
per column per batch and reconstruct each chunk before joining row outputs.
They preserve existing duration units, null representations, and nesting.
Aliases that hide LowCardinality numeric storage gather dictionary buffers
with the existing dtype and null rules. Raw Float32 and BFloat16 buffers
preserve signaling-NaN bits that Python float conversion would quiet.
Other ordinary converters use the Python-object exit. NumPy/Pandas queries don't require an
Arrow Python package. Extended Pandas strings use the Arrow exit when
PyArrow is available, with the selected StringDtype storage. That path validates
all UTF-8 and falls back to object conversion for invalid bytes. Without
PyArrow, strings use object conversion. Explicit Arrow storage still requires
PyArrow.

The integer adapter can retain a read-only Rust values buffer and an owned
Boolean null mask. The existing result assembly preserves writable public
DataFrames. Converters assemble multiple chunks in order and preserve typed
empty outputs. Ordinary nullable integer and Boolean object paths stay in use
where they define the output policy.

`ColBatch.column_buffers(index)` returns a list
of read-only descriptors, one per decoded chunk. Supported types are
Int8/16/32/64, UInt8/16/32/64, Float32/64, Bool, BFloat16, Date, Date32,
DateTime, DateTime64, Time, Time64, and all Interval types, including their
nullable forms and SimpleAggregateFunction aliases. Array chains ending in
Time or Time64 are also supported, with optional nullable leaves and
SimpleAggregateFunction aliases at any level. LowCardinality supports
Int8/16/32/64, UInt8/16/32/64, Float32/64, Bool, BFloat16, Interval types,
and Time dictionary values, with an optional nullable inner type and
SimpleAggregateFunction aliases around the column, inner type, or nullable
leaf. Other types return `None`.
Consumers must treat an unrecognized `kind` as unsupported. Invalid indices
and malformed supported storage raise instead of selecting an object fallback.

Each descriptor contains `kind`, `itemsize`, `byteorder`, `length` in rows,
`null_count`, the optional buffers `values`, `validity`, and `offsets`, and
an optional `child` descriptor. Scalar descriptors always carry `values` and
report `None` for offsets and child. Logical ClickHouse types stay in the batch
schema. Scalar layouts are:

| ClickHouse type | `kind` | `itemsize` in bytes | `byteorder` |
|---|---|---|---|
| Int8/16/32/64, UInt8/16/32/64, Float32/64 | Lowercase type name | Primitive width | Host order, `little` or `big` |
| Date | `uint16` | 2 | Host order |
| Date32, Time | `int32` | 4 | Host order |
| DateTime | `uint32` | 4 | Host order |
| DateTime64, Time64, Interval types | `int64` | 8 | Host order |
| BFloat16 | `bfloat16` | 2 | Always `little` |
| Bool | `bool_bitmap` | 0, one bit per row | `not-applicable` |

Temporal and interval buffers contain raw counts. Their units, precision,
and timezone come from the schema. BFloat16 exposes raw two-byte words, not
NumPy float16 values. Bool values contain exactly `ceil(length / 8)` bytes,
least significant bit first, where 1 means true. Consumers must unpack
those bits before constructing a NumPy Boolean array. Unused tail bits have
no meaning.

The buffers expose contiguous read-only bytes through Python's buffer
protocol, so `memoryview(descriptor.values)` and `np.frombuffer` need no
Arrow package. Validity contains exactly `ceil(length / 8)` bytes, with one
bit per row, least significant bit first, where 1 means valid. Unused tail
bits have no meaning. Ignore values in null rows. Descriptors have no Python
constructor or writable properties.

Array descriptors report `kind="array"`, `itemsize=0`, and
`byteorder="not-applicable"`. Their length is the number of arrays, their
null count is zero, and values and validity are `None`. The offsets buffer
contains exactly `length + 1` native-endian signed Int64 values. Offsets
start at zero, never decrease, and count elements in the child descriptor.
The last offset equals `child.length`. Empty rows repeat an offset. A
preserved empty chunk has the single offset `[0]` and a typed empty child.

The child describes flattened elements and may itself be an array. For
example, `Array(Array(Nullable(Time64(9))))` has two offset levels and an
Int64 leaf with its own validity bitmap. Nullability applies only to the
leaf. Nullable array nodes and other nested types aren't supported.
Each chunk has its own offsets starting at zero. Consumers must rebuild
each chunk's rows before concatenating results.

Dictionary descriptors report `kind="dictionary"`, `itemsize=4`, and host
byte order. Their `values` buffer contains signed Int32 indices, their
`validity` describes rows, and their `child` describes the raw dictionary
values with the scalar layouts above. `offsets` is `None`. The dictionary child has no
validity, offsets, or further child. Indices and dictionary values keep
their original chunk-local order. Consumers must gather values separately
for each chunk before concatenating results.

For a nullable dictionary, index zero denotes null and the corresponding
row-validity bit is zero. The sentinel dictionary entry remains in the
child, and its stored value doesn't determine nullness. A valid zero-valued
value has its own nonzero index. For a nonnullable dictionary, index zero is
an ordinary valid index. A preserved empty chunk has empty indices and an
empty typed dictionary, with an empty validity bitmap if nullable.

Each buffer holds an `Arc` to its source chunk. Views and derived slices
remain valid after the batch or decoder is dropped. A retained view pins
the whole source chunk, including other columns, but doesn't pin other
chunks or transport resources. Array offset and child buffers, and dictionary
index, validity, and value buffers each retain the same source chunk
independently, without retaining parent descriptors.
The final view releases that ownership.
Chunks are never concatenated here. A supported schema with no chunks
returns `[]`. A preserved empty chunk gets a zero-length descriptor.

Array descriptor construction checks offset count, start, ordering, bounds,
final child extent, and buffer byte lengths. It also validates each child.
Each buffer stores a root column index, array depth, and buffer selection.
Exports re-resolve that selection through immutable storage. They don't
repeat the offset scan, and scalar exports don't scan array offsets.

Dictionary construction validates index and bitmap counts, initialized
storage, dictionary value type, and null-slot consistency. Every index must
be nonnegative and less than the dictionary length, including null rows.
This scans rows once per descriptor construction. Buffer exports re-resolve
the index, validity, or dictionary value selection without repeating the
scan. Adapters should call `column_buffers` once per column per batch and
reuse the descriptors for both array and dictionary conversion.

The private buffers are read-only. Driver adapters copy where the public
output contract requires writable arrays.

### Arrow

`__arrow_c_stream__` exports one Arrow record batch per decoded chunk. The
exported buffers point straight into Rust-owned column memory, kept alive
by `Arc` references held in the stream's private data until the consumer
invokes the Arrow `release` callback. The capsule follows the Arrow
PyCapsule protocol: one capsule, one consumer, and the capsule destructor
releases the stream if it is dropped unconsumed.

Date exports as raw `uint16` days and DateTime as raw `uint32` epoch
seconds, the core's documented zero-copy choice. DateTime64 and Date32
carry real Arrow temporal types. Consumers needing temporal dtypes for Date
and DateTime convert after import or use the object exit.

### Python objects

Built directly on the CPython C API: result lists are preallocated once and
filled with `PyList_SET_ITEM`/`PyTuple_SET_ITEM` ownership transfer, the
raw list pointer is bound into a managed reference immediately so a panic
mid-fill drops a partially filled list instead of leaking it, and the
validity branch is hoisted out of the per-cell loop so non-nullable columns
run with no per-cell null check. Rows, columns, and single-column paths
share one cell constructor, so value policy cannot drift between them.

`JSON_SHARED_COLUMNS_API_VERSION = 1` identifies
`ColBatch.to_python_columns_with_json_shared`. It accepts the same options as
`to_python_columns` and returns the columns and the indexes of JSON-containing
columns with raw shared cells. It always reports JSON-containing columns with a
`FixedString` or `AggregateFunction` leaf. `JsonSharedScope` enables
thread-local tracking for that call, resets the mark after each column, and
restores the previous state when the call ends.

## Value policy

The binding's reason to exist. The values match the Python codec cell for
cell except where documented in `docs/rust-codec.mdx`.

- **Strings.** CPython's own UTF-8 decode is the validation. Only on
  failure does the fallback render the raw bytes as lowercase hex, matching
  the driver's String policy.
- **Temporals.** A per-column context resolves timezone policy once, not
  per cell. Naive columns are built by pure epoch arithmetic with no
  datetime parsing in the loop. Named non-UTC zones go through
  `datetime.fromtimestamp` for DST correctness. A batch decoded with
  `default_timezone` stamps that IANA zone on its Python materialization,
  and a timezone-less `DateTime`/`DateTime64` uses it as if the type named
  it. The batch installs the zone in a thread-local scope for the duration
  of each Python exit, so Dynamic and SharedVariant children resolved deep
  in a fill see it too. The schema, buffers, and Arrow export never change.
- **Aggregate states.** Exact serialized state `bytes`, uninterpreted. The
  Arrow exit exports them zero copy as LargeBinary.
- **Variant and Dynamic.** Intrinsic NULL becomes `None`, unambiguous
  alternatives use ordinary Python values, and alternatives sharing a
  Python type use `typed_variant`. The Arrow exit is the core's zero-copy
  dense union.
- **Everything else** is a direct `PyLong`, `PyFloat`, `PyBool`, or
  `PyBytes` constructor call, with wide integers built exactly from their
  little-endian buffers.

## Errors

One shared mapping from core errors:

| Native codec error | Python exception |
|---|---|
| unsupported type or serialization | `NotImplementedError`, named column where known |
| declared Variant member order mismatch with unsafe Python fallback | `clickhouse_connect.driver.exceptions.NotSupportedError` |
| invalid block layout or schema mismatch | `ValueError`, named column where known |
| unexpected EOF | `EOFError`, truncation is distinct and retryable |
| other IO | `RuntimeError` |

The driver translates encoding and decoding errors into `DataError` where applicable. It passes through the driver's `NotSupportedError`.

## Native TCP

`TCP_API_VERSION = 1` identifies `_ch_core.TcpConnection`. It wraps the
`ch-tcp-proto` engine from the same tag as `ch-core-rs`. The caller owns
the socket. Construction queues a client Hello. Send `take_output()` to
the peer, call `feed(data)` for each read, and call `finish()` at EOF.
Both return `(events, error)`. Process the events in order and check the
exception instance before treating the exchange as successful, even when
the last event was `EndOfStream`.

```python
TcpConnection(
    client_name, user, password="", database="", quota_key="",
    compression=False, max_block_bytes=1073741824, *,
    client_version_major=0, client_version_minor=0, os_user="", client_hostname="",
)
```

The caller supplies the client version and host identity. The Hello and the
ClientInfo for each query and insert carry the major and minor versions.
The engine sends a patch version of zero in ClientInfo. Pass a nonzero
version, because the server rejects distributed queries from version 0.0.
Each query and
insert also carries `os_user` and `client_hostname` in ClientInfo.
The engine checks these two strings when queuing a request. A value
longer than 64 KiB in UTF-8 raises `ValueError`. Create a new connection
to correct a value that exceeds this limit.

`query` and `insert` queue a request. Use `insert_data` to send Native blocks
while waiting for `InsertSchema` or while uploading. Use `finish_insert` to
send the terminator. The engine also accepts `finish_insert` in
`AwaitingInsertSchema` after it queues at least one block with `insert_data`.
An `EndOfStream` received before `InsertSchema` after early data puts the
engine in `Failed(InsertEndedBeforeSchema)`. `ping` queues a ping. Each
command makes its bytes available through `take_output`.
`settings` accepts `(name, value)` pairs or `(name, value, kind)` triples
in wire order. All items are strings. The kinds are `"important"`,
`"optional"`, and `"custom"`. Pairs use `"important"`. Pass custom values
as raw strings. The engine adds the wire quoting. `parameters` accepts
a list of string pairs in wire order.
`state` and `reusable` expose engine state. After the handshake, `revision`
is the effective revision, capped at 54460. `server_hello["revision"]`
is the server's advertised revision and can be higher. Both `revision` and
`server_hello` are `None` before the peer sends its Hello.
Pass `protocol_revision=connection.revision` when decoding block events.

`feed` and `insert_data` borrow immutable Python `bytes` while Rust runs
with the thread detached. They do not accept mutable buffers.
Only one caller can use a connection at a time. A concurrent call raises
`RuntimeError`. Close the socket if `feed`, `finish`, or `take_output`
raises. A failure while constructing their result poisons the connection.
It is no longer reusable, and later commands, `feed`, `finish`, and
`take_output` raise `RuntimeError`.

Each event is a `(kind, payload)` tuple.

| Kind | Payload |
|---|---|
| `ServerHello` | Dict with `server_name`, `version_major`, `version_minor`, `revision`, `effective_revision`, `timezone`, `display_name`, `version_patch` |
| `Data`, `Totals`, `Extremes` | Decompressed Native block as `bytes` |
| `InsertSchema` | `(block_bytes, [(name, raw_type_name), ...])`, or `(block_bytes, None)` with a returned schema decode error |
| `Progress` | `(read_rows, read_bytes, total_rows_to_read, written_rows, written_bytes, elapsed_ns)` |
| `ProfileInfo` | `(rows, blocks, bytes, applied_limit, rows_before_limit, unused_obsolete_field)` |
| `Exception` | `(code, name, message, stack_trace, has_nested, truncated)` |
| `Pong`, `EndOfStream` | `None` |

`InsertSchema` type names keep the exact text from the server.

The binding drops `Log`, `ProfileEvents`, and `TableColumns`. A server
`Exception` carries the class name from the wire. Check the connection state
for terminal failure. The engine exposes no terminal flag on the exception.
An `Exception` that is the first packet of a query sent with settings leaves
the connection failed, so the caller reconnects. The engine has no Cancel
packet. To stop a query early, close the socket and reconnect.

Commands raise `ValueError` for caller and state errors, including a short
`insert_data` block or a block whose `Variant` member order differs from the
received insert schema. `feed` and `finish` return engine errors with the events.
`feed` after protocol failure or closure returns `ValueError`. `finish` after
a failure returns the stored error again, and after closure returns no error.
A truncated exchange produces `EOFError`. Other wire errors produce
`RuntimeError`. Output allocation failure produces `MemoryError`.
Nested Native codec errors keep their type, including `NotImplementedError`
for unsupported serialization and `ValueError` for invalid layouts or
unsupported protocol revisions.

## Streaming pattern

A producer thread reads and decompresses the socket while a consumer thread
calls `StreamDecoder.feed`. Both make progress at once because neither
holds the GIL during its expensive part. The reference implementation is
the driver's `rustcodec.py`. The essentials of the protocol:

- Queue items are tagged data, error, or EOF, and the producer uses a
  timeout put-loop with a stop flag so it can never block forever on a full
  queue.
- `finish()` runs only after a clean EOF, so a transport error is never
  misread as a truncated stream.
- The response is closed rather than pooled on any failure, so a half-read
  connection never returns to the pool.
- Per-block batches accumulate as `Arc` wrappers and one `from_batches`
  merge at the end produces a result shape-identical to `decode_native`,
  so every exit works unchanged on streamed data.

## Compression

HTTP `Accept-Encoding` compression lives in the integration layer, upstream
of the Native decoder. For TCP, `ch-tcp-proto` handles ClickHouse
compressed-block framing. Block events always carry decompressed Native
bytes.
