"""Prepare a TCP insert and check the schema when the upload waits for it.

A fresh DESCRIBE lets the upload send data and finish while reading the schema.

Never retry an insert. On success report only written_rows and query_id.
Count rows sent for written_rows.
Set context.protocol_revision before build_insert or starting the producer.
Reset the revision for the current transport when reusing a context.
Clear context.insert_exception before upload and when raising it.
Close the connection on a schema mismatch or a serialization failure.
On serialization failure, raise the recorded error without sending the upload terminator.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Sequence

from clickhouse_connect.driver._backend.tcpcommon import queue_query
from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.exceptions import NotSupportedError, ProgrammingError
from clickhouse_connect.driver.insert import InsertContext
from clickhouse_connect.driver.rustcodec import _contains_geometry_type


def check_geometry_insert(context: InsertContext, *, geometry_collection: bool) -> None:
    if geometry_collection and any(_contains_geometry_type(ch_type) for ch_type in context.column_types):
        context.data = None
        raise NotSupportedError(
            "The TCP interface does not support Geometry inserts on ClickHouse 27.1 or later until "
            'clickhouse-connect-core supports the 8-member Geometry layout. Use the HTTP interface with native_codec="python" or "rust".'
        )


def insert_statement(context: InsertContext) -> str:
    columns = ", ".join(quote_identifier(name) for name in context.column_names)
    return f"INSERT INTO {context.table} ({columns}) FORMAT Native"


def validate_insert_schema(context: InsertContext, schema: Sequence[tuple[str, str]]) -> None:
    requested = Counter(context.column_names)
    offered = Counter(name for name, _ in schema)
    missing = requested.keys() - offered.keys()
    unexpected = offered.keys() - requested.keys()
    requested_duplicates = sorted(name for name, count in requested.items() if count > 1)
    server_duplicates = sorted(name for name, count in offered.items() if count > 1)
    if missing or unexpected or requested_duplicates or server_duplicates:
        raise ProgrammingError(
            f"Insert schema mismatch: missing columns {sorted(missing)}, unexpected columns {sorted(unexpected)}, "
            f"duplicate columns in context {requested_duplicates}, duplicate columns in server schema {server_duplicates}"
        )


def queue_insert_write(write: Callable[..., None], *args: bytes) -> bool:
    try:
        queue_query(write, *args)
    except ProgrammingError as ex:
        # API 1 reports a pending server packet through InvalidState.
        if str(ex).partition(" while in state ")[0] not in (
            "cannot send INSERT data while a non-telemetry server packet is queued or partly received",
            "cannot finish INSERT while a non-telemetry server packet is queued or partly received",
        ):
            raise
        return False
    return True
