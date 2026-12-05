"""Prepare a TCP insert and check the server's insert schema.

Never retry an insert. On success report only written_rows and query_id.
Count rows sent for written_rows.
Set context.protocol_revision before build_insert or starting the producer.
Reset the revision for the current transport when reusing a context.
Clear context.insert_exception before upload and when raising it.
Close the connection on a schema mismatch or a serialization failure.
On serialization failure, raise the recorded error without sending the upload terminator.
"""

from collections import Counter
from collections.abc import Sequence

from clickhouse_connect.driver.binding import quote_identifier
from clickhouse_connect.driver.exceptions import ProgrammingError
from clickhouse_connect.driver.insert import InsertContext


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
