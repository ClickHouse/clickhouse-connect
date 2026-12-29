"""Autogenerate comparison of ClickHouse table and column options."""

from __future__ import annotations

import heapq
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from graphlib import TopologicalSorter
from typing import Any

from alembic.autogenerate.api import AutogenContext
from alembic.autogenerate.compare import comparators
from alembic.operations import ops
from alembic.util import CommandError, DispatchPriority
from sqlalchemy import String, Table, bindparam, literal, text
from sqlalchemy.engine import Connection
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql.elements import TextClause

from clickhouse_connect.cc_sqlalchemy.alembic.operations import _ModifyClickHouseTableSettingsOp
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import (
    TableEngine,
    _render_engine_expr,
    _render_setting_value,
    _render_summing_columns,
)
from clickhouse_connect.cc_sqlalchemy.inspector import _CATALOG_LIMIT, _database_name, with_internal_query_formats
from clickhouse_connect.cc_sqlalchemy.sql import full_table
from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import ClickHouseDDLHelper
from clickhouse_connect.cc_sqlalchemy.sql.preparer import literal_dialect
from clickhouse_connect.cc_sqlalchemy.sql.sqlparse import split_top_level, walk_sql
from clickhouse_connect.driver.binding import _format_identifier, _skip_quoted_token
from clickhouse_connect.driver.common import unescape_identifier
from clickhouse_connect.driver.parser import parse_callable

__all__ = ["COMPARE_TABLE_OPTIONS_OPT", "TableOptionDrift", "UnsupportedTableChangeError"]

logger = logging.getLogger("alembic.autogenerate.compare.clickhouse_table_options")

COMPARE_TABLE_OPTIONS_OPT = "clickhousedb_compare_table_options"
_KEY_CLAUSES = ("order_by", "partition_by", "primary_key", "sample_by", "ttl")
_COLUMN_OPTIONS = ("codec", "ttl", "alias", "materialized")
_COLUMN_OPTION_FIELDS = {
    "codec": "codec_expression",
    "ttl": "ttl_expression",
    "alias": "default_expression",
    "materialized": "default_expression",
}
# Replication paths are deployment facts, not schema, and Cloud rewrites them.
_DEPLOYMENT_ARGS = frozenset({"zk_path", "replica"})
_ENGINE_FAMILY_PREFIXES = ("Shared", "Replicated")
# MergeTreeSettings::isReadonlySetting at server v26.6.1.1193-stable: fixed at CREATE, MODIFY SETTING is refused.
_READONLY_SETTINGS = frozenset(
    {
        "index_granularity",
        "index_granularity_bytes",
        "enable_mixed_granularity_parts",
        "add_minmax_index_for_numeric_columns",
        "add_minmax_index_for_string_columns",
        "add_minmax_index_for_temporal_columns",
        "add_minmax_index_for_block_number_column",
        "add_minmax_index_for_block_offset_column",
        "table_disk",
        "allow_tuple_element_aggregation",
        "share_nested_offsets",
    }
)

_Difference = tuple[str, str | None, str | None]
# The last item is the server error that prevented normalization.
_ColumnDifference = tuple[str, str | None, str | None, str | None]


@dataclass(frozen=True)
class TableOptionDrift:
    """One table or column option whose declared value differs from the server."""

    table_name: str
    schema: str | None
    option: str
    reflected: str | None
    declared: str | None
    unverified_reason: str | None = None
    """Server error that prevented normalization, or None when the difference was verified."""

    @property
    def qualified_name(self) -> str:
        return full_table(self.table_name, self.schema)


class UnsupportedTableChangeError(CommandError):
    """Autogenerate found option changes requiring an explicit migration."""

    def __init__(self, drifts: Sequence[TableOptionDrift]) -> None:
        if not drifts:
            raise ValueError("UnsupportedTableChangeError requires at least one drift")
        self.drifts = tuple(drifts)
        super().__init__(self._format(self.drifts))

    @staticmethod
    def _format(drifts: Sequence[TableOptionDrift]) -> str:
        option_kind = "table or column options" if any(drift.option.startswith("column ") for drift in drifts) else "table options"
        reasons = list(dict.fromkeys(drift.unverified_reason for drift in drifts if drift.unverified_reason))
        verified = " or could not be verified" if reasons else ""
        lines = [
            f"Table {drifts[0].qualified_name} declares {option_kind} that differ from the server{verified}; "
            "automatic migration is unsupported:"
        ]
        lines.extend(
            f"  {drift.option}: server {drift.reflected!r}, model {drift.declared!r}{' (unverified)' if drift.unverified_reason else ''}"
            for drift in drifts
        )
        if reasons:
            lines.append(
                f"The server could not normalize the unverified options ({', '.join(reasons)}), so they were compared as text. "
                "Run autogenerate as a user with readonly=2 and the CREATE TEMPORARY TABLE grant, "
                "or declare each option exactly as the server stores it."
            )
        lines.append(
            "Revert the model, or write an explicit migration for these changes. "
            f"Pass {COMPARE_TABLE_OPTIONS_OPT}=False to context.configure() to skip this check."
        )
        return "\n".join(lines)


def _table_engine(table: Table) -> TableEngine | None:
    engine = getattr(table, "engine", None) or ClickHouseDDLHelper.get_option(table, "engine")
    return engine if isinstance(engine, TableEngine) else None


def _engine_family(name: str) -> str:
    for prefix in _ENGINE_FAMILY_PREFIXES:
        if name.startswith(prefix) and len(name) > len(prefix):
            name = name[len(prefix) :]
    return name


def _declared_clause(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (tuple, list)):
        return "(" + ",".join(_render_engine_expr(item) for item in value) + ")"
    return _render_engine_expr(value)


def normalize_expression(expression: str) -> str:
    """Normalize engine clause spacing and identifier quoting without joining SQL tokens."""
    chars: list[str] = []
    pos = 0
    while pos < len(expression):
        char = expression[pos]
        if expression.startswith(("--", "//", "/*"), pos) or (char == "#" and expression[pos + 1 : pos + 2] in (" ", "!")):
            return expression
        if char in ("'", '"', "`"):
            end = _skip_quoted_token(expression, pos, char)
            if end == -1:
                return expression
            token = expression[pos:end]
            if char == "`":
                if any(match.group(1) not in ("\\", "`") for match in re.finditer(r"\\(.)", token, re.DOTALL)):
                    return expression
                identifier = unescape_identifier(token)
                # Keep punctuation and keyword literals distinct from bare identifiers.
                token = (
                    identifier
                    if re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", identifier)
                    and identifier.upper() not in {"NULL", "TRUE", "FALSE"}
                    and not any(char.isalnum() or char in "_$'\"`" for char in expression[pos - 1 : pos] + expression[end : end + 1])
                    else _format_identifier(identifier)
                )
            chars.append(token)
            pos = end
            continue
        elif char.isspace():
            end = pos + 1
            while end < len(expression) and expression[end].isspace():
                end += 1
            if chars and end < len(expression):
                previous = chars[-1][-1]
                following = expression[end]
                if (
                    (previous.isalnum() or previous in "_'\"`")
                    and (following.isalnum() or following in "_'\"`")
                    or previous in "+-*/%=<>!|&^:?.~"
                    and following in "+-*/%=<>!|&^:?.~"
                    or "." in (previous, following)
                ):
                    chars.append(" ")
            pos = end
            continue
        else:
            chars.append(char)
        pos += 1
    normalized = "".join(chars)
    if normalized == "()":
        return "tuple()"
    return _unwrap_single(normalized)


def _unwrap_single(expression: str) -> str:
    # (a) and a are the same key, (a, b) is a tuple and stays wrapped.
    while expression.startswith("(") and expression.endswith(")"):
        for index, char, depth in walk_sql(expression):
            if char == ")" and depth == 0 and index != len(expression) - 1:
                return expression
        inner = expression[1:-1]
        if not inner or len(split_top_level(inner)) != 1:
            return expression
        expression = inner
    return expression


def _server_normalized(connection: Any, expressions: Sequence[str], *, ttl: bool = False) -> list[str] | None:
    """Ask the server to format each expression, or None when it cannot."""
    if connection is None:
        return None
    prefix = "ALTER TABLE t MODIFY TTL " if ttl else "SELECT "
    columns = ", ".join(f"formatQuerySingleLine(concat('{prefix}', :expr{index}))" for index in range(len(expressions)))
    statement = text(f"SELECT {columns}").bindparams(*(bindparam(f"expr{index}", type_=String()) for index in range(len(expressions))))
    try:
        row = connection.execute(
            with_internal_query_formats(statement), {f"expr{index}": value for index, value in enumerate(expressions)}
        ).fetchone()
    except SQLAlchemyError as ex:
        logger.warning("Server could not normalize engine expressions %r, comparing them textually: %s", list(expressions), ex)
        return None
    if row is None:
        return None
    return [normalize_expression(str(value)) for value in row]


def _server_settings(connection: Any, names: Sequence[str]) -> dict[str, tuple[str, str]]:
    """Return MergeTree setting defaults and types."""
    if connection is None or not names:
        return {}
    statement = text("SELECT name, value, type FROM system.merge_tree_settings WHERE name IN :names" + _CATALOG_LIMIT).bindparams(
        bindparam("names", type_=String(), expanding=True)
    )
    try:
        rows = connection.execute(with_internal_query_formats(statement), {"names": list(names)}).fetchall()
    except SQLAlchemyError as ex:
        logger.warning("Could not read server defaults for settings %r: %s", list(names), ex)
        return {}
    return {row.name: (row.value, row.type) for row in rows}


def _coerce_setting_value(value: Any, setting_type: str | None = None) -> Any:
    if setting_type is None:
        return value
    if setting_type == "String":
        return str(value)
    if setting_type == "Bool":
        return {"0": False, "1": True, "false": False, "true": True}.get(value.lower(), value) if isinstance(value, str) else value
    if setting_type not in {
        "Float",
        "Int64",
        "UInt32",
        "UInt64",
        "Seconds",
        "Milliseconds",
        "UInt64Auto",
        "NonZeroUInt64",
    }:
        return value
    if isinstance(value, str):
        try:
            number = Decimal(value)
        except InvalidOperation:
            return value
        if number.is_finite():
            return int(number) if number == number.to_integral_value() else float(number)
    return value


def _expressions_match(connection: Any, declared: str, reflected: str, *, ttl: bool = False) -> bool:
    if normalize_expression(declared) == normalize_expression(reflected):
        return True
    formatted = _server_normalized(connection, (declared, reflected), ttl=ttl)
    return formatted is not None and formatted[0] == formatted[1]


def _grouping_matches(connection: Connection, declared: str, reflected: str) -> bool:
    def without_parens(sql: str) -> str:
        parens = {index for index, char, _ in walk_sql(sql) if char in "()"}
        return normalize_expression("".join(" " if index in parens else char for index, char in enumerate(sql)))

    if without_parens(declared) != without_parens(reflected):
        return False
    # The AST omits redundant parentheses but keeps operator grouping.
    execution_options = with_internal_query_formats(text("")).get_execution_options()
    try:
        # LIMIT and FORMAT belong to the inner SELECT and stop the driver from appending them.
        left, right = (
            connection.exec_driver_sql(
                f"EXPLAIN AST SELECT {sql.replace('%', '%%')}\nLIMIT 1 FORMAT TabSeparated", execution_options=execution_options
            ).fetchall()
            for sql in (declared, reflected)
        )
    except SQLAlchemyError as ex:
        logger.warning("Server could not normalize column expressions %r and %r, comparing them textually: %s", declared, reflected, ex)
        return False
    return bool(left) and left == right


def _server_error_name(ex: SQLAlchemyError) -> str:
    orig = getattr(ex, "orig", None)
    name, code = getattr(orig, "name", None), getattr(orig, "code", None)
    if name and code is not None:
        return f"{name}, code {code}"
    return str(name or code or type(orig or ex).__name__)


def _describe_column_options(connection: Connection, structure: Sequence[str]) -> tuple[dict[str, dict[str, str | None]], str | None]:
    """Normalize column expressions and codec defaults, returning the server error name on failure."""
    statement = text("DESCRIBE TABLE format(TSV, :structure, '')").bindparams(bindparam("structure", type_=String()))
    try:
        rows = connection.execute(with_internal_query_formats(statement), {"structure": ", ".join(structure)}).mappings()
        return {row["name"]: {field: row.get(field) for field in _COLUMN_OPTION_FIELDS.values()} for row in rows}, None
    except SQLAlchemyError as ex:
        logger.warning("Server could not normalize column options, comparing them textually: %s", ex)
        return {}, _server_error_name(ex)


def _column_option_text(value: Any, name: str, dialect: Dialect, *, reflected: bool) -> str | None:
    if value is None:
        return None
    if name == "codec":
        return value if isinstance(value, str) else ", ".join(str(item) for item in value)
    if reflected:
        return value.text if isinstance(value, TextClause) else str(value)
    clause = literal(value, type_=String()) if isinstance(value, str) else value
    return str(clause.compile(dialect=dialect, compile_kwargs={"literal_binds": True, "include_table": False}))


def _compare_column_options(
    context: AutogenContext,
    schema: str | None,
    table_name: str,
    declared: Table,
    reflected: Table,
) -> list[_ColumnDifference]:
    reflected_columns = {column.name: column for column in reflected.columns}
    source_columns = {column.name: column for column in declared.columns} | reflected_columns
    connection = context.connection
    dialect = literal_dialect(context.dialect)
    differences: list[tuple[_Difference, tuple[str, str, str] | None]] = []
    definitions: list[str] = []
    synthetic_index = 0
    for column in declared.columns:
        previous = reflected_columns.get(column.name)
        if column.system or previous is None:
            continue
        values = {option: ClickHouseDDLHelper.get_option(column, option) for option in _COLUMN_OPTIONS}
        previous_values = {option: ClickHouseDDLHelper.get_option(previous, option) for option in _COLUMN_OPTIONS}
        if values["materialized"] is not None:
            values["alias"] = None
        if not any(values[option] is not None or previous_values[option] is not None for option in _COLUMN_OPTIONS):
            continue
        if not context.run_name_filters(previous.name, "column", {"table_name": table_name, "schema_name": schema}):
            continue
        if not context.run_object_filters(column, column.name, "column", False, previous):
            continue
        pending: dict[str, tuple[str, str]] = {}
        column_label = f"column {_format_identifier(column.name)}"
        for option, value in values.items():
            declared_text = _column_option_text(value, option, dialect, reflected=False)
            reflected_text = _column_option_text(previous_values[option], option, dialect, reflected=True)
            label = f"{column_label} {option}"
            if declared_text is None or reflected_text is None:
                if declared_text != reflected_text:
                    differences.append(((label, reflected_text, declared_text), None))
            elif normalize_expression(declared_text) != normalize_expression(reflected_text):
                if connection is None:
                    differences.append(((label, reflected_text, declared_text), None))
                else:
                    pending[option] = (declared_text, reflected_text)
        if not pending:
            continue

        names: list[str] = []
        column_types = (ClickHouseDDLHelper.effective_column_type(column), previous.type)
        for side, column_type in enumerate(column_types):
            name = f"_alembic_column_{synthetic_index}"
            while name in source_columns:
                synthetic_index += 1
                name = f"_alembic_column_{synthetic_index}"
            synthetic_index += 1
            names.append(name)
            clauses = [f"{name} {column_type.compile(dialect=dialect)}"]
            for option in ("alias", "materialized", "codec", "ttl"):
                if option in pending:
                    expression = pending[option][side]
                    clauses.append(f"CODEC({expression})" if option == "codec" else f"{option.upper()} {expression}\n")
            definitions.append(" ".join(clauses))
        for option, (declared_text, reflected_text) in pending.items():
            differences.append(((f"{column_label} {option}", reflected_text, declared_text), (names[0], names[1], option)))

    normalized: dict[str, dict[str, str | None]] = {}
    error = None
    if definitions and connection is not None:
        # Expressions can reference columns by their original names.
        structure = [
            f"{_format_identifier(name)} {ClickHouseDDLHelper.effective_column_type(column).compile(dialect=dialect)}"
            for name, column in source_columns.items()
        ]
        normalized, error = _describe_column_options(connection, structure + definitions)
    drifts: list[_ColumnDifference] = []
    for difference, keys in differences:
        if keys is not None and connection is not None:
            declared_name, reflected_name, option = keys
            field = _COLUMN_OPTION_FIELDS[option]
            left = normalized.get(declared_name, {}).get(field)
            right = normalized.get(reflected_name, {}).get(field)
            if left and right:
                if normalize_expression(left) == normalize_expression(right):
                    continue
                if option != "codec" and _grouping_matches(connection, left, right):
                    continue
        drifts.append((*difference, error if keys is not None else None))
    return drifts


def _positional_arg_names(engine: TableEngine) -> list[str]:
    return [arg_name for arg_name in type(engine).arg_names if arg_name not in _DEPLOYMENT_ARGS]


def _string_literal_value(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    if not value.startswith("'") or _skip_quoted_token(value, 0, "'") != len(value):
        return None
    # ReadHelpers::parseComplexEscapeSequence at server v26.6.1.1193-stable.
    escapes = {"a": "\a", "b": "\b", "e": "\x1b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v", "0": "\0"}
    decoded = bytearray()
    for match in re.finditer(r"\\x[0-9A-Fa-f]{2}|\\.|''|.", value[1:-1], re.DOTALL):
        token = match.group()
        if token.startswith("\\"):
            escape = token[1:]
            if len(escape) == 3 and escape.startswith("x"):
                decoded.append(int(escape[1:], 16))
                continue
            if escape == "x":
                return None
            if escape == "N":
                continue
            token = escapes.get(escape, escape)
            if token not in "\\'\"`/=" and ord(token) >= 32:
                decoded.extend(b"\\")
        elif token == "''":
            token = "'"
        decoded.extend(token.encode("utf-8"))
    try:
        return decoded.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _compare_engine_args(connection: Any, declared: TableEngine, reflected: TableEngine) -> list[_Difference]:
    # Pair by position so ReplicatedReplacingMergeTree(ver) lines up with reflected ReplacingMergeTree(version).
    declared_names = _positional_arg_names(declared)
    reflected_names = _positional_arg_names(reflected)
    reflected_args = dict(zip(type(reflected).arg_names, parse_callable(reflected.full_engine)[1]))
    drifts: list[_Difference] = []
    for index in range(max(len(declared_names), len(reflected_names))):
        declared_name = declared_names[index] if index < len(declared_names) else None
        reflected_name = reflected_names[index] if index < len(reflected_names) else None
        declared_value = declared._orig_kwargs.get(declared_name) if declared_name else None
        reflected_value = reflected_args.get(reflected_name) if reflected_name else None
        if declared_value is None and reflected_value is None:
            continue
        if declared_name == "columns":
            declared_text = _render_summing_columns(declared_value)
        else:
            declared_text = _declared_clause(declared_value)
        reflected_text = None if reflected_value is None else str(reflected_value)
        declared_literal = _string_literal_value(declared_text)
        if declared_literal is not None:
            declared_text = declared_literal
        reflected_literal = _string_literal_value(reflected_text)
        if reflected_literal is not None:
            reflected_text = reflected_literal
            matches = declared_text == reflected_text
        else:
            matches = (
                declared_text is not None and reflected_text is not None and _expressions_match(connection, declared_text, reflected_text)
            )
        if not matches:
            drifts.append((declared_name or reflected_name or "engine", reflected_text, declared_text))
    return drifts


def _key_clauses(engine: TableEngine, render: bool) -> dict[str, str | None]:
    values: dict[str, str | None] = {}
    for clause in _KEY_CLAUSES:
        if clause not in engine.eng_params:
            continue
        value = engine._orig_kwargs.get(clause)
        values[clause] = _declared_clause(value) if render else (None if value is None else str(value))
    # The server omits PRIMARY KEY when it equals ORDER BY, and ORDER BY defaults to PRIMARY KEY.
    if "primary_key" in values and "order_by" in values:
        values["primary_key"] = values["primary_key"] or values["order_by"]
        values["order_by"] = values["order_by"] or values["primary_key"]
    return values


def _compare_key_clauses(connection: Any, declared: TableEngine, reflected: TableEngine) -> list[_Difference]:
    declared_values = _key_clauses(declared, render=True)
    reflected_values = _key_clauses(reflected, render=False)
    drifts: list[_Difference] = []
    for clause, declared_text in declared_values.items():
        reflected_text = reflected_values.get(clause)
        if declared_text is None and reflected_text is None:
            continue
        if (
            declared_text is None
            or reflected_text is None
            or not _expressions_match(connection, declared_text, reflected_text, ttl=clause == "ttl")
        ):
            drifts.append((clause, reflected_text, declared_text))
    return drifts


def _changed_settings(
    connection: Any, declared: TableEngine, reflected: TableEngine
) -> tuple[dict[str, Any], dict[str, Any], list[_Difference]]:
    # engine_full lists only settings set at CREATE, so a declared default is resolved against the server defaults.
    server_settings = _server_settings(connection, list(declared.settings))
    changed: dict[str, Any] = {}
    existing: dict[str, Any] = {}
    readonly: list[_Difference] = []
    for name, value in declared.settings.items():
        reflected_value = reflected.settings.get(name)
        default, setting_type = server_settings.get(name, (None, None))
        effective = default if reflected_value is None else reflected_value
        effective = _coerce_setting_value(effective, setting_type)
        if effective is not None and effective == _coerce_setting_value(value, setting_type):
            continue
        if name in _READONLY_SETTINGS:
            readonly.append(
                (f"settings.{name}", None if effective is None else _render_setting_value(effective), _render_setting_value(value))
            )
            continue
        changed[name] = value
        existing[name] = None if reflected_value is None else _coerce_setting_value(reflected_value, setting_type)
    return changed, existing, readonly


@comparators.dispatch_for("table", qualifier="clickhousedb")
def _compare_table_options(
    autogen_context: AutogenContext,
    modify_table_ops: ops.ModifyTableOps,
    schema: str | None,
    table_name: str,
    conn_table: Table | None,
    metadata_table: Table | None,
) -> None:
    """Refuse unsupported drift and emit settings changes as MODIFY SETTING ops."""
    if conn_table is None or metadata_table is None or not autogen_context.opts.get(COMPARE_TABLE_OPTIONS_OPT, True):
        return
    if ClickHouseDDLHelper.is_dictionary(metadata_table) or ClickHouseDDLHelper.is_dictionary(conn_table):
        return
    declared = _table_engine(metadata_table)
    differences: list[_Difference] = []
    changed: dict[str, Any] = {}
    existing: dict[str, Any] = {}
    if declared is not None:
        reflected = _table_engine(conn_table)
        connection = autogen_context.connection
        if reflected is None or _engine_family(reflected.name) != _engine_family(declared.name):
            differences.append(("engine", reflected.name if reflected else None, declared.name))
        else:
            changed, existing, readonly = _changed_settings(connection, declared, reflected)
            differences.extend(_compare_engine_args(connection, declared, reflected))
            differences.extend(_compare_key_clauses(connection, declared, reflected))
            differences.extend(readonly)
    drifts = [TableOptionDrift(table_name, schema, *difference) for difference in differences]
    if not ClickHouseDDLHelper.get_option(conn_table, "table_type"):
        column_differences = _compare_column_options(autogen_context, schema, table_name, metadata_table, conn_table)
        drifts.extend(TableOptionDrift(table_name, schema, *difference) for difference in column_differences)
    if drifts:
        raise UnsupportedTableChangeError(drifts)
    if changed:
        logger.info("Detected changed table settings on %r", table_name)
        modify_table_ops.ops.append(_ModifyClickHouseTableSettingsOp(table_name, changed, schema=schema, existing_settings=existing))


@comparators.dispatch_for("schema", qualifier="clickhousedb", priority=DispatchPriority.LAST)
def _order_table_drops(context: AutogenContext, upgrade_ops: ops.UpgradeOps, _schemas: set[str | None]) -> None:
    drops = {index: op for index, op in enumerate(upgrade_ops.ops) if isinstance(op, ops.DropTableOp)}
    if len(drops) < 2:
        return
    connection = context.connection
    assert connection is not None
    default_database = _database_name(connection, None)
    positions = {(drop.schema or default_database, drop.table_name): index for index, drop in drops.items()}
    statement = text(
        "SELECT database, name, loading_dependent_database, loading_dependent_table "
        "FROM system.tables WHERE database IN :databases AND notEmpty(loading_dependent_table)" + _CATALOG_LIMIT
    ).bindparams(bindparam("databases", type_=String(), expanding=True))
    databases = sorted({database for database, _ in positions})
    dependencies: dict[int, set[int]] = {index: set() for index in drops}
    for row in connection.execute(with_internal_query_formats(statement), {"databases": databases}):
        source = positions.get((row.database, row.name))
        if source is None:
            continue
        for dependent in zip(row.loading_dependent_database, row.loading_dependent_table):
            if dependent in positions:
                dependencies[source].add(positions[dependent])

    sorter = TopologicalSorter(dependencies)
    sorter.prepare()
    ready = list(sorter.get_ready())
    heapq.heapify(ready)
    for slot in drops:
        index = heapq.heappop(ready)
        upgrade_ops.ops[slot] = drops[index]
        sorter.done(index)
        for index in sorter.get_ready():
            heapq.heappush(ready, index)
