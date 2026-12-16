"""Autogenerate comparison of ClickHouse databases, views, materialized views and SQL functions."""

from __future__ import annotations

import heapq
import logging
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field, replace
from graphlib import CycleError, TopologicalSorter
from itertools import islice
from typing import Any, cast
from uuid import uuid4

from alembic import util
from alembic.autogenerate import render
from alembic.autogenerate.api import AutogenContext
from alembic.autogenerate.compare import comparators
from alembic.operations import Operations, ops
from alembic.util import CommandError, DispatchPriority
from sqlalchemy import Column, String, bindparam, text
from sqlalchemy.engine import Connection, Dialect
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.types import TypeEngine

from clickhouse_connect.cc_sqlalchemy.alembic.operations import (
    CreateClickHouseDatabaseOp,
    CreateClickHouseDictionaryOp,
    CreateClickHouseFunctionOp,
    CreateClickHouseMaterializedViewOp,
    CreateClickHouseViewOp,
    DropClickHouseDatabaseOp,
    DropClickHouseDictionaryOp,
    DropClickHouseFunctionOp,
    DropClickHouseMaterializedViewOp,
    DropClickHouseViewOp,
    ModifyClickHouseDatabaseCommentOp,
    ModifyClickHouseMaterializedViewQueryOp,
    ModifyClickHouseMaterializedViewRefreshOp,
    ModifyClickHouseViewSQLSecurityOp,
    _literal_execute_op,
    _StoredViewDefault,
    _view_identifier,
)
from clickhouse_connect.cc_sqlalchemy.alembic.projections import _function_names, _normalize_ast_function, _normalize_function_names
from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name
from clickhouse_connect.cc_sqlalchemy.ddl.entity import (
    _ENTITY_INFO_KEY,
    ClickHouseDatabase,
    ClickHouseEntity,
    ClickHouseFunction,
    ClickHouseMaterializedView,
    ClickHouseView,
    _entities_match,
    _entity_key,
    _EntityKey,
    _normalize_sql_security,
)
from clickhouse_connect.cc_sqlalchemy.ddl.refresh import ClickHouseRefresh
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import _parse_settings_clause
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.cc_sqlalchemy.inspector import (
    _CATALOG_LIMIT,
    VIEW_ENGINE_KINDS,
    _database_name,
    get_columns,
    with_internal_query_formats,
)
from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import ClickHouseDDLHelper, column_specification
from clickhouse_connect.cc_sqlalchemy.sql.preparer import literal_dialect
from clickhouse_connect.cc_sqlalchemy.sql.sqlparse import find_top_level_clause, split_top_level
from clickhouse_connect.driver.binding import (
    _SQL_TOKEN_CLOSE_PAREN,
    _SQL_TOKEN_INVALID,
    _SQL_TOKEN_OPEN_PAREN,
    _SQL_TOKEN_WORD,
    _SQL_TRIVIA,
    _decode_ch_string_literal,
    _next_sql_token,
    _SqlScanState,
    format_str,
    quote_identifier,
)
from clickhouse_connect.driver.common import unescape_identifier
from clickhouse_connect.driver.exceptions import Error

logger: logging.Logger = logging.getLogger("alembic.autogenerate.compare.clickhouse_entities")

COMPARE_ENTITIES_OPT = "clickhousedb_compare_entities"
DROP_UNDECLARED_VIEWS_OPT = "clickhousedb_drop_undeclared_views"
DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT = "clickhousedb_drop_undeclared_materialized_views"
DROP_UNDECLARED_DATABASES_OPT = "clickhousedb_drop_undeclared_databases"
DROP_UNDECLARED_FUNCTIONS_OPT = "clickhousedb_drop_undeclared_functions"
ENTITY_SCRATCH_VIEWS_OPT = "clickhousedb_entity_scratch_views"

_DATABASE_DROP_ADVICE = f"Limit database drops with schema filters or pass {DROP_UNDECLARED_DATABASES_OPT}=False to context.configure()."

_SCRATCH_PREFIX = "_cc_scratch_"
_SYSTEM_DATABASES = frozenset({"system", "information_schema", "INFORMATION_SCHEMA"})
_AST_CALL = re.compile(r"^\s*Function (.*?)(?: \(alias |\s+\(children |$)")
_INTERNAL_EXEC_OPTIONS = with_internal_query_formats(text("")).get_execution_options()
_MV_HEAD_SUFFIXES = {
    "AS": re.compile(r"\s+(?:(?:SELECT|WITH|FROM)\b|\()", re.IGNORECASE),
    "ENGINE": re.compile(r"\s*="),
    "DEFINER": re.compile(r"\s*="),
    "SQL": re.compile(r"\s+SECURITY\b", re.IGNORECASE),
    "COMMENT": re.compile(r"\s+'"),
}
_SQL_SECURITY_SUFFIX = re.compile(r"\s+SQL\s+SECURITY\b", re.IGNORECASE)


class EntityComparisonError(CommandError):
    """A ClickHouse entity cannot be compared or restored."""

    def __init__(
        self,
        kind: str,
        name: str | None,
        schema: str | None,
        declared: ClickHouseEntity | ClickHouseDatabase | None,
        reflected: ClickHouseEntity | ClickHouseDatabase | None,
        reason: str,
        *,
        advice: str | None = None,
    ) -> None:
        self.kind = kind
        self.name = name
        self.schema = schema
        self.declared = declared
        self.reflected = reflected
        self.reason = reason
        target = _view_identifier(name, schema) if name is not None else schema or "catalog"
        if advice is None:
            advice = f"Write an explicit migration or pass {COMPARE_ENTITIES_OPT}=False to context.configure()."
        self.advice = advice
        super().__init__(f"Cannot compare ClickHouse {kind} {target}: {reason}. {self.advice}")


class _ReplayDatabaseCheck(ops.OpContainer):
    """Check the database before downgrade operations."""

    def __init__(self, database: str, *, downgrade: bool = False) -> None:
        super().__init__([])
        self.database = database
        self.downgrade = downgrade

    def reverse(self) -> _ReplayDatabaseCheck:
        return _ReplayDatabaseCheck(self.database, downgrade=not self.downgrade)

    @property
    def sql(self) -> str:
        expected = self.database.encode("utf-8").hex().upper()
        message = format_str(
            f"Run this revision in the database where it was generated ({self.database!r}). Its ClickHouse downgrade is database-specific."
        )
        # SQLAlchemy text() treats colons inside string literals as bind markers.
        message = message.replace(":", r"\x3a")
        return f"SELECT throwIf(hex(currentDatabase()) != '{expected}', {message})"


@render.renderers.dispatch_for(_ReplayDatabaseCheck)
def _render_replay_database_check(context: AutogenContext, op: _ReplayDatabaseCheck) -> list[str]:
    return render.render_op(context, ops.ExecuteSQLOp(op.sql)) if op.downgrade else []


@Operations.implementation_for(_ReplayDatabaseCheck)
def _check_replay_database(operations: Operations, op: _ReplayDatabaseCheck) -> None:
    if op.downgrade:
        operations.execute(op.sql)


@dataclass(frozen=True)
class _ViewRow:
    select: str
    create_query: str
    definer: str
    engine: str = "View"
    comment: str = ""


@dataclass(frozen=True)
class _ViewHead:
    mode: str | None
    definer: str | None
    columns: str | None
    target: tuple[str | None, str] | None
    engine: str | None
    refresh: str | None
    has_comment: bool


@dataclass
class _ComparisonState:
    database: str | None = None
    current_user: str | None = None
    views: dict[str, dict[str, _ViewRow]] = field(default_factory=dict)
    functions: dict[str, str] | None = None
    columns: dict[tuple[str, str], tuple[Column[Any], ...]] = field(default_factory=dict)


def _comparison_state(context: AutogenContext) -> _ComparisonState:
    state = getattr(context, "_clickhouse_entity_comparison", None)
    if state is None:
        state = _ComparisonState()
        context._clickhouse_entity_comparison = state  # type: ignore[attr-defined] # AutogenContext supports extension state.
    return cast(_ComparisonState, state)


def _view_catalog(
    connection: Connection, state: _ComparisonState, database: str, schema: str | None, *, kind: str = "view"
) -> dict[str, _ViewRow]:
    if database not in state.views:
        statement = text(
            "SELECT name, as_select, create_table_query, definer, engine, comment FROM system.tables "
            "WHERE database = :database AND engine IN ('View', 'MaterializedView') AND NOT startsWith(name, '_cc_scratch_')"
            + _CATALOG_LIMIT
        ).bindparams(bindparam("database", type_=String()))
        try:
            state.views[database] = {
                row.name: _ViewRow(row.as_select, row.create_table_query, row.definer, row.engine, row.comment)
                for row in connection.execute(with_internal_query_formats(statement), {"database": database})
            }
        except SQLAlchemyError as ex:
            raise EntityComparisonError(kind, None, schema, None, None, f"cannot read view catalog: {ex}") from ex
    return state.views[database]


def _function_catalog(connection: Connection, state: _ComparisonState) -> dict[str, str]:
    if state.functions is None:
        statement = text("SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined'" + _CATALOG_LIMIT)
        try:
            state.functions = {row.name: row.create_query for row in connection.execute(with_internal_query_formats(statement))}
        except SQLAlchemyError as ex:
            raise EntityComparisonError("function", None, None, None, None, f"cannot read SQL function catalog: {ex}") from ex
    return state.functions


def _tokens(sql: str) -> Iterator[tuple[int, int, int]]:
    index = 0
    scan_state = _SqlScanState({})
    while index < len(sql):
        kind, end = _next_sql_token(sql, index, scan_state)
        if kind == _SQL_TOKEN_INVALID:
            raise ValueError("cannot tokenize SQL")
        if kind not in _SQL_TRIVIA:
            yield kind, index, end
        index = end


def _qualified_identifier(sql: str) -> tuple[str | None, str]:
    parts = [sql[start:end] for _, start, end in _tokens(sql)]
    if len(parts) == 1:
        return None, unescape_identifier(parts[0])
    if len(parts) == 3 and parts[1] == ".":
        return unescape_identifier(parts[0]), unescape_identifier(parts[2])
    raise ValueError(f"unexpected qualified identifier {sql!r}")


def _view_head(create_query: str) -> _ViewHead:
    """Read top-level clauses before AS SELECT."""
    tokens = iter(_tokens(create_query))
    prefix = [create_query[start:end].upper() for _, start, end in islice(tokens, 2)]
    materialized = prefix == ["CREATE", "MATERIALIZED"]
    if materialized:
        prefix.extend(create_query[start:end].upper() for _, start, end in islice(tokens, 1))
    if prefix not in (["CREATE", "VIEW"], ["CREATE", "MATERIALIZED", "VIEW"]):
        raise ValueError("expected a stored CREATE VIEW statement")
    next(tokens, None)  # View name or database.
    depth = 0
    mode = definer = column_sql = None
    column_start = None
    qualified_name = False
    sections: dict[str, str] = {}
    section = None
    section_start = 0
    has_comment = False
    for kind, start, end in tokens:
        word = create_query[start:end].upper() if kind == _SQL_TOKEN_WORD else ""
        if materialized and depth == 0 and not qualified_name:
            suffix = _MV_HEAD_SUFFIXES.get(word)
            if suffix is not None and not suffix.match(create_query, end):
                word = ""
            if (word == "ENGINE" and section == "ENGINE") or (word == "REFRESH" and section is not None):
                word = ""
            if word == "DEFINER":
                _, _, name_end = next(islice(_tokens(create_query[end:]), 1, 2), (0, 0, 0))
                if not _SQL_SECURITY_SUFFIX.match(create_query, end + name_end):
                    word = ""
            if word == "TO" and (section in ("ENGINE", "TO") or create_query[end:].lstrip().startswith(".")):
                word = ""
            if kind == _SQL_TOKEN_OPEN_PAREN and section != "ENGINE" or word in ("TO", "ENGINE", "DEFINER", "SQL", "COMMENT", "AS"):
                if section is not None:
                    sections[section] = create_query[section_start:start].strip()
                section = None
            if word in ("REFRESH", "TO", "ENGINE"):
                section = word
                section_start = start if word == "REFRESH" else end
            if word == "COMMENT":
                has_comment = True
        if qualified_name:
            qualified_name = False
        elif create_query[start:end] == "." and depth == 0:
            qualified_name = True
        elif kind == _SQL_TOKEN_OPEN_PAREN:
            if depth == 0 and column_start is None and section != "ENGINE":
                column_start = end
            depth += 1
        elif kind == _SQL_TOKEN_CLOSE_PAREN:
            depth -= 1
            if depth == 0 and column_start is not None and column_sql is None:
                column_sql = create_query[column_start:start]
        elif kind == _SQL_TOKEN_WORD and depth == 0:
            if word == "AS":
                if next(tokens, None) is not None:
                    target_sql = sections.get("TO")
                    engine = sections.get("ENGINE")
                    if materialized and (target_sql is None) == (engine is None):
                        break
                    if engine is not None:
                        if not engine.startswith("="):
                            break
                        engine = engine[1:].strip()
                    return _ViewHead(
                        mode,
                        definer,
                        column_sql,
                        _qualified_identifier(target_sql) if target_sql is not None else None,
                        engine,
                        sections.get("REFRESH"),
                        has_comment,
                    )
                break
            if word == "DEFINER":
                _, equals_start, equals_end = next(tokens, (0, 0, 0))
                _, name_start, name_end = next(tokens, (0, 0, 0))
                if create_query[equals_start:equals_end] != "=" or name_start == name_end:
                    break
                definer = unescape_identifier(create_query[name_start:name_end])
            if word == "SQL":
                _, security_start, security_end = next(tokens, (0, 0, 0))
                _, mode_start, mode_end = next(tokens, (0, 0, 0))
                if create_query[security_start:security_end].upper() != "SECURITY":
                    break
                mode = _normalize_sql_security(create_query[mode_start:mode_end])
    raise ValueError("cannot locate the stored CREATE VIEW header")


def _stored_refresh(sql: str | None) -> ClickHouseRefresh | None:
    if sql is None:
        return None
    schedule_sql = sql.removesuffix(" APPEND INCREMENTAL").removesuffix(" APPEND")
    append = schedule_sql != sql
    _, schedule, remainder = schedule_sql.split(None, 2)
    clauses = (" OFFSET ", " RANDOMIZE FOR ", " DEPENDS ON ", " SETTINGS ")
    values: dict[str, str] = {}
    field = schedule.lower()
    while True:
        position, clause = find_top_level_clause(remainder, clauses)
        values[field] = (remainder[:position] if clause else remainder).strip()
        if clause is None:
            break
        field = clause.strip().lower()
        remainder = remainder[position + len(clause) :]
    depends_on: list[str | tuple[str, str]] = []
    for name in split_top_level(values.get("depends on", "")):
        schema, table = _qualified_identifier(name)
        depends_on.append((schema, table) if schema is not None else table)
    return ClickHouseRefresh(
        every=values.get("every"),
        after=values.get("after"),
        offset=values.get("offset"),
        randomize_for=values.get("randomize for"),
        depends_on=tuple(depends_on),
        settings=_parse_settings_clause(values.get("settings", "")),
        append=append,
    )


def _refresh_dependency(name: str | tuple[str, str], database: str) -> tuple[str, str]:
    if isinstance(name, str):
        schema, separator, table = name.partition(".")
        return (schema, table) if separator else (database, name)
    return name


def _all_replicas(refresh: ClickHouseRefresh) -> object:
    value = (refresh.settings or {}).get("all_replicas", 0)
    if isinstance(value, str):
        return {"0": 0, "false": 0, "1": 1, "true": 1}.get(value.lower(), value)
    return value


def _stored_sql(sql: str) -> str:
    _literal_execute_op(sql)
    return sql


def _stored_mv_create(sql: str, schema: str | None) -> str:
    if schema is None:
        tokens = _tokens(sql)
        _, start, _ = next(islice(tokens, 3, None))
        _, dot_start, dot_end = next(tokens)
        if sql[dot_start:dot_end] == ".":
            _, name_start, _ = next(tokens)
            return _stored_sql(sql[:start] + sql[name_start:])
    return _stored_sql(sql)


def _catalog_replay_uses_database(operation: ops.MigrateOperation, database: str, dialect: Dialect) -> bool:
    if isinstance(operation, (DropClickHouseMaterializedViewOp, ModifyClickHouseMaterializedViewRefreshOp)):
        return operation.existing_sql is not None and _sql_uses_database(operation.existing_sql, database)
    if isinstance(operation, (CreateClickHouseViewOp, DropClickHouseViewOp, ModifyClickHouseMaterializedViewQueryOp)):
        if operation.existing_select is not None and _sql_uses_database(operation.existing_select, database):
            return True
        if isinstance(operation, (CreateClickHouseViewOp, DropClickHouseViewOp)) and operation.existing_columns:
            rendered = literal_dialect(dialect)
            return any(_sql_uses_database(column_specification(rendered, column), database) for column in operation.existing_columns)
    return False


def _sql_uses_database(sql: str, database: str) -> bool:
    prefix = database + "."
    previous = ""
    for _, start, end in _tokens(sql):
        token = sql[start:end]
        if token == ".":
            if previous == database:
                return True
            if previous.startswith("`") and _decode_ch_string_literal(previous, quote="`") == database:
                return True
        if token.startswith("'"):
            value = _decode_ch_string_literal(token)
            if value == database or value.startswith(prefix):
                return True
        previous = token
    return False


def _function_expression(name: str, create_query: str) -> str:
    tokens = list(islice(_tokens(create_query), 4))
    prefix = [create_query[start:end] for _, start, end in tokens[:4]]
    if len(prefix) != 4 or prefix[:2] != ["CREATE", "FUNCTION"] or unescape_identifier(prefix[2]) != name or prefix[3] != "AS":
        raise ValueError("unexpected prefix in stored CREATE FUNCTION")
    expression = create_query[tokens[3][2] :].strip()
    if not expression:
        raise ValueError("missing expression in stored CREATE FUNCTION")
    return expression


def _format_query(connection: Connection, sql: str) -> str:
    statement = text("SELECT formatQuerySingleLine(:sql)").bindparams(bindparam("sql", type_=String()))
    value: object = connection.execute(with_internal_query_formats(statement), {"sql": sql}).scalar_one()
    if not isinstance(value, str) or not value:
        raise ValueError("server returned no formatted SQL")
    return value


def _error_code(error: SQLAlchemyError) -> int | None:
    return error.orig.code if isinstance(error, DBAPIError) and isinstance(error.orig, Error) else None


def _cte_names(tokens: list[tuple[int, str]]) -> set[str]:
    """Find named CTEs in WITH lists at any query depth."""
    names: set[str] = set()
    with_depths: set[int] = set()
    depth = 0
    for index, (kind, token) in enumerate(tokens):
        word = token.upper() if kind == _SQL_TOKEN_WORD else ""
        if word == "WITH":
            with_depths.add(depth)
        elif word == "SELECT":
            with_depths.discard(depth)
        elif kind == _SQL_TOKEN_OPEN_PAREN:
            depth += 1
        elif kind == _SQL_TOKEN_CLOSE_PAREN:
            with_depths.discard(depth)
            depth -= 1
        if depth in with_depths and (word == "WITH" or token == ","):
            start = index + 1
            if word == "WITH" and start < len(tokens) and tokens[start][1].upper() == "RECURSIVE":
                start += 1
            if start + 2 < len(tokens) and tokens[start + 1][1].upper() == "AS" and tokens[start + 2][0] == _SQL_TOKEN_OPEN_PAREN:
                names.add(unescape_identifier(tokens[start][1]))
    return names


def _ast_dump(connection: Connection, select: str, database: str) -> tuple[str, ...] | None:
    # The outer LIMIT suppresses the driver's default limit. The SELECT inside EXPLAIN is unchanged.
    try:
        rows = connection.exec_driver_sql(
            f"SELECT * FROM (EXPLAIN AST {select.replace('%', '%%')}\n){_CATALOG_LIMIT}",
            execution_options=_INTERNAL_EXEC_OPTIONS,
        ).fetchall()
    except SQLAlchemyError as ex:
        if _error_code(ex) == 456:
            return None
        raise
    if not rows:
        raise ValueError("server returned no SELECT syntax tree")
    cte_names = _cte_names([(kind, select[start:end]) for kind, start, end in _tokens(select)])
    prefix = f"TableIdentifier {database}."
    lines = []
    for row in rows:
        line = str(row[0])
        identifier = line.lstrip()
        if identifier.startswith(prefix):
            name = identifier[len(prefix) :].split(" (alias ", 1)[0]
            if name not in cte_names:
                line = line.replace(prefix, "TableIdentifier ", 1)
        lines.append(line)
    return tuple(lines)


def _select_tokens(sql: str, database: str) -> list[str]:
    """Keep tokens for clauses and modifiers that the AST dump omits."""
    tokens = [(kind, sql[start:end]) for kind, start, end in _tokens(sql)]
    cte_names = _cte_names(tokens)
    result = []
    index = 0
    while index < len(tokens):
        kind, token = tokens[index]
        index += 1
        if (
            index + 1 < len(tokens)
            and tokens[index][1] == "."
            and unescape_identifier(token) == database
            and unescape_identifier(tokens[index + 1][1]) not in cte_names
        ):
            index += 1
        elif kind not in (_SQL_TOKEN_OPEN_PAREN, _SQL_TOKEN_CLOSE_PAREN):
            result.append(token)
    return result


def _scratch_select(connection: Connection, database: str, select: str) -> str | None:
    scratch = f"{_SCRATCH_PREFIX}{uuid4().hex}"
    identifier = _view_identifier(scratch, database)
    try:
        connection.exec_driver_sql(f"CREATE VIEW {identifier} AS {select}".replace("%", "%%"))
    except SQLAlchemyError as ex:
        if _error_code(ex) in (46, 47, 60, 81):
            logger.info("Cannot create scratch view: %s", getattr(ex, "orig", ex))
            return None
        raise
    try:
        statement = text("SELECT as_select FROM system.tables WHERE database = :database AND name = :name").bindparams(
            bindparam("database", type_=String()), bindparam("name", type_=String())
        )
        return cast(str, connection.execute(with_internal_query_formats(statement), {"database": database, "name": scratch}).scalar_one())
    finally:
        connection.exec_driver_sql(f"DROP VIEW IF EXISTS {identifier}".replace("%", "%%"))


def _select_matches(
    context: AutogenContext,
    state: _ComparisonState,
    connection: Connection,
    declared: str,
    reflected: str,
    database: str,
    dependency_changed: bool,
) -> bool:
    if declared == reflected:
        return True
    formatted = _format_query(connection, declared)
    if formatted == reflected:
        return True
    new_ast = _ast_dump(connection, formatted, database)
    old_ast = _ast_dump(connection, reflected, database) if new_ast is not None else None
    if new_ast is not None and old_ast is None:
        return False
    if new_ast is not None and old_ast is not None:
        old_tokens = _select_tokens(reflected, database)
        if new_ast == old_ast and _select_tokens(formatted, database) == old_tokens:
            return True
        if new_ast != old_ast:
            names = _function_names(context)
            if tuple(_normalize_ast_function(line, names) for line in new_ast) == tuple(
                _normalize_ast_function(line, names) for line in old_ast
            ) and _select_tokens(_normalize_function_names(formatted, names), database) == _select_tokens(
                _normalize_function_names(reflected, names), database
            ):
                return True
    if context.opts.get(ENTITY_SCRATCH_VIEWS_OPT) is True:
        if dependency_changed:
            return False
        scratch = _scratch_select(connection, database, formatted)
        if scratch is None:
            return False
        if scratch == reflected:
            return True
        scratch_ast = _ast_dump(connection, scratch, database) if old_ast is not None else None
        return (
            scratch_ast is not None and scratch_ast == old_ast and _select_tokens(scratch, database) == _select_tokens(reflected, database)
        )
    if new_ast is None or old_ast is None:
        raise ValueError(f"SELECT has an unbound parameter. Enable {ENTITY_SCRATCH_VIEWS_OPT} to compare it")
    calls = {match[1] for line in new_ast if (match := _AST_CALL.match(line))}
    if calls and calls.intersection(_function_catalog(connection, state)):
        raise ValueError(f"SELECT calls a SQL function. Enable {ENTITY_SCRATCH_VIEWS_OPT} to compare it")
    logger.info("View SELECT did not match in read-only comparison. Enable %s to compare server rewrites", ENTITY_SCRATCH_VIEWS_OPT)
    return False


def _view_columns(
    connection: Connection, state: _ComparisonState, database: str, name: str, column_sql: str | None
) -> tuple[Column[Any], ...]:
    key = database, name
    if key not in state.columns:
        state.columns[key] = tuple(
            Column(
                row["name"],
                row["type"],
                nullable=row["nullable"],
                comment=row.get("comment"),
                server_default=_StoredViewDefault(row["server_default"]) if "server_default" in row else None,
                **{key: value for key, value in row.items() if key.startswith("clickhouse_") and value is not None},
            )
            for row in get_columns(connection, name, schema=database)
        )
        if not state.columns[key] and column_sql:
            # DESCRIBE cannot infer columns without arguments to a parameterized view.
            columns = []
            for definition in split_top_level(column_sql):
                _, _, name_end = next(_tokens(definition))
                column_name = unescape_identifier(definition[:name_end])
                remainder = definition[name_end:].strip()
                clauses = (" DEFAULT ", " MATERIALIZED ", " ALIAS ", " COMMENT ", " CODEC(", " TTL ")
                position, clause = find_top_level_clause(remainder, clauses)
                type_ = sqla_type_from_name(remainder[:position] if clause else remainder)
                options: dict[str, Any] = {}
                while clause is not None:
                    tail = remainder[position + len(clause) - (1 if clause == " CODEC(" else 0) :]
                    position, following = find_top_level_clause(tail, clauses)
                    value = (tail[:position] if following else tail).strip()
                    option = clause.strip().rstrip("(").lower()
                    if option == "default":
                        options["server_default"] = _StoredViewDefault(value)
                    elif option == "comment":
                        options["comment"] = _decode_ch_string_literal(value)
                    else:
                        options[f"clickhouse_{option}"] = value.removeprefix("(").removesuffix(")") if option == "codec" else value
                    remainder, clause = tail, following
                columns.append(Column(column_name, cast(TypeEngine[Any], type_), nullable=type_.nullable, **options))
            state.columns[key] = tuple(columns)
    return state.columns[key]


def _view_columns_changed(context: AutogenContext, old: tuple[Column[Any], ...], new: Sequence[Column[Any]]) -> bool:
    return len(old) != len(new) or any(
        previous.name != column.name
        or previous.nullable != ClickHouseDDLHelper.column_nullable(column)
        or context.migration_context.impl.compare_type(previous, column)
        for previous, column in zip(old, new)
    )


def _desired_definer(connection: Connection, state: _ComparisonState, definer: str | None) -> str | None:
    if definer is not None and definer.lower() == "current_user":
        if state.current_user is None:
            state.current_user = connection.execute(with_internal_query_formats(text("SELECT currentUser()"))).scalar_one()
        return state.current_user
    return definer


def _compare_materialized_view(
    context: AutogenContext,
    state: _ComparisonState,
    connection: Connection,
    new: ClickHouseMaterializedView,
    old: ClickHouseMaterializedView | None,
    row: _ViewRow | None,
    head: _ViewHead | None,
    database: str,
    dependency_changed: bool,
) -> tuple[DropClickHouseMaterializedViewOp | None, list[ops.MigrateOperation]]:
    drop = None
    if old is not None:
        assert row is not None and head is not None
        target = (new.to_schema or database, new.to_table) if new.to_table is not None else None
        old_target = (old.to_schema or database, old.to_table) if old.to_table is not None else None
        desired_mode = new.sql_security or ("DEFINER" if new.definer is not None else None)
        if desired_mode is not None and old.sql_security is None:
            raise ValueError("SQL security is declared but the stored materialized view has no security clause to restore")
        structural = target != old_target or (new.refresh is None) != (old.refresh is None)
        if new.refresh is not None and old.refresh is not None:
            structural = structural or new.refresh.append != old.refresh.append
            structural = structural or _all_replicas(new.refresh) != _all_replicas(old.refresh)
        if new.columns is not None:
            columns = _view_columns(connection, state, new.schema or database, new.name, head.columns)
            structural = structural or _view_columns_changed(context, columns, new.columns)
        if structural:
            if target is None or old_target is None:
                raise ValueError("structural changes to an inner-engine materialized view require an explicit migration")
            drop = DropClickHouseMaterializedViewOp(
                new.name, schema=new.schema, existing_sql=_stored_mv_create(row.create_query, new.schema)
            )
        else:
            changes: list[ops.MigrateOperation] = []
            if not _select_matches(context, state, connection, new.select, old.select, database, dependency_changed):
                changes.append(ModifyClickHouseMaterializedViewQueryOp(new.name, new.select, schema=new.schema, existing_select=old.select))
            if new.refresh is not None:
                assert head.refresh is not None
                qualified = replace(new.refresh, depends_on=tuple(_refresh_dependency(name, database) for name in new.refresh.depends_on))
                formatted = _format_query(connection, f"CREATE MATERIALIZED VIEW _v {qualified.render()} TO _t AS SELECT 1")
                if _view_head(formatted).refresh != head.refresh:
                    identifier = _view_identifier(new.name, new.schema)
                    changes.append(
                        ModifyClickHouseMaterializedViewRefreshOp(
                            new.name,
                            new.refresh if new.schema is None else qualified,
                            schema=new.schema,
                            existing_sql=_stored_sql(f"ALTER TABLE {identifier} MODIFY {head.refresh}"),
                        )
                    )
            desired_definer = _desired_definer(connection, state, new.definer)
            if (desired_mode is not None and desired_mode != old.sql_security) or (
                desired_definer is not None and desired_definer != old.definer
            ):
                changes.append(
                    ModifyClickHouseViewSQLSecurityOp(
                        new.name,
                        desired_mode,
                        definer=new.definer,
                        schema=new.schema,
                        existing_definer=old.definer,
                        existing_sql_security=old.sql_security,
                    )
                )
            return None, changes
    return drop, [
        CreateClickHouseMaterializedViewOp(
            new.name,
            new.to_table,
            new.select,
            schema=new.schema,
            to_schema=new.to_schema,
            engine=new.engine,
            refresh=new.refresh,
            empty=new.empty,
            comment=new.comment if new.comment is not None else old.comment if old is not None else None,
            columns=new.columns,
            definer=new.definer if new.definer is not None else old.definer if old is not None else None,
            sql_security=new.sql_security or ("DEFINER" if new.definer is not None else old.sql_security if old is not None else None),
        )
    ]


def _sort_key(key: _EntityKey) -> tuple[str, str, str]:
    return key[0], key[1] or "", key[2]


def _ordered(dependencies: dict[_EntityKey, set[_EntityKey]]) -> Iterator[_EntityKey]:
    sorter = TopologicalSorter(dependencies)
    sorter.prepare()
    ready = [(_sort_key(key), key) for key in sorter.get_ready()]
    heapq.heapify(ready)
    while ready:
        _, key = heapq.heappop(ready)
        yield key
        sorter.done(key)
        for next_key in sorter.get_ready():
            heapq.heappush(ready, (_sort_key(next_key), next_key))


def _check_database_drops(connection: Connection, operations: list[ops.MigrateOperation], drops: list[DropClickHouseDatabaseOp]) -> None:
    names = {drop.name for drop in drops}
    removed: set[tuple[str | None, str, str]] = set()
    owned_views: set[tuple[str | None, str]] = set()
    created: set[tuple[str, str]] = set()
    for op in operations:
        if isinstance(op, ops.DropTableOp):
            kind = "dictionary" if op.table_kw.get("clickhousedb_table_type") == "dictionary" else "table"
            removed.add((op.schema, op.table_name, kind))
        elif isinstance(op, DropClickHouseMaterializedViewOp):
            removed.add((op.schema, op.name, "materialized_view"))
            if op.schema in names and op.existing_sql is not None and _view_head(op.existing_sql).engine is not None:
                owned_views.add((op.schema, op.name))
        elif isinstance(op, DropClickHouseViewOp):
            removed.add((op.schema, op.name, "view"))
        elif isinstance(op, DropClickHouseDictionaryOp):
            removed.add((op.schema, op.name, "dictionary"))
        elif isinstance(op, ops.CreateTableOp) and op.schema in names:
            created.add((op.schema, op.table_name))
        elif (
            isinstance(op, (CreateClickHouseViewOp, CreateClickHouseMaterializedViewOp, CreateClickHouseDictionaryOp))
            and op.schema in names
        ):
            created.add((op.schema, op.name))

    statement = text(
        "SELECT database, name, engine, toString(uuid) AS uuid FROM system.tables WHERE database IN :databases" + _CATALOG_LIMIT
    ).bindparams(bindparam("databases", type_=String(), expanding=True))
    try:
        rows = list(connection.execute(with_internal_query_formats(statement), {"databases": sorted(names)}))
    except SQLAlchemyError as ex:
        raise EntityComparisonError("database", None, None, None, None, f"cannot read database contents: {ex}") from ex

    # Dropping an inner-engine materialized view also drops its storage table.
    removed.update(
        (row.database, f".inner_id.{row.uuid}" if row.uuid != "00000000-0000-0000-0000-000000000000" else f".inner.{row.name}", "table")
        for row in rows
        if row.engine == "MaterializedView" and (row.database, row.name) in owned_views
    )
    leftovers = created | {
        (row.database, row.name)
        for row in rows
        if (row.database, row.name, VIEW_ENGINE_KINDS.get(row.engine, "dictionary" if row.engine == "Dictionary" else "table"))
        not in removed
    }
    if leftovers:
        remaining = ", ".join(_view_identifier(name, schema) for schema, name in sorted(leftovers))
        raise EntityComparisonError(
            "database",
            None,
            None,
            None,
            None,
            f"objects remain in this revision: {remaining}",
            advice=_DATABASE_DROP_ADVICE,
        )


def _compare_databases(
    context: AutogenContext,
    connection: Connection,
    database: str,
    declarations: list[ClickHouseDatabase],
    upgrade_ops: ops.UpgradeOps,
    drop_undeclared: bool,
) -> None:
    excluded = _SYSTEM_DATABASES | {database}
    declared: dict[str, ClickHouseDatabase] = {}
    for entity in declarations:
        if entity.name in excluded:
            continue
        previous = declared.setdefault(entity.name, entity)
        if not _entities_match(previous, entity):
            raise EntityComparisonError("database", entity.name, None, entity, None, "conflicting declarations for the same entity")

    statement = text("SELECT name, engine, engine_full, comment FROM system.databases" + _CATALOG_LIMIT)
    try:
        catalog = {row.name: row for row in connection.execute(with_internal_query_formats(statement)) if row.name not in excluded}
    except SQLAlchemyError as ex:
        raise EntityComparisonError("database", None, None, None, None, f"cannot read database catalog: {ex}") from ex
    creates: list[CreateClickHouseDatabaseOp] = []
    changes: list[ModifyClickHouseDatabaseCommentOp] = []
    drops: list[DropClickHouseDatabaseOp] = []
    for name in sorted(declared.keys() | ((catalog.keys() - {"default"}) if drop_undeclared else set())):
        if not context.run_name_filters(name, "schema", {}):
            continue
        new = declared.get(name)
        row = catalog.get(name)
        engine_full = row.engine_full if row is not None else ""
        engine_hidden = "[HIDDEN]" in engine_full
        old = ClickHouseDatabase(name, engine_full or row.engine, row.comment) if row is not None else None
        filtered = new if new is not None else old
        assert filtered is not None
        if not context.run_object_filters(filtered, name, "database", new is None, old if new is not None else None):  # type: ignore[arg-type]
            continue
        if row is None:
            assert new is not None
            if ClickHouseDialect.has_database(connection, name):
                continue
            creates.append(CreateClickHouseDatabaseOp(name, engine=new.engine, comment=new.comment))
        elif new is None:
            if engine_hidden:
                raise EntityComparisonError(
                    "database", name, None, None, old, "the catalog masks engine secrets", advice=_DATABASE_DROP_ADVICE
                )
            if not engine_full and row.engine not in ("Atomic", "Shared", "Memory", "Ordinary"):
                raise EntityComparisonError("database", name, None, None, old, "the catalog has no full engine definition for downgrade")
            engine = engine_full or row.engine
            if row.engine in ("Atomic", "Shared") and engine == row.engine:
                engine = None
            drops.append(DropClickHouseDatabaseOp(name, existing_engine=engine, existing_comment=row.comment))
        else:
            assert old is not None
            if new.engine is not None:
                try:
                    declared_tokens = tuple(new.engine[start:end] for _, start, end in _tokens(new.engine))
                    if declared_tokens[1:] == ("(", ")"):
                        declared_tokens = declared_tokens[:1]
                    if engine_hidden and len(declared_tokens) != 1:
                        raise EntityComparisonError(
                            "database",
                            name,
                            None,
                            new,
                            old,
                            "the catalog hides engine arguments. Omit engine for the existing database",
                            advice=_DATABASE_DROP_ADVICE,
                        )
                    stored_engine = row.engine if len(declared_tokens) == 1 else engine_full
                    matches = bool(stored_engine) and declared_tokens == tuple(
                        stored_engine[start:end] for _, start, end in _tokens(stored_engine)
                    )
                except ValueError as ex:
                    raise EntityComparisonError("database", name, None, new, old, str(ex)) from ex
                if not matches:
                    engine_name = new.engine.strip()
                    declared_engine = "declared engine"
                    if re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", engine_name):
                        declared_engine += f" {engine_name!r}"
                    raise EntityComparisonError(
                        "database", name, None, new, old, f"{declared_engine} differs from stored engine {row.engine!r}"
                    )
            if (new.comment or "") != row.comment:
                changes.append(ModifyClickHouseDatabaseCommentOp(name, new.comment, existing_comment=row.comment))
    if drops:
        _check_database_drops(connection, upgrade_ops.ops, drops)
    upgrade_ops.ops[:0] = [*creates, *changes]
    upgrade_ops.ops.extend(drops)


@comparators.dispatch_for("schema", qualifier="clickhousedb", priority=DispatchPriority.LAST)
def _compare_clickhouse_entities(context: AutogenContext, upgrade_ops: ops.UpgradeOps, schemas: set[str | None]) -> None:
    if context.opts.get(COMPARE_ENTITIES_OPT) is False:
        return
    registries: list[dict[_EntityKey, ClickHouseEntity | ClickHouseDatabase]] = [
        metadata.info[_ENTITY_INFO_KEY] for metadata in util.to_list(context.metadata, []) if _ENTITY_INFO_KEY in metadata.info
    ]
    if not registries:
        return
    database_drop = context.opts.get(DROP_UNDECLARED_DATABASES_OPT) is True
    declared_databases = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseDatabase)]
    manage_databases = bool(declared_databases) or database_drop
    declared_views = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseView)]
    declared_mvs = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseMaterializedView)]
    declared_functions = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseFunction)]
    view_drop = context.opts.get(DROP_UNDECLARED_VIEWS_OPT)
    mv_drop = context.opts.get(DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT)
    function_drop = context.opts.get(DROP_UNDECLARED_FUNCTIONS_OPT)
    if not declared_views and view_drop is None:
        logger.info("No ClickHouse views registered. Live views are not compared")
    if not declared_mvs and mv_drop is None:
        logger.info("No ClickHouse materialized views registered. Live materialized views are not compared")
    if not declared_functions and function_drop is None:
        logger.info("No ClickHouse SQL functions registered. Live SQL functions are not compared")
    manage_views = bool(declared_views) or view_drop is True
    manage_mvs = bool(declared_mvs) or mv_drop is True
    manage_functions = bool(declared_functions) or function_drop is True
    if not (manage_views or manage_mvs or manage_functions or manage_databases):
        return
    connection = context.connection
    assert connection is not None
    state = _comparison_state(context)
    database = ""
    if manage_views or manage_mvs or manage_databases:
        if state.database is None:
            try:
                state.database = _database_name(connection, None)
            except SQLAlchemyError as ex:
                kind = "view" if manage_views else "materialized_view" if manage_mvs else "database"
                raise EntityComparisonError(kind, None, None, None, None, f"cannot read current database: {ex}") from ex
        assert state.database is not None
        database = state.database

    def canonical(key: _EntityKey) -> _EntityKey:
        return (key[0], None, key[2]) if key[1] == database else key

    declared: dict[_EntityKey, ClickHouseEntity] = {}
    declared_relations: list[ClickHouseView | ClickHouseMaterializedView] = [*declared_views, *declared_mvs]
    entities: list[ClickHouseEntity] = [*declared_relations, *declared_functions]
    for entity in entities:
        key = canonical(_entity_key(entity))
        if key in declared and not _entities_match(declared[key], entity):
            kind, schema, name = key
            raise EntityComparisonError(kind, name, schema, entity, None, "conflicting declarations for the same entity")
        if key[0] == "materialized_view" and ("view", key[1], key[2]) in declared:
            kind, schema, name = key
            raise EntityComparisonError(kind, name, schema, entity, None, "a view and materialized view share the same name")
        declared[key] = entity
    old_views: dict[_EntityKey, _ViewRow] = {}
    unmanaged_views: set[_EntityKey] = set()
    compared_schemas: set[str | None] = set()
    if manage_views or manage_mvs:
        compared_schemas = {
            None if schema == database else schema
            for schema in schemas | {view.schema for view in declared_relations}
            if (schema or database) not in _SYSTEM_DATABASES
        }
        for schema in sorted(compared_schemas, key=lambda schema: schema or ""):
            rows = (
                _view_catalog(connection, state, schema or database, schema)
                if manage_views
                else _view_catalog(connection, state, schema or database, schema, kind="materialized_view")
            )
            for name, catalog_row in rows.items():
                view_key: _EntityKey = ("materialized_view" if catalog_row.engine == "MaterializedView" else "view", schema, name)
                if manage_mvs if view_key[0] == "materialized_view" else manage_views:
                    old_views[view_key] = catalog_row
                else:
                    unmanaged_views.add(view_key)
    old_functions: dict[_EntityKey, str] = {}
    if manage_functions:
        old_functions = {("function", None, name): sql for name, sql in _function_catalog(connection, state).items()}

    tables = [
        op
        for op in upgrade_ops.ops
        if not isinstance(op, ops.DropTableOp)
        or (
            canonical(("view", op.schema, op.table_name)) not in old_views
            and canonical(("materialized_view", op.schema, op.table_name)) not in old_views
            and not (
                manage_mvs and op.table_name.startswith(".inner") and (None if op.schema == database else op.schema) in compared_schemas
            )
            and not (manage_views and op.table_name.startswith(_SCRATCH_PREFIX) and op.table_kw.get("clickhousedb_table_type") == "view")
        )
    ]
    view_drops: dict[_EntityKey, ops.MigrateOperation] = {}
    function_creates: list[ops.MigrateOperation] = []
    view_creates: list[ops.MigrateOperation] = []
    function_drops: list[ops.MigrateOperation] = []
    dependencies = {key: {canonical(_entity_key(dep)) for dep in entity.depends_on} for key, entity in declared.items()}
    for mv in declared_mvs:
        if mv.refresh is not None:
            for refresh_dependency in mv.refresh.depends_on:
                schema, table = _refresh_dependency(refresh_dependency, database)
                dependency = canonical(("materialized_view", schema, table))
                if dependency in declared:
                    dependencies[canonical(_entity_key(mv))].add(dependency)
    drop_views = view_drop is True or (view_drop is None and bool(declared_views))
    drop_mvs = mv_drop is True or (mv_drop is None and bool(declared_mvs))
    dropped = {key for key in old_views.keys() - declared.keys() if (drop_mvs if key[0] == "materialized_view" else drop_views)}
    if function_drop is True:
        dropped.update(old_functions.keys() - declared.keys())
    dependencies.update({key: set() for key in dropped})
    try:
        ordered = list(_ordered(dependencies))
    except CycleError as ex:
        cycle = cast(list[_EntityKey], ex.args[1])
        kind, schema, name = cycle[0]
        path = " -> ".join(_view_identifier(entry[2], entry[1]) for entry in cycle)
        raise EntityComparisonError(kind, name, schema, declared.get(cycle[0]), None, f"dependency cycle: {path}") from ex

    affected: set[_EntityKey] = set()
    created: dict[_EntityKey, ClickHouseView | ClickHouseMaterializedView] = {}
    for key in ordered:
        dependency_changed = bool(dependencies[key] & affected)
        if dependency_changed:
            affected.add(key)
        kind, schema, name = key
        new = declared.get(key)
        if isinstance(new, (ClickHouseView, ClickHouseMaterializedView)):
            schema = new.schema
        parents = {"schema_name": schema} if kind != "function" else {}
        if not context.run_name_filters(name, kind, parents):  # type: ignore[arg-type] # Alembic accepts extension types.
            continue
        old: ClickHouseEntity | None = None
        column_sql = None
        try:
            row = old_views.get(key)
            head = _view_head(row.create_query) if row is not None else None
            if row is not None and head is not None:
                column_sql = head.columns
                if kind == "materialized_view":
                    to_schema, to_table = head.target if head.target is not None else (None, None)
                    old = ClickHouseMaterializedView(
                        name,
                        row.select,
                        to_table=to_table,
                        to_schema=to_schema,
                        engine=head.engine,
                        refresh=_stored_refresh(head.refresh),
                        comment=row.comment if row.comment or head.has_comment else None,
                        schema=schema,
                        definer=row.definer or head.definer,
                        sql_security=head.mode,
                    )
                else:
                    old = ClickHouseView(name, row.select, schema, definer=row.definer or head.definer, sql_security=head.mode)
            elif key in old_functions:
                old = ClickHouseFunction(name, _function_expression(name, old_functions[key]))
            filtered = new if new is not None else old
            assert filtered is not None
            if not context.run_object_filters(filtered, name, kind, new is None, old if new is not None else None):  # type: ignore[arg-type]
                continue
            if (
                isinstance(new, ClickHouseMaterializedView)
                and head is not None
                and head.refresh is not None
                and head.refresh.endswith(" APPEND INCREMENTAL")
            ):
                raise ValueError("incremental refresh requires an explicit migration")
            if isinstance(new, ClickHouseFunction):
                if isinstance(old, ClickHouseFunction):
                    formatted = _format_query(connection, f"CREATE FUNCTION {quote_identifier(name)} AS {new.expression}")
                    if formatted == old_functions[key] or (
                        _normalize_function_names(_function_expression(name, formatted), names := _function_names(context))
                        == _normalize_function_names(old.expression, names)
                    ):
                        continue
                function_creates.append(
                    CreateClickHouseFunctionOp(
                        name,
                        new.expression,
                        or_replace=isinstance(old, ClickHouseFunction),
                        existing_expression=old.expression if isinstance(old, ClickHouseFunction) else None,
                    )
                )
            elif isinstance(new, ClickHouseView):
                if isinstance(old, ClickHouseView):
                    old_columns = None
                    columns_changed = False
                    if new.columns is not None:
                        old_columns = _view_columns(connection, state, schema or database, name, column_sql)
                        columns_changed = _view_columns_changed(context, old_columns, new.columns)
                    desired_definer = _desired_definer(connection, state, new.definer)
                    desired_mode = new.sql_security or ("DEFINER" if new.definer is not None else None)
                    select_matches = _select_matches(context, state, connection, new.select, old.select, database, dependency_changed)
                    if (
                        select_matches
                        and not columns_changed
                        and (desired_definer is None or desired_definer == old.definer)
                        and (desired_mode is None or desired_mode == old.sql_security)
                    ):
                        continue
                    if old_columns is None:
                        old_columns = _view_columns(connection, state, schema or database, name, column_sql)
                    old = replace(old, columns=old_columns or None)
                    definer_value = new.definer if new.definer is not None else old.definer
                    view_creates.append(
                        CreateClickHouseViewOp(
                            name,
                            new.select,
                            schema=schema,
                            or_replace=True,
                            columns=new.columns,
                            definer=definer_value,
                            sql_security=desired_mode or old.sql_security,
                            existing_select=old.select,
                            existing_definer=old.definer,
                            existing_sql_security=old.sql_security,
                            existing_columns=old.columns,
                        )
                    )
                else:
                    view_creates.append(
                        CreateClickHouseViewOp(
                            name, new.select, schema=schema, columns=new.columns, definer=new.definer, sql_security=new.sql_security
                        )
                    )
            elif isinstance(new, ClickHouseMaterializedView):
                drop, changes = _compare_materialized_view(
                    context,
                    state,
                    connection,
                    new,
                    old if isinstance(old, ClickHouseMaterializedView) else None,
                    row,
                    head,
                    database,
                    dependency_changed,
                )
                if not changes:
                    continue
                if drop is not None:
                    view_drops[key] = drop
                view_creates.extend(changes)
            elif isinstance(old, ClickHouseView):
                view_drops[key] = DropClickHouseViewOp(
                    name,
                    schema=schema,
                    existing_select=old.select,
                    existing_definer=old.definer,
                    existing_sql_security=old.sql_security,
                    existing_columns=_view_columns(connection, state, schema or database, name, column_sql) or None,
                )
            elif isinstance(old, ClickHouseMaterializedView):
                assert row is not None
                view_drops[key] = DropClickHouseMaterializedViewOp(
                    name, schema=schema, existing_sql=_stored_mv_create(row.create_query, schema)
                )
            elif isinstance(old, ClickHouseFunction):
                function_drops.append(DropClickHouseFunctionOp(name, existing_expression=old.expression))
            affected.add(key)
            if old is None and isinstance(new, (ClickHouseView, ClickHouseMaterializedView)):
                created[key] = new
            logger.info("Detected %s ClickHouse %s %s", "removed" if new is None else "added" if old is None else "changed", kind, name)
        except (SQLAlchemyError, ValueError) as ex:
            raise EntityComparisonError(kind, name, schema, new, old, str(ex)) from ex
    for (kind, schema, name), entity in sorted(created.items(), key=lambda item: _sort_key(item[0])):
        stored_kind = "view" if kind == "materialized_view" else "materialized_view"
        if (stored_kind, schema, name) in (old_views.keys() | unmanaged_views) - view_drops.keys():
            label = stored_kind.replace("_", " ")
            raise EntityComparisonError(kind, name, entity.schema, entity, None, f"the stored object with this name is a {label}")
    drop_dependencies: dict[_EntityKey, set[_EntityKey]] = {key: set() for key in view_drops}
    for key in view_drops:
        for dependency in dependencies[key] & view_drops.keys():
            drop_dependencies[dependency].add(key)
    created_names = {(schema or database, name) for _, schema, name in created}
    table_drops = [op for op in tables if isinstance(op, ops.DropTableOp)]
    early_drops: list[ops.DropTableOp] = []
    deferred_drops: list[ops.DropTableOp] = []
    for op in table_drops:
        (early_drops if (op.schema or database, op.table_name) in created_names else deferred_drops).append(op)
    reused_names = {(op.schema or database, op.table_name) for op in early_drops}
    after_drop = {key for key in created if (key[1] or database, key[2]) in reused_names}
    for key in ordered:
        if dependencies[key] & after_drop:
            after_drop.add(key)
    after_drop_names = {(schema or database, name) for _, schema, name in after_drop}
    before_drop_creates: list[ops.MigrateOperation] = []
    after_drop_creates: list[ops.MigrateOperation] = []
    for create in view_creates:
        create_name = (create.schema or database, create.name)  # type: ignore[attr-defined]
        (after_drop_creates if create_name in after_drop_names else before_drop_creates).append(create)
    upgrade_ops.ops[:] = [
        *(view_drops[key] for key in _ordered(drop_dependencies)),
        *function_creates,
        *(op for op in tables if not isinstance(op, ops.DropTableOp)),
        *before_drop_creates,
        *early_drops,
        *after_drop_creates,
        *deferred_drops,
        *function_drops,
    ]
    if manage_databases:
        _compare_databases(context, connection, database, declared_databases, upgrade_ops, database_drop)
    if any(_catalog_replay_uses_database(op, database, context.dialect) for op in upgrade_ops.ops):
        upgrade_ops.ops.append(_ReplayDatabaseCheck(database))
