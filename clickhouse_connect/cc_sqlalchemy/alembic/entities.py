"""Autogenerate comparison of ClickHouse views and SQL functions."""

from __future__ import annotations

import heapq
import logging
import re
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from graphlib import TopologicalSorter
from itertools import islice
from typing import Any, cast
from uuid import uuid4

from alembic import util
from alembic.autogenerate.api import AutogenContext
from alembic.autogenerate.compare import comparators
from alembic.operations import ops
from alembic.util import CommandError, DispatchPriority
from sqlalchemy import Column, String, bindparam, text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.types import TypeEngine

from clickhouse_connect.cc_sqlalchemy.alembic.operations import (
    CreateClickHouseFunctionOp,
    CreateClickHouseViewOp,
    DropClickHouseFunctionOp,
    DropClickHouseViewOp,
    _StoredViewDefault,
    _view_identifier,
)
from clickhouse_connect.cc_sqlalchemy.alembic.projections import _function_names, _normalize_ast_function, _normalize_function_names
from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name
from clickhouse_connect.cc_sqlalchemy.ddl.entity import (
    _ENTITY_INFO_KEY,
    ClickHouseEntity,
    ClickHouseFunction,
    ClickHouseView,
    _entities_match,
    _entity_key,
    _EntityKey,
    _normalize_sql_security,
)
from clickhouse_connect.cc_sqlalchemy.inspector import _database_name, get_columns, with_internal_query_formats
from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import ClickHouseDDLHelper
from clickhouse_connect.cc_sqlalchemy.sql.sqlparse import find_top_level_clause, split_top_level
from clickhouse_connect.driver.binding import (
    _SQL_TOKEN_CLOSE_PAREN,
    _SQL_TOKEN_INVALID,
    _SQL_TOKEN_OPEN_PAREN,
    _SQL_TOKEN_TRIVIA,
    _SQL_TOKEN_WORD,
    _decode_ch_string_literal,
    _next_sql_token,
    quote_identifier,
)
from clickhouse_connect.driver.common import unescape_identifier
from clickhouse_connect.driver.exceptions import Error

logger: logging.Logger = logging.getLogger("alembic.autogenerate.compare.clickhouse_entities")

COMPARE_ENTITIES_OPT = "clickhousedb_compare_entities"
DROP_UNDECLARED_VIEWS_OPT = "clickhousedb_drop_undeclared_views"
DROP_UNDECLARED_FUNCTIONS_OPT = "clickhousedb_drop_undeclared_functions"
ENTITY_SCRATCH_VIEWS_OPT = "clickhousedb_entity_scratch_views"

_SCRATCH_PREFIX = "_cc_scratch_"
_CATALOG_LIMIT = " LIMIT 18446744073709551615"
_SYSTEM_DATABASES = frozenset({"system", "information_schema", "INFORMATION_SCHEMA"})
_AST_CALL = re.compile(r"^\s*Function (.*?)(?: \(alias |\s+\(children |$)")
_INTERNAL_EXEC_OPTIONS = with_internal_query_formats(text("")).get_execution_options()


class EntityComparisonError(CommandError):
    """A ClickHouse entity cannot be compared or restored."""

    def __init__(
        self,
        kind: str,
        name: str | None,
        schema: str | None,
        declared: ClickHouseEntity | None,
        reflected: ClickHouseEntity | None,
        reason: str,
    ) -> None:
        self.kind = kind
        self.name = name
        self.schema = schema
        self.declared = declared
        self.reflected = reflected
        self.reason = reason
        target = _view_identifier(name, schema) if name is not None else schema or "catalog"
        super().__init__(
            f"Cannot compare ClickHouse {kind} {target}: {reason}. "
            f"Write an explicit migration or pass {COMPARE_ENTITIES_OPT}=False to context.configure()."
        )


@dataclass(frozen=True)
class _ViewRow:
    select: str
    create_query: str
    definer: str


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


def _view_catalog(connection: Connection, state: _ComparisonState, database: str, schema: str | None) -> dict[str, _ViewRow]:
    if database not in state.views:
        statement = text(
            "SELECT name, as_select, create_table_query, definer FROM system.tables "
            "WHERE database = :database AND engine = 'View' AND NOT startsWith(name, '_cc_scratch_')" + _CATALOG_LIMIT
        ).bindparams(bindparam("database", type_=String()))
        try:
            state.views[database] = {
                row.name: _ViewRow(row.as_select, row.create_table_query, row.definer)
                for row in connection.execute(with_internal_query_formats(statement), {"database": database})
            }
        except SQLAlchemyError as ex:
            raise EntityComparisonError("view", None, schema, None, None, f"cannot read view catalog: {ex}") from ex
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
    heredocs: dict[str, int] = {}
    while index < len(sql):
        kind, end = _next_sql_token(sql, index, heredocs)
        if kind == _SQL_TOKEN_INVALID:
            raise ValueError("cannot tokenize SQL")
        if kind != _SQL_TOKEN_TRIVIA:
            yield kind, index, end
        index = end


def _view_head(create_query: str) -> tuple[str | None, str | None, str | None]:
    """Read SQL SECURITY and DEFINER from the stored CREATE VIEW header."""
    tokens = iter(_tokens(create_query))
    if [create_query[start:end].upper() for _, start, end in (next(tokens, (0, 0, 0)), next(tokens, (0, 0, 0)))] != ["CREATE", "VIEW"]:
        raise ValueError("expected a stored CREATE VIEW statement")
    next(tokens, None)  # View name or database.
    depth = 0
    mode = definer = column_sql = None
    column_start = None
    qualified_name = False
    for kind, start, end in tokens:
        if qualified_name:
            qualified_name = False
        elif create_query[start:end] == "." and depth == 0:
            qualified_name = True
        elif kind == _SQL_TOKEN_OPEN_PAREN:
            if depth == 0 and column_start is None:
                column_start = end
            depth += 1
        elif kind == _SQL_TOKEN_CLOSE_PAREN:
            depth -= 1
            if depth == 0 and column_start is not None and column_sql is None:
                column_sql = create_query[column_start:start]
        elif kind == _SQL_TOKEN_WORD and depth == 0:
            word = create_query[start:end].upper()
            if word == "AS":
                if next(tokens, None) is not None:
                    return mode, definer, column_sql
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
            f"SELECT * FROM (EXPLAIN AST {select.replace('%', '%%')}\n) LIMIT 18446744073709551615",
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


@comparators.dispatch_for("schema", qualifier="clickhousedb", priority=DispatchPriority.LAST)
def _compare_clickhouse_entities(context: AutogenContext, upgrade_ops: ops.UpgradeOps, schemas: set[str | None]) -> None:
    if context.opts.get(COMPARE_ENTITIES_OPT) is False:
        return
    registries: list[dict[_EntityKey, ClickHouseEntity]] = [
        metadata.info[_ENTITY_INFO_KEY] for metadata in util.to_list(context.metadata, []) if _ENTITY_INFO_KEY in metadata.info
    ]
    if not registries:
        return
    declared_views = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseView)]
    declared_functions = [entity for registry in registries for entity in registry.values() if isinstance(entity, ClickHouseFunction)]
    view_drop = context.opts.get(DROP_UNDECLARED_VIEWS_OPT)
    function_drop = context.opts.get(DROP_UNDECLARED_FUNCTIONS_OPT)
    if not declared_views and view_drop is None:
        logger.info("No ClickHouse views registered. Live views are not compared")
    if not declared_functions and function_drop is None:
        logger.info("No ClickHouse SQL functions registered. Live SQL functions are not compared")
    manage_views = bool(declared_views) or view_drop is True
    manage_functions = bool(declared_functions) or function_drop is True
    if not manage_views and not manage_functions:
        return
    connection = context.connection
    assert connection is not None
    state = _comparison_state(context)
    database = ""
    if manage_views:
        if state.database is None:
            try:
                state.database = _database_name(connection, None)
            except SQLAlchemyError as ex:
                raise EntityComparisonError("view", None, None, None, None, f"cannot read current database: {ex}") from ex
        assert state.database is not None
        database = state.database

    def canonical(key: _EntityKey) -> _EntityKey:
        return (key[0], None, key[2]) if key[1] == database else key

    declared: dict[_EntityKey, ClickHouseEntity] = {}
    entities: list[ClickHouseEntity] = [*declared_views, *declared_functions]
    for entity in entities:
        key = canonical(_entity_key(entity))
        if key in declared and not _entities_match(declared[key], entity):
            kind, schema, name = key
            raise EntityComparisonError(kind, name, schema, entity, None, "conflicting declarations for the same entity")
        declared[key] = entity
    old_views: dict[_EntityKey, _ViewRow] = {}
    if manage_views:
        compared_schemas = {
            None if schema == database else schema
            for schema in schemas | {view.schema for view in declared_views}
            if (schema or database) not in _SYSTEM_DATABASES
        }
        for schema in sorted(compared_schemas, key=lambda schema: schema or ""):
            for name, row in _view_catalog(connection, state, schema or database, schema).items():
                old_views["view", schema, name] = row
    old_functions: dict[_EntityKey, str] = {}
    if manage_functions:
        old_functions = {("function", None, name): sql for name, sql in _function_catalog(connection, state).items()}

    tables = [
        op
        for op in upgrade_ops.ops
        if not isinstance(op, ops.DropTableOp)
        or (
            canonical(("view", op.schema, op.table_name)) not in old_views
            and not (manage_views and op.table_name.startswith(_SCRATCH_PREFIX) and op.table_kw.get("clickhousedb_table_type") == "view")
        )
    ]
    view_drops: list[ops.MigrateOperation] = []
    function_creates: list[ops.MigrateOperation] = []
    view_creates: list[ops.MigrateOperation] = []
    function_drops: list[ops.MigrateOperation] = []
    dependencies = {key: {canonical(_entity_key(dep)) for dep in entity.depends_on} for key, entity in declared.items()}
    drop_views = view_drop is True or (view_drop is None and bool(declared_views))
    dropped = ((old_views.keys() - declared.keys()) if drop_views else set()) | (
        (old_functions.keys() - declared.keys()) if function_drop is True else set()
    )
    dependencies.update({key: set() for key in dropped})
    affected: set[_EntityKey] = set()
    for key in _ordered(dependencies):
        dependency_changed = bool(dependencies[key] & affected)
        if dependency_changed:
            affected.add(key)
        kind, schema, name = key
        new = declared.get(key)
        if isinstance(new, ClickHouseView):
            schema = new.schema
        parents = {"schema_name": schema} if kind == "view" else {}
        if not context.run_name_filters(name, kind, parents):  # type: ignore[arg-type] # Alembic accepts extension types.
            continue
        old: ClickHouseEntity | None = None
        column_sql = None
        try:
            if key in old_views:
                row = old_views[key]
                mode, definer, column_sql = _view_head(row.create_query)
                old = ClickHouseView(name, row.select, schema, definer=row.definer or definer, sql_security=mode)
            elif key in old_functions:
                old = ClickHouseFunction(name, _function_expression(name, old_functions[key]))
            filtered = new if new is not None else old
            assert filtered is not None
            if not context.run_object_filters(filtered, name, kind, new is None, old if new is not None else None):  # type: ignore[arg-type]
                continue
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
                        columns_changed = len(old_columns) != len(new.columns) or any(
                            previous.name != column.name
                            or previous.nullable != ClickHouseDDLHelper.column_nullable(column)
                            or context.migration_context.impl.compare_type(previous, column)
                            for previous, column in zip(old_columns, new.columns)
                        )
                    desired_definer = new.definer
                    if desired_definer is not None and desired_definer.lower() == "current_user":
                        if state.current_user is None:
                            state.current_user = connection.execute(with_internal_query_formats(text("SELECT currentUser()"))).scalar_one()
                        desired_definer = state.current_user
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
            elif isinstance(old, ClickHouseView):
                view_drops.append(
                    DropClickHouseViewOp(
                        name,
                        schema=schema,
                        existing_select=old.select,
                        existing_definer=old.definer,
                        existing_sql_security=old.sql_security,
                        existing_columns=_view_columns(connection, state, schema or database, name, column_sql) or None,
                    )
                )
            elif isinstance(old, ClickHouseFunction):
                function_drops.append(DropClickHouseFunctionOp(name, existing_expression=old.expression))
            affected.add(key)
            logger.info("Detected %s ClickHouse %s %s", "removed" if new is None else "added" if old is None else "changed", kind, name)
        except (SQLAlchemyError, ValueError) as ex:
            raise EntityComparisonError(kind, name, schema, new, old, str(ex)) from ex
    upgrade_ops.ops[:] = [*view_drops, *function_creates, *tables, *view_creates, *function_drops]
