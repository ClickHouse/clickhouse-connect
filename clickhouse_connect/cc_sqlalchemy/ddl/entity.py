"""Metadata declarations for ClickHouse databases, views, materialized views, and SQL functions."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, TypeAlias

from sqlalchemy import Column, MetaData

from clickhouse_connect.cc_sqlalchemy.ddl.refresh import ClickHouseRefresh
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import TableEngine

_ENTITY_INFO_KEY = "clickhousedb_entities"
_EntityKey: TypeAlias = tuple[Literal["view", "materialized_view", "function", "database"], str | None, str]


def _view_columns(columns: Sequence[Column[Any]] | None) -> tuple[Column[Any], ...] | None:
    if columns is None:
        return None
    result = tuple(columns)
    if not result:
        raise ValueError("columns must contain at least one Column")
    if not all(isinstance(column, Column) for column in result):
        raise TypeError("columns must contain SQLAlchemy Column objects")
    return result


def _normalize_sql_security(sql_security: str | None) -> str | None:
    if sql_security is None:
        return None
    mode = sql_security.upper()
    if mode not in ("DEFINER", "INVOKER", "NONE"):
        raise ValueError("sql_security must be DEFINER, INVOKER, or NONE")
    return mode


def _normalize_mv_sql_security(sql_security: str | None) -> str | None:
    mode = _normalize_sql_security(sql_security)
    if mode == "INVOKER":
        raise ValueError("SQL SECURITY INVOKER is not supported for materialized views")
    return mode


def _validate_mv_storage(
    to_table: str | None,
    to_schema: str | None,
    engine: TableEngine | str | None,
    refresh: ClickHouseRefresh | None,
    empty: bool,
) -> None:
    if (to_table is not None) == (engine is not None):
        raise ValueError("create_clickhouse_materialized_view requires exactly one of to_table or engine")
    if to_schema is not None and to_table is None:
        raise ValueError("to_schema requires to_table")
    if empty and refresh is None:
        raise ValueError("empty requires refresh")
    if refresh is not None and not isinstance(refresh, ClickHouseRefresh):
        raise ValueError("refresh must be a ClickHouseRefresh")
    if engine is not None and not (isinstance(engine, TableEngine) or isinstance(engine, str) and engine.strip()):
        raise ValueError("engine must be a TableEngine or a non-empty string")


@dataclass(frozen=True)
class ClickHouseDatabase:
    """A database with an optional SQL engine expression and comment."""

    name: str
    engine: str | None = None
    comment: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("database name must be a non-empty string")
        if self.engine is not None and (not isinstance(self.engine, str) or not self.engine.strip()):
            raise ValueError("database engine must be a non-empty string or None")


@dataclass(frozen=True)
class ClickHouseFunction:
    """A server-global SQL function with a raw SQL lambda expression."""

    name: str
    expression: str
    depends_on: Sequence[ClickHouseEntity] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "depends_on", _dependencies(self.depends_on))


@dataclass(frozen=True)
class ClickHouseView:
    """An ordinary view. A schema of None uses the connection's default database."""

    name: str
    select: str
    schema: str | None = None
    columns: Sequence[Column[Any]] | None = None
    definer: str | None = None
    sql_security: str | None = None
    depends_on: Sequence[ClickHouseEntity] = ()

    def __post_init__(self) -> None:
        if self.schema == "":
            raise ValueError("schema must be a database name or None")
        object.__setattr__(self, "columns", _view_columns(self.columns))
        object.__setattr__(self, "sql_security", _normalize_sql_security(self.sql_security))
        object.__setattr__(self, "depends_on", _dependencies(self.depends_on))


@dataclass(frozen=True)
class ClickHouseMaterializedView:
    """A materialized view. A schema of None uses the connection's default database."""

    name: str
    select: str
    to_table: str | None = None
    to_schema: str | None = None
    engine: TableEngine | str | None = None
    refresh: ClickHouseRefresh | None = None
    empty: bool = False
    comment: str | None = None
    schema: str | None = None
    columns: Sequence[Column[Any]] | None = None
    definer: str | None = None
    sql_security: str | None = None
    depends_on: Sequence[ClickHouseEntity] = ()

    def __post_init__(self) -> None:
        if self.schema == "":
            raise ValueError("schema must be a database name or None")
        _validate_mv_storage(self.to_table, self.to_schema, self.engine, self.refresh, self.empty)
        object.__setattr__(self, "columns", _view_columns(self.columns))
        object.__setattr__(self, "sql_security", _normalize_mv_sql_security(self.sql_security))
        object.__setattr__(self, "depends_on", _dependencies(self.depends_on))


ClickHouseEntity: TypeAlias = ClickHouseFunction | ClickHouseView | ClickHouseMaterializedView


def _dependencies(entities: Sequence[ClickHouseEntity]) -> tuple[ClickHouseEntity, ...]:
    result = tuple(entities)
    if not all(isinstance(entity, ClickHouseEntity) for entity in result):
        raise TypeError("depends_on must contain ClickHouse entity objects")
    return result


def _entity_key(entity: ClickHouseEntity | ClickHouseDatabase) -> _EntityKey:
    if isinstance(entity, ClickHouseView):
        return "view", entity.schema, entity.name
    if isinstance(entity, ClickHouseMaterializedView):
        return "materialized_view", entity.schema, entity.name
    if isinstance(entity, ClickHouseDatabase):
        return "database", None, entity.name
    return "function", None, entity.name


def _mv_options(entity: ClickHouseMaterializedView) -> tuple[object, ...]:
    engine = entity.engine.compile() if isinstance(entity.engine, TableEngine) else entity.engine
    return entity.to_table, entity.to_schema, engine, entity.refresh, entity.empty, entity.comment


def _entities_match(left: ClickHouseEntity | ClickHouseDatabase | None, right: ClickHouseEntity | ClickHouseDatabase) -> bool:
    if left is right or left == right:
        return True
    if left is None or _entity_key(left) != _entity_key(right):
        return False
    if isinstance(left, ClickHouseDatabase) or isinstance(right, ClickHouseDatabase):
        return False
    if len(left.depends_on) != len(right.depends_on) or not all(
        _entities_match(old, new) for old, new in zip(left.depends_on, right.depends_on)
    ):
        return False
    if isinstance(left, ClickHouseFunction) and isinstance(right, ClickHouseFunction):
        return left.expression == right.expression
    assert not isinstance(left, ClickHouseFunction) and not isinstance(right, ClickHouseFunction)
    if isinstance(left, ClickHouseMaterializedView) and isinstance(right, ClickHouseMaterializedView):
        if _mv_options(left) != _mv_options(right):
            return False
    if (left.select, left.definer, left.sql_security) != (right.select, right.definer, right.sql_security):
        return False
    if left.columns is None or right.columns is None:
        return left.columns is right.columns

    # Import the dialect only when two declarations need a structural column comparison.
    from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
    from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import column_specification

    dialect = ClickHouseDialect(paramstyle="named")
    return [column_specification(dialect, column) for column in left.columns] == [
        column_specification(dialect, column) for column in right.columns
    ]


def register_entities(metadata: MetaData, entities: Iterable[ClickHouseEntity | ClickHouseDatabase]) -> None:
    """Register entities for Alembic autogenerate. MetaData.create_all does not create them."""
    registry: dict[_EntityKey, ClickHouseEntity | ClickHouseDatabase] = dict(metadata.info.get(_ENTITY_INFO_KEY, {}))
    for entity in entities:
        if not isinstance(entity, ClickHouseEntity | ClickHouseDatabase):
            raise TypeError("entities must contain ClickHouse entity objects")
        key = _entity_key(entity)
        kind, schema, name = key
        if (kind == "view" and ("materialized_view", schema, name) in registry) or (
            kind == "materialized_view" and ("view", schema, name) in registry
        ):
            raise ValueError(f"Conflicting ClickHouse entity {key!r}")
        previous = registry.setdefault(key, entity)
        if not _entities_match(previous, entity):
            raise ValueError(f"Conflicting ClickHouse entity {key!r}")
    for entity in registry.values():
        if isinstance(entity, ClickHouseDatabase):
            continue
        for dependency in entity.depends_on:
            if not _entities_match(registry.get(_entity_key(dependency)), dependency):
                raise ValueError(f"Dependency {_entity_key(dependency)!r} of {_entity_key(entity)!r} is not registered")
    metadata.info[_ENTITY_INFO_KEY] = registry
