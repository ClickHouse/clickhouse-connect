"""Metadata declarations for ClickHouse views and SQL functions."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, TypeAlias

from sqlalchemy import Column, MetaData

_ENTITY_INFO_KEY = "clickhousedb_entities"
_EntityKey: TypeAlias = tuple[Literal["view", "function"], str | None, str]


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


ClickHouseEntity: TypeAlias = ClickHouseFunction | ClickHouseView


def _dependencies(entities: Sequence[ClickHouseEntity]) -> tuple[ClickHouseEntity, ...]:
    result = tuple(entities)
    if not all(isinstance(entity, (ClickHouseView, ClickHouseFunction)) for entity in result):
        raise TypeError("depends_on must contain ClickHouse entity objects")
    return result


def _entity_key(entity: ClickHouseEntity) -> _EntityKey:
    if isinstance(entity, ClickHouseView):
        return "view", entity.schema, entity.name
    return "function", None, entity.name


def _entities_match(left: ClickHouseEntity | None, right: ClickHouseEntity) -> bool:
    if left is right or left == right:
        return True
    if left is None or _entity_key(left) != _entity_key(right):
        return False
    if len(left.depends_on) != len(right.depends_on) or not all(
        _entities_match(old, new) for old, new in zip(left.depends_on, right.depends_on)
    ):
        return False
    if isinstance(left, ClickHouseFunction) and isinstance(right, ClickHouseFunction):
        return left.expression == right.expression
    assert isinstance(left, ClickHouseView) and isinstance(right, ClickHouseView)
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


def register_entities(metadata: MetaData, entities: Iterable[ClickHouseEntity]) -> None:
    """Register entities for Alembic autogenerate. MetaData.create_all does not create them."""
    registry: dict[_EntityKey, ClickHouseEntity] = dict(metadata.info.get(_ENTITY_INFO_KEY, {}))
    for entity in entities:
        if not isinstance(entity, (ClickHouseView, ClickHouseFunction)):
            raise TypeError("entities must contain ClickHouse entity objects")
        key = _entity_key(entity)
        previous = registry.setdefault(key, entity)
        if not _entities_match(previous, entity):
            raise ValueError(f"Conflicting ClickHouse entity {key!r}")
    for entity in registry.values():
        for dependency in entity.depends_on:
            if not _entities_match(registry.get(_entity_key(dependency)), dependency):
                raise ValueError(f"Dependency {_entity_key(dependency)!r} of {_entity_key(entity)!r} is not registered")
    metadata.info[_ENTITY_INFO_KEY] = registry
