from sqlalchemy import Table
from sqlalchemy.dialects import registry

from clickhouse_connect import driver_name
from clickhouse_connect.cc_sqlalchemy import types
from clickhouse_connect.cc_sqlalchemy._compat import register_clickhouse_alias
from clickhouse_connect.cc_sqlalchemy.datatypes.base import schema_types
from clickhouse_connect.cc_sqlalchemy.ddl import tableengine as engines
from clickhouse_connect.cc_sqlalchemy.ddl.dictionary import Dictionary
from clickhouse_connect.cc_sqlalchemy.ddl.entity import (
    ClickHouseDatabase,
    ClickHouseEntity,
    ClickHouseFunction,
    ClickHouseMaterializedView,
    ClickHouseView,
    register_entities,
)
from clickhouse_connect.cc_sqlalchemy.ddl.index import ClickHouseIndex
from clickhouse_connect.cc_sqlalchemy.ddl.projection import ClickHouseProjection
from clickhouse_connect.cc_sqlalchemy.ddl.refresh import ClickHouseRefresh
from clickhouse_connect.cc_sqlalchemy.sql import ClickHouseSelect, cte, final, sample, select
from clickhouse_connect.cc_sqlalchemy.sql.clauses import ArrayJoin, ClickHouseJoin, Lambda, array_join, ch_join, json_subcolumn
from clickhouse_connect.dbapi.cursor import Cursor

registry.register("clickhousedb", "clickhouse_connect.cc_sqlalchemy.dialect", "ClickHouseDialect")
registry.register("clickhousedb.connect", "clickhouse_connect.cc_sqlalchemy.dialect", "ClickHouseDialect")
registry.register("clickhouse.connect", "clickhouse_connect.cc_sqlalchemy.dialect", "ClickHouseDialect")
registry.register("clickhouse.async", "clickhouse_connect.cc_sqlalchemy.asyncio", "ClickHouseAsyncDialect")
registry.register("clickhousedb.async", "clickhouse_connect.cc_sqlalchemy.asyncio", "ClickHouseAsyncDialect")

dialect_name = driver_name
ischema_names = schema_types
register_clickhouse_alias()

CH_DIALECT = dialect_name
ClickhouseDictionary = Dictionary

__all__ = [
    "dialect_name",
    "CH_DIALECT",
    "ischema_names",
    "array_join",
    "ArrayJoin",
    "ch_join",
    "ClickHouseJoin",
    "json_subcolumn",
    "Lambda",
    "cte",
    "final",
    "sample",
    "select",
    "ClickHouseSelect",
    "Dictionary",
    "ClickhouseDictionary",
    "ClickHouseIndex",
    "ClickHouseProjection",
    "ClickHouseRefresh",
    "ClickHouseDatabase",
    "ClickHouseEntity",
    "ClickHouseFunction",
    "ClickHouseMaterializedView",
    "ClickHouseView",
    "register_entities",
    "engines",
    "types",
    "Cursor",
    "Table",
]
