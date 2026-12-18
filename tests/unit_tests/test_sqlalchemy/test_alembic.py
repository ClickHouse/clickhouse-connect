from io import StringIO
from types import MappingProxyType, SimpleNamespace
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from alembic.autogenerate import render
from alembic.autogenerate.api import AutogenContext, render_python_code
from alembic.ddl.impl import DefaultImpl
from alembic.operations import Operations, ops
from alembic.runtime.migration import MigrationContext
from alembic.util import CommandError
from sqlalchemy import Column, Index, Integer, MetaData, String, Table, TypeDecorator, literal_column, text
from sqlalchemy.exc import NoSuchTableError
from sqlalchemy.schema import CreateTable

from clickhouse_connect import cc_sqlalchemy
from clickhouse_connect.cc_sqlalchemy import ClickHouseFunction, ClickHouseMaterializedView, ClickHouseView, engines, types
from clickhouse_connect.cc_sqlalchemy.alembic import (
    ClickHouseImpl,
    ClickHouseIndex,
    ClickHouseProjection,
    ClickHouseRefresh,
    clickhouse_writer,
    include_object,
    patch_alembic_version,
)
from clickhouse_connect.cc_sqlalchemy.alembic.operations import (
    _AddClickHouseIndexesOp,
    _AddClickHouseIndexOp,
    _AddClickHouseProjectionOp,
    _AddClickHouseProjectionsOp,
    _CreateClickHouseDictionaryOp,
    _CreateClickHouseMaterializedViewOp,
    _DropClickHouseDictionaryOp,
    _DropClickHouseIndexesOp,
    _DropClickHouseIndexOp,
    _DropClickHouseMaterializedViewOp,
    _DropClickHouseProjectionOp,
    _DropClickHouseProjectionsOp,
    _MaterializeClickHouseIndexOp,
    _MaterializeClickHouseProjectionOp,
    _ModifyClickHouseMaterializedViewQueryOp,
    _ModifyClickHouseMaterializedViewRefreshOp,
    _ModifyClickHouseTableSettingsOp,
    _ReloadClickHouseDictionaryOp,
    _ResetClickHouseTableSettingsOp,
)
from clickhouse_connect.cc_sqlalchemy.alembic.utils import make_include_name, make_include_object
from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name
from clickhouse_connect.cc_sqlalchemy.ddl.dictionary import Dictionary
from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import (
    CollapsingMergeTree,
    MergeTree,
    ReplacingMergeTree,
    ReplicatedMergeTree,
    VersionedCollapsingMergeTree,
    build_engine,
)
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.cc_sqlalchemy.sql import full_table
from clickhouse_connect.driver.binding import format_str


def test_ddl_compiler():
    dialect = ClickHouseDialect()
    metadata = MetaData()
    table = Table("my_table", metadata, Column("id", Integer), MergeTree(order_by=("id",)))

    # Create Table
    create_sql = str(CreateTable(table).compile(dialect=dialect))
    assert "CREATE TABLE `my_table` (`id` INTEGER) Engine MergeTree  ORDER BY (id)" in create_sql

    compiler = dialect.ddl_compiler(dialect, None)

    # Mocking Alembic Op objects
    class MockOp:
        def __init__(self, table, column):
            self.element = table
            self.column = column

    # Add Column
    add_col_op = MockOp(table, Column("name", String))
    add_sql = compiler.visit_add_column(add_col_op)
    assert add_sql == "ALTER TABLE `my_table` ADD COLUMN `name` VARCHAR"

    # Drop Column
    drop_col_op = MockOp(table, Column("old_col", String))
    drop_sql = compiler.visit_drop_column(drop_col_op)
    assert drop_sql == "ALTER TABLE `my_table` DROP COLUMN `old_col`"


def test_dictionary_ddl():
    dialect = ClickHouseDialect()
    metadata = MetaData()
    dictionary = Dictionary(
        "my_dict",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("val", String),
        source="CLICKHOUSE(QUERY 'SELECT id, val FROM source')",
        layout="FLAT()",
        lifetime="MIN 0 MAX 1000",
    )

    # Create Dictionary
    # We use CreateTable construct because Dictionary mimics Table for metadata
    create_sql = str(CreateTable(dictionary).compile(dialect=dialect))
    assert "CREATE DICTIONARY `my_dict`" in create_sql
    assert "`id` INTEGER" in create_sql
    assert "SOURCE(CLICKHOUSE(QUERY 'SELECT id, val FROM source'))" in create_sql
    assert "LAYOUT(FLAT())" in create_sql
    assert "LIFETIME(MIN 0 MAX 1000)" in create_sql


def test_engine_repr():
    # Test that engine repr returns Python code for constructor
    engine = MergeTree(order_by="id", partition_by="date")
    repr_str = repr(engine)
    # The repr should match the constructor args.
    # Note: kwargs order might vary, so check components
    assert "MergeTree(" in repr_str
    assert "order_by='id'" in repr_str
    assert "partition_by='date'" in repr_str

    replacing = ReplacingMergeTree(version="ts", is_deleted="deleted", order_by="id")
    replacing_repr = repr(replacing)
    assert "version='ts'" in replacing_repr
    assert "is_deleted='deleted'" in replacing_repr

    legacy_alias_repr = repr(ReplacingMergeTree(ver="ts", order_by="id"))
    assert "version='ts'" in legacy_alias_repr
    assert "ver=" not in legacy_alias_repr


def test_shared_engine_maps_to_base():
    """ClickHouse Cloud returns SharedMergeTree — build_engine should strip the Shared prefix."""
    engine = build_engine("SharedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY id")
    assert engine is not None
    assert engine.name == "MergeTree"
    assert repr(engine) == "MergeTree(order_by='id')"

    rmt = build_engine("SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver) ORDER BY id")
    assert rmt is not None
    assert rmt.name == "ReplacingMergeTree"
    assert "version='ver'" in repr(rmt)


def test_reflected_engine_repr_is_safe():
    engine = build_engine("MergeTree ORDER BY id")
    assert engine is not None
    assert repr(engine) == "MergeTree(order_by='id')"


def test_reflected_engine_repr_round_trips():
    """Reflected engines must produce repr() that evals back into a valid engine."""

    cases = [
        "MergeTree ORDER BY id",
        "MergeTree PARTITION BY toYYYYMM(ts) ORDER BY id SETTINGS index_granularity = 1024",
        "ReplacingMergeTree(ver, deleted) ORDER BY id",
        "ReplicatedMergeTree('/zk/path', 'r1') ORDER BY id",
        "CollapsingMergeTree(sign) ORDER BY id",
        "VersionedCollapsingMergeTree(sign, ver) ORDER BY id",
    ]
    for full_engine in cases:
        engine = build_engine(full_engine)
        assert engine is not None, f"build_engine returned None for {full_engine}"
        r = repr(engine)
        reconstructed = eval(
            r,
            {
                "MergeTree": MergeTree,
                "ReplacingMergeTree": ReplacingMergeTree,
                "ReplicatedMergeTree": ReplicatedMergeTree,
                "CollapsingMergeTree": CollapsingMergeTree,
                "VersionedCollapsingMergeTree": VersionedCollapsingMergeTree,
            },
        )
        assert reconstructed.name == engine.name, f"name mismatch for {full_engine}: {r}"


def test_reflected_replacing_merge_tree_preserves_positional_args():
    engine = build_engine("ReplacingMergeTree(ts, deleted) ORDER BY id")
    assert engine is not None
    assert "version='ts'" in repr(engine)
    assert "is_deleted='deleted'" in repr(engine)
    assert "order_by='id'" in repr(engine)


def test_reflected_replicated_merge_tree_preserves_positional_args():
    engine = build_engine("ReplicatedMergeTree('/clickhouse/tables/{shard}', '{replica}') ORDER BY id")
    assert engine is not None
    assert "zk_path='/clickhouse/tables/{shard}'" in repr(engine)
    assert "replica='{replica}'" in repr(engine)


def test_reflected_replicated_merge_tree_handles_commas_in_quoted_args():
    engine = build_engine("ReplicatedMergeTree('/clickhouse/tables/shard,blue', '{replica}') ORDER BY id")
    assert engine is not None
    assert "zk_path='/clickhouse/tables/shard,blue'" in repr(engine)
    assert "replica='{replica}'" in repr(engine)


def test_engine_repr_supports_text_expressions_and_ttl():
    engine = ReplacingMergeTree(
        version="clickhouse_created_at",
        partition_by=(text("toStartOfDay(timestamp)"), "resource_type"),
        order_by=(text("toStartOfDay(timestamp)"), "resource_type", "workload_identity", "id"),
        ttl=text("toDateTime(timestamp) + INTERVAL 30 DAY"),
    )

    compiled = engine.compile()
    assert "ORDER BY (toStartOfDay(timestamp),resource_type,workload_identity,id)" in compiled
    assert "PARTITION BY (toStartOfDay(timestamp),resource_type)" in compiled
    assert "TTL toDateTime(timestamp) + INTERVAL 30 DAY" in compiled

    repr_str = repr(engine)
    assert "sa.text('toStartOfDay(timestamp)')" in repr_str
    assert "ttl=sa.text('toDateTime(timestamp) + INTERVAL 30 DAY')" in repr_str


def test_reflected_engine_repr_keeps_ttl_separate_from_order_by():
    engine = build_engine(
        "ReplacingMergeTree(version, deleted) "
        "PARTITION BY (toStartOfDay(timestamp), resource_type) "
        "ORDER BY (toStartOfDay(timestamp), resource_type, workload_identity, id) "
        "TTL toDateTime(timestamp) + INTERVAL 30 DAY"
    )

    assert engine is not None
    repr_str = repr(engine)
    assert "ttl='toDateTime(timestamp) + INTERVAL 30 DAY'" in repr_str
    assert "order_by='(toStartOfDay(timestamp), resource_type, workload_identity, id)'" in repr_str


def test_boolean_type_supports_create_table_reverse():
    table = Table("flag_events", MetaData(), Column("flag", types.Boolean(), nullable=False), MergeTree(order_by="flag"))
    op = ops.CreateTableOp.from_table(table)
    reversed_op = op.reverse()
    assert reversed_op.table_name == "flag_events"


def test_clickhouse_impl_registration():
    assert DefaultImpl.get_by_dialect(ClickHouseDialect()) is ClickHouseImpl
    context = MigrationContext.configure(dialect_name="clickhousedb")
    assert isinstance(context.impl, ClickHouseImpl)


def test_clickhouse_impl_current_database_uses_internal_query_formats():
    result = Mock()
    result.scalar.return_value = "default"
    connection = Mock()
    connection.execute.return_value = result
    opts = {"include_schemas": True}

    ClickHouseImpl(ClickHouseDialect(), connection, False, False, StringIO(), opts)

    connection.execute.assert_called_once()
    statement = connection.execute.call_args[0][0]
    assert str(statement) == "SELECT currentDatabase()"
    assert statement.get_execution_options()["query_formats"] == {"String": "string"}
    assert opts["version_table_schema"] == "default"


def test_clickhouse_impl_adds_tag_through_dialect_driver_connection():
    class DriverClient:
        def __init__(self):
            self.tags = []

        def _add_integration_tag(self, name):
            self.tags.append(name)

    class DriverDialect(ClickHouseDialect):
        def get_driver_connection(self, connection):
            assert connection is adapted_connection
            return driver_client

    driver_client = DriverClient()
    adapted_connection = object()
    pool_connection = SimpleNamespace(dbapi_connection=adapted_connection)
    connection = Mock()
    connection.connection = pool_connection

    ClickHouseImpl(DriverDialect(), connection, False, False, StringIO(), {})

    assert driver_client.tags == ["alembic"]


@pytest.mark.parametrize(
    "opts",
    [
        {},
        {"include_schemas": False},
        {"include_schemas": True, "version_table_schema": ""},
        {"include_schemas": True, "version_table_schema": "migration_db"},
    ],
    ids=["default", "schemas-disabled", "empty-schema", "explicit-schema"],
)
def test_clickhouse_impl_skips_unneeded_current_database_lookup(opts):
    connection = Mock()
    original_opts = opts.copy()

    ClickHouseImpl(ClickHouseDialect(), connection, False, False, StringIO(), opts)

    connection.execute.assert_not_called()
    assert opts == original_opts


@pytest.mark.parametrize("include_schemas", [False, True])
@pytest.mark.parametrize(
    "schema_opts",
    [{}, {"version_table_schema": None}, {"version_table_schema": ""}, {"version_table_schema": "migration_db"}],
    ids=["omitted-schema", "none-schema", "empty-schema", "explicit-schema"],
)
def test_alembic_offline_schema_configuration(include_schemas, schema_opts):
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect=ClickHouseDialect(),
        opts={"as_sql": True, "output_buffer": buffer, "include_schemas": include_schemas, **schema_opts},
    )

    assert buffer.getvalue() == ""
    assert context._version.schema == schema_opts.get("version_table_schema")

    context._ensure_version_table()
    Operations(context).add_column("events", Column("value", types.UInt32(), nullable=False))

    sql = buffer.getvalue()
    version_table = "`migration_db`.`alembic_version`" if schema_opts.get("version_table_schema") else "`alembic_version`"
    assert f"CREATE TABLE {version_table}" in sql
    assert "Engine MergeTree" in sql
    assert "ALTER TABLE `events` ADD COLUMN `value` UInt32;" in sql
    assert "SELECT" not in sql


def test_render_type_uses_clickhouse_names():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    assert context.impl.render_type(types.Int32(), None) == "Int32"
    assert context.impl.render_type(types.DateTime64(3, "UTC"), None) == "DateTime64(3, 'UTC')"


def test_render_type_enum_emits_valid_python():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})

    enum8 = types.Enum8(keys=["new", "accepted"], values=[0, 1])
    rendered_enum8 = context.impl.render_type(enum8, None)
    assert rendered_enum8 == "Enum8(keys=['new', 'accepted'], values=[0, 1])"

    enum16 = types.Enum16(keys=["pending", "complete"], values=[300, 600])
    rendered_enum16 = context.impl.render_type(enum16, None)
    assert rendered_enum16 == "Enum16(keys=['pending', 'complete'], values=[300, 600])"

    nullable_enum = types.Nullable(types.Enum8(keys=["new", "accepted"], values=[0, 1]))
    rendered_nullable = context.impl.render_type(nullable_enum, None)
    assert rendered_nullable == "Nullable(Enum8(keys=['new', 'accepted'], values=[0, 1]))"

    namespace = {}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    rebuilt = eval(rendered_enum8, namespace)
    assert rebuilt.name == enum8.name
    rebuilt_nullable = eval(rendered_nullable, namespace)
    assert rebuilt_nullable.name == nullable_enum.name


def test_render_type_enum_with_special_chars_in_keys():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})

    enum_special = types.Enum8(keys=["it's", "a-b", "with space"], values=[0, 1, 2])
    rendered = context.impl.render_type(enum_special, None)

    namespace = {}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    rebuilt = eval(rendered, namespace)
    assert rebuilt.name == enum_special.name


def test_render_type_containers_with_enum_emit_valid_python():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    enum8 = types.Enum8(keys=["new", "accepted"], values=[0, 1])
    enum_kwarg = "Enum8(keys=['new', 'accepted'], values=[0, 1])"

    cases = {
        types.Array(enum8): f"Array({enum_kwarg})",
        types.Map(types.String, enum8): f"Map(String, {enum_kwarg})",
        types.Tuple(types.UInt32, enum8): f"Tuple(UInt32, {enum_kwarg})",
        types.Array(types.Nullable(enum8)): f"Array(Nullable({enum_kwarg}))",
        types.Array(types.LowCardinality(enum8)): f"Array(LowCardinality({enum_kwarg}))",
        types.Array(types.Array(enum8)): f"Array(Array({enum_kwarg}))",
        types.Map(enum8, types.Array(enum8)): f"Map({enum_kwarg}, Array({enum_kwarg}))",
    }

    namespace = {}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    for type_obj, expected in cases.items():
        rendered = context.impl.render_type(type_obj, None)
        assert rendered == expected, f"{type_obj.name}: {rendered!r} != {expected!r}"
        rebuilt = eval(rendered, namespace)
        assert rebuilt.name == type_obj.name


def test_render_type_non_enum_containers_use_clickhouse_names():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})

    assert context.impl.render_type(types.Array(types.UInt32), None) == "Array(UInt32)"
    assert context.impl.render_type(types.Map(types.String, types.UInt32), None) == "Map(String, UInt32)"
    assert context.impl.render_type(types.Tuple(types.UInt32, types.String), None) == "Tuple(UInt32, String)"
    assert context.impl.render_type(types.Array(types.Nullable(types.String)), None) == "Array(Nullable(String))"
    assert context.impl.render_type(types.Array(types.DateTime64(3, "UTC")), None) == "Array(DateTime64(3, 'UTC'))"


def test_render_and_compare_variant_type():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    variant = sqla_type_from_name("Variant(UInt32, String, UInt32)")

    rendered = context.impl.render_type(variant, None)
    namespace = {"sqla_type_from_name": sqla_type_from_name}
    rebuilt = eval(rendered, namespace)

    assert rendered == "sqla_type_from_name('Variant(String, UInt32)')"
    assert rebuilt.name == variant.name

    inspector_column = Column("value", sqla_type_from_name("Variant(UInt32, String)"), nullable=False)
    matching_column = Column("value", sqla_type_from_name("Variant(String, UInt32, UInt32)"), nullable=False)
    different_column = Column("value", sqla_type_from_name("Variant(String, UInt64)"), nullable=False)
    assert context.impl.compare_type(inspector_column, matching_column) is False
    assert context.impl.compare_type(inspector_column, different_column) is True


@pytest.mark.parametrize(
    "variant_type",
    [
        sqla_type_from_name("Variant(Enum8('low' = 1, 'high' = 2), UInt32)"),
        sqla_type_from_name("Array(Variant(Enum8('low' = 1, 'high' = 2), UInt32))"),
        sqla_type_from_name("Map(String, Variant(UInt32, String))"),
        sqla_type_from_name("Tuple(Variant(UInt32, String), UInt64)"),
        sqla_type_from_name("Array(Tuple(Variant(UInt32, String), UInt64))"),
        sqla_type_from_name("Variant(BFloat16, String)"),
        sqla_type_from_name("Array(Variant(BFloat16, String))"),
        sqla_type_from_name("Map(String, Variant(BFloat16, String))"),
        sqla_type_from_name("Tuple(Variant(BFloat16, String), UInt64)"),
        sqla_type_from_name("Variant(Tuple(label String, count UInt32), UInt64)"),
        sqla_type_from_name("Array(Variant(Tuple(label String, count UInt32), UInt64))"),
    ],
    ids=[
        "enum",
        "array-enum",
        "map",
        "tuple",
        "array-tuple",
        "bfloat16",
        "array-bfloat16",
        "map-bfloat16",
        "tuple-bfloat16",
        "named-tuple",
        "array-named-tuple",
    ],
)
def test_render_variant_types_use_reflection_factory(variant_type):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})

    rendered = context.impl.render_type(variant_type, None)
    namespace = {"sqla_type_from_name": sqla_type_from_name}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    rebuilt = eval(compile(rendered, "<migration>", "eval"), namespace)

    assert "sqla_type_from_name(" in rendered
    assert "Variant(" in rendered
    assert rebuilt.name == variant_type.name


@pytest.mark.parametrize(
    "type_name",
    [
        "Nested(a String, b UInt32)",
        "Nested(state Enum8('it\\'s' = 1, 'ok' = 2), value UInt32)",
        "Tuple(a String, b UInt32)",
        "Tuple(`field name` String, b UInt32)",
        "Array(Nested(a String, b UInt32))",
        "Array(Tuple(a String, b UInt32))",
        "Array(Array(Tuple(a String, b UInt32)))",
        "Tuple(String, Tuple(a String, b UInt32))",
        "Tuple(a Array(Tuple(id UInt32, value String)), b Nullable(String))",
        "Map(String, Tuple(a String, b UInt32))",
        "Nullable(Tuple(a String, b UInt32))",
    ],
)
def test_render_type_named_containers_emit_lossless_python(type_name):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    type_obj = sqla_type_from_name(type_name)

    rendered = context.impl.render_type(type_obj, None)

    namespace = {"sqla_type_from_name": sqla_type_from_name}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    rebuilt = eval(rendered, namespace)
    assert rebuilt.name == type_obj.name


@pytest.mark.parametrize(
    "type_name",
    [
        "SimpleAggregateFunction(anyLast, UInt32)",
        "simpleaggregatefunction(anyLast, UInt32)",
        "AggregateFunction(uniq, UInt32)",
        "AggregateFunction(0, uniq, UInt32)",
        "AggregateFunction(1, uniq, UInt32)",
        "Array(Tuple(state AggregateFunction(1, uniq, UInt32)))",
        "AGGREGATEFUNCTION(uniq, UInt32)",
        "Array(SimpleAggregateFunction(anyLast, UInt32))",
        "Map(String, AggregateFunction(uniq, UInt32))",
        "Tuple(SimpleAggregateFunction(anyLast, UInt32), AggregateFunction(uniq, UInt32))",
        "Array(Tuple(SimpleAggregateFunction(sum, UInt64), AggregateFunction(max, UInt32)))",
        "Nullable(SimpleAggregateFunction(anyLast, UInt32))",
        "Nullable(AggregateFunction(uniq, UInt32))",
        "AggregateFunction(argMax, Tuple(value String, score UInt32), UInt32)",
        "SimpleAggregateFunction(min, UInt32)",
    ],
)
def test_render_type_aggregate_functions_emit_lossless_python(type_name):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    type_obj = sqla_type_from_name(type_name)

    rendered = context.impl.render_type(type_obj, None)

    namespace = {"sqla_type_from_name": sqla_type_from_name}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)
    rebuilt = eval(compile(rendered, "<migration>", "eval"), namespace)
    assert "sqla_type_from_name(" in rendered
    assert rebuilt.name == type_obj.name


def test_render_type_json_emits_valid_round_trip_python():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    json_types = [
        types.JSON(),
        types.JSON(max_dynamic_paths=0, max_dynamic_types=254),
        types.JSON(
            typed_paths={
                "SKIP": "Array(Tuple(id UInt32, value Nullable(String)))",
                "`quoted`": "UInt32",
                '"quoted"': "String",
                "a`b": "Variant(UInt32, String)",
                "literal%2Edot": "Dynamic",
                "nested": "JSON(`child` UInt64)",
            },
            max_dynamic_paths=13,
            max_dynamic_types=79,
            skip_paths=["ignored.path", "space path", "`skipped`", '"skipped"'],
            skip_regexps=["^private\\.", "quote'backslash\\", r"space value,\(test\)'\\end"],
        ),
    ]
    namespace = {}
    exec("from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import *", namespace)

    for json_type in json_types:
        rendered = context.impl.render_type(json_type, None)
        rebuilt = eval(rendered, namespace)
        if isinstance(rebuilt, type):
            rebuilt = rebuilt()
        assert rebuilt.name == json_type.name


def test_compare_type_normalizes_json_constructor_and_reflection():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column(
        "payload",
        sqla_type_from_name(
            "JSON(max_dynamic_types = 79, max_dynamic_paths = 13, `event.id` UInt32, SKIP `ignored`, SKIP REGEXP '^private\\\\.')"
        ),
        nullable=False,
    )
    metadata_column = Column(
        "payload",
        types.JSON(
            typed_paths={"event.id": types.UInt32},
            max_dynamic_paths=13,
            max_dynamic_types=79,
            skip_paths=["ignored"],
            skip_regexps=["^private\\."],
        ),
        nullable=False,
    )

    assert context.impl.compare_type(inspector_column, metadata_column) is False


@pytest.mark.parametrize(
    "inspector_type, wrapped_type",
    [
        (types.DateTime64(3, "UTC"), types.DateTime64(3, "UTC")),
        (types.Decimal(10, 2), types.Decimal(10, 2)),
    ],
    ids=["datetime64", "decimal"],
)
def test_compare_type_normalizes_type_decorator_spacing(inspector_type, wrapped_type):
    class WrappedClickHouseType(TypeDecorator):
        impl = wrapped_type
        cache_ok = True

    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("value", inspector_type, nullable=False)
    metadata_column = Column("value", WrappedClickHouseType(), nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is False


@pytest.mark.parametrize(
    "container",
    [
        "{}",
        "Array({})",
        "Tuple({})",
        "Array(Tuple({}))",
        "Nullable({})",
        "Map(String, {})",
        "Tuple(state {}, label String)",
        "Array(Tuple(`state value` {}, label String))",
        "Nested(state {})",
    ],
)
@pytest.mark.parametrize("aggregate_name", ["AggregateFunction", "aggregatefunction", "AGGREGATEFUNCTION"])
def test_compare_type_accepts_server_aggregate_version_pin(container, aggregate_name):
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    reflected = sqla_type_from_name(container.format("AggregateFunction(1, uniq, UInt32)"))
    # Parse the case variant before nesting it, as container types require canonical children.
    declared = sqla_type_from_name(f"{aggregate_name}(uniq, UInt32)")
    metadata = sqla_type_from_name(container.format(declared.name))
    assert context.impl.compare_type(Column("state", reflected, nullable=False), Column("state", metadata, nullable=False)) is False


@pytest.mark.parametrize(
    "inspector_name, metadata_name, different",
    [
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(uniq, UInt32)", False),
        ("AggregateFunction(7, uniq, UInt32)", "AggregateFunction(uniq, UInt32)", False),
        ("AggregateFunction(uniq, UInt32)", "AggregateFunction(1, uniq, UInt32)", True),
        ("AggregateFunction(uniq, UInt32)", "AggregateFunction(0, uniq, UInt32)", False),
        ("AggregateFunction(0, uniq, UInt32)", "AggregateFunction(uniq, UInt32)", False),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(0, uniq, UInt32)", True),
        ("AggregateFunction(0, uniq, UInt32)", "AggregateFunction(1, uniq, UInt32)", True),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(1, uniq, UInt32)", False),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(2, uniq, UInt32)", True),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(uniqExact, UInt32)", True),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(uniq, UInt64)", True),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(uniq, UInt32, UInt32)", True),
        ("AggregateFunction(1, quantiles(0.5, 0.9), UInt32)", "AggregateFunction(quantiles(0.5, 0.9), UInt32)", False),
        ("AggregateFunction(1, quantiles(0.5, 0.9), UInt32)", "AggregateFunction(quantiles(0.5, 0.8), UInt32)", True),
        ("AggregateFunction(3, custom('state 1, uniq'), String)", "AggregateFunction(custom('state 1, uniq'), String)", False),
        ("AggregateFunction(3, custom('state 1, uniq'), String)", "AggregateFunction(custom('state1, uniq'), String)", True),
        ("AggregateFunction(3, custom('quote''1'), String)", "AggregateFunction(custom('quote''1'), String)", False),
        ("AggregateFunction(3, custom('quote\\'1'), String)", "AggregateFunction(custom('quote\\'1'), String)", False),
        ("Array(AggregateFunction(1, uniq, UInt32))", "Array(AggregateFunction(uniq, UInt64))", True),
        ("Tuple(state AggregateFunction(1, uniq, UInt32))", "Tuple(other AggregateFunction(uniq, UInt32))", True),
        ("Tuple(AggregateFunction(1, uniq, UInt32), String)", "Tuple(AggregateFunction(uniq, UInt32), UInt32)", True),
        (
            "Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(3, sum, UInt64))",
            "Tuple(AggregateFunction(uniq, UInt32), AggregateFunction(sum, UInt64))",
            False,
        ),
        (
            "Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(3, sum, UInt64))",
            "Tuple(AggregateFunction(uniq, UInt32), AggregateFunction(2, sum, UInt64))",
            True,
        ),
        (
            "AggregateFunction(1, argMax, Tuple(value String, score UInt32), UInt32)",
            "AggregateFunction(argMax, Tuple(value String, score UInt32), UInt32)",
            False,
        ),
        ("AggregateFunction(1, uniq, UInt32)", "SimpleAggregateFunction(uniq, UInt32)", True),
    ],
)
def test_compare_type_preserves_aggregate_version_constraints(inspector_name, metadata_name, different):
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    inspector_column = Column("state", sqla_type_from_name(inspector_name), nullable=False)
    metadata_column = Column("state", sqla_type_from_name(metadata_name), nullable=False)
    assert context.impl.compare_type(inspector_column, metadata_column) is different


@pytest.mark.parametrize(
    "inspector_name, metadata_name, different",
    [
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(uniq, UInt32)", False),
        ("Array(Tuple(state AggregateFunction(1, uniq, UInt32)))", "Array(Tuple(state AggregateFunction(uniq, UInt32)))", False),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(0, uniq, UInt32)", True),
        ("AggregateFunction(1, uniq, UInt32)", "AggregateFunction(2, uniq, UInt32)", True),
    ],
)
def test_compare_type_accepts_decorated_aggregate_types(inspector_name, metadata_name, different):
    class WrappedAggregate(TypeDecorator):
        impl = sqla_type_from_name(metadata_name)
        cache_ok = True

    context = MigrationContext.configure(dialect=ClickHouseDialect())
    inspector_column = Column("state", sqla_type_from_name(inspector_name), nullable=False)
    metadata_column = Column("state", WrappedAggregate(), nullable=False)
    assert context.impl.compare_type(inspector_column, metadata_column) is different


@pytest.mark.parametrize(
    "inspector_name, metadata_name, different",
    [
        (
            "Variant(AggregateFunction(1, uniq, UInt32), AggregateFunction(sum, UInt64))",
            "Variant(AggregateFunction(uniq, UInt32), AggregateFunction(sum, UInt64))",
            False,
        ),
        (
            "Variant(Array(AggregateFunction(1, uniq, UInt32)), Array(AggregateFunction(sum, UInt64)))",
            "Variant(Array(AggregateFunction(uniq, UInt32)), Array(AggregateFunction(sum, UInt64)))",
            False,
        ),
        (
            "Variant(AggregateFunction(1, uniq, UInt32), AggregateFunction(sum, UInt64))",
            "Variant(AggregateFunction(2, uniq, UInt32), AggregateFunction(sum, UInt64))",
            True,
        ),
        (
            "Variant(AggregateFunction(1, uniq, UInt32), AggregateFunction(2, uniq, UInt32))",
            "Variant(AggregateFunction(uniq, UInt32), AggregateFunction(1, uniq, UInt32))",
            False,
        ),
        (
            "Variant(AggregateFunction(1, uniq, UInt32), AggregateFunction(2, uniq, UInt32))",
            "Variant(AggregateFunction(uniq, UInt32), AggregateFunction(3, uniq, UInt32))",
            True,
        ),
        (
            "Variant(Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(2, sum, UInt64)), "
            "Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(3, sum, UInt64)))",
            "Variant(Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(sum, UInt64)), "
            "Tuple(AggregateFunction(uniq, UInt32), AggregateFunction(2, sum, UInt64)))",
            False,
        ),
        (
            "Variant(Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(2, sum, UInt64)), "
            "Tuple(AggregateFunction(4, uniq, UInt32), AggregateFunction(3, sum, UInt64)))",
            "Variant(Tuple(AggregateFunction(1, uniq, UInt32), AggregateFunction(sum, UInt64)), "
            "Tuple(AggregateFunction(uniq, UInt32), AggregateFunction(2, sum, UInt64)))",
            True,
        ),
        (
            "Variant(AggregateFunction(1, uniq, UInt32), String)",
            "Variant(AggregateFunction(uniq, UInt32), String, UInt32)",
            True,
        ),
    ],
)
def test_compare_type_matches_variant_aggregate_members(inspector_name, metadata_name, different):
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    inspector_column = Column("state", sqla_type_from_name(inspector_name), nullable=False)
    metadata_column = Column("state", sqla_type_from_name(metadata_name), nullable=False)
    assert context.impl.compare_type(inspector_column, metadata_column) is different


def test_compare_type_normalizes_nested_type_spacing():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("value", sqla_type_from_name("Tuple(a Map(String,UInt32))"), nullable=False)
    metadata_column = Column("value", sqla_type_from_name("Tuple(a Map(String, UInt32))"), nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is False


def test_compare_type_normalizes_variant_order_inside_json():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("payload", sqla_type_from_name("JSON(`value` Variant(String, UInt32))"), nullable=False)
    metadata_column = Column("payload", types.JSON(typed_paths={"value": "Variant(UInt32, String)"}), nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is False


@pytest.mark.parametrize("declared_hint", ["Boolean", "bOoLeAn", types.Boolean, types.Boolean()])
def test_compare_type_normalizes_boolean_alias_inside_json(declared_hint):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("payload", sqla_type_from_name("JSON(`value` Bool)"), nullable=False)
    metadata_column = Column("payload", types.JSON(typed_paths={"value": declared_hint}), nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is False


def test_compare_type_normalizes_generic_enum_inside_json():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column(
        "payload",
        sqla_type_from_name("JSON(`value` Enum16('low' = -129, 'high' = 128))"),
        nullable=False,
    )
    metadata_column = Column(
        "payload",
        types.JSON(typed_paths={"value": "Enum('low' = -129, 'high' = 128)"}),
        nullable=False,
    )

    assert context.impl.compare_type(inspector_column, metadata_column) is False


@pytest.mark.parametrize(
    "reflected_hint, declared_hint",
    [
        ("Array(Variant(String, UInt32))", "Array(Variant(UInt32, String))"),
        ("Array(Variant(UInt32))", "Array(Variant(UInt32, UInt32))"),
        ("Variant(Decimal(9, 2))", "Variant(Decimal32(2), Decimal(9, 2))"),
        ("Map(String, Variant(String, UInt32))", "Map(String, Variant(UInt32,String))"),
        ("Tuple(Variant(String, UInt32), Nullable(UInt8))", "Tuple(Variant(UInt32, String), Nullable(UInt8))"),
        (
            "Tuple(value Variant(String, UInt32), count UInt8)",
            "Tuple(value Variant(UInt32, String), count UInt8)",
        ),
        (
            "SimpleAggregateFunction(any, Variant(String, UInt32))",
            "SimpleAggregateFunction(any, Variant(UInt32, String))",
        ),
        ("Map(String, Nested(`path one` UInt32))", 'Map(String, Nested("path one" UInt32))'),
    ],
)
def test_compare_type_normalizes_variant_order_in_nested_json_hints(reflected_hint, declared_hint):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("payload", sqla_type_from_name(f"JSON(`value` {reflected_hint})"), nullable=False)
    metadata_column = Column("payload", types.JSON(typed_paths={"value": declared_hint}), nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is False


@pytest.mark.parametrize(
    "inspector_type, metadata_type",
    [
        (types.JSON(typed_paths={"path one": types.UInt32}), types.JSON(typed_paths={"pathone": types.UInt32})),
        (types.JSON(skip_paths=["path one"]), types.JSON(skip_paths=["pathone"])),
        (types.JSON(skip_regexps=["path one"]), types.JSON(skip_regexps=["pathone"])),
        (types.JSON(skip_regexps=["a' = b"]), types.JSON(skip_regexps=["a'b"])),
    ],
    ids=["typed-path", "skip-path", "skip-regexp", "escaped-quote-regexp"],
)
def test_compare_type_preserves_semantic_json_spaces(inspector_type, metadata_type):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("payload", inspector_type, nullable=False)
    metadata_column = Column("payload", metadata_type, nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is True


@pytest.mark.parametrize(
    "inspector_type, metadata_type",
    [
        (
            types.Array(types.JSON(typed_paths={"path one": types.UInt32})),
            types.Array(types.JSON(typed_paths={"pathone": types.UInt32})),
        ),
        (
            types.Tuple(types.JSON(skip_regexps=["path one"])),
            types.Tuple(types.JSON(skip_regexps=["pathone"])),
        ),
        (
            types.Map(types.String, types.JSON(skip_paths=["path one"])),
            types.Map(types.String, types.JSON(skip_paths=["pathone"])),
        ),
    ],
    ids=["array-typed-path", "tuple-skip-regexp", "map-skip-path"],
)
def test_compare_type_preserves_semantic_spaces_in_nested_json(inspector_type, metadata_type):
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("payload", inspector_type, nullable=False)
    metadata_column = Column("payload", metadata_type, nullable=False)

    assert context.impl.compare_type(inspector_column, metadata_column) is True


def test_explicit_nullable_column_renders_nullable_type():
    dialect = ClickHouseDialect()
    metadata = MetaData()
    table = Table("nullable_events", metadata, Column("description", types.String(), nullable=True), MergeTree(order_by="description"))
    create_sql = str(CreateTable(table).compile(dialect=dialect))
    assert "`description` Nullable(String)" in create_sql


def test_unspecified_nullable_column_stays_non_nullable():
    dialect = ClickHouseDialect()
    metadata = MetaData()
    table = Table("default_nullable_events", metadata, Column("description", types.String()), MergeTree(order_by="description"))
    create_sql = str(CreateTable(table).compile(dialect=dialect))
    assert "`description` String" in create_sql
    assert "Nullable(String)" not in create_sql


def test_explicit_nullable_low_cardinality_renders_correctly():
    dialect = ClickHouseDialect()
    metadata = MetaData()
    table = Table(
        "nullable_lc_events",
        metadata,
        Column("group_type", types.LowCardinality(types.String()), nullable=True),
        MergeTree(order_by="group_type"),
    )
    create_sql = str(CreateTable(table).compile(dialect=dialect))
    assert "`group_type` LowCardinality(Nullable(String))" in create_sql


def test_compare_type_uses_column_nullable_flag():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("description", types.Nullable(types.String()))
    metadata_column = Column("description", types.String(), nullable=True)
    assert context.impl.compare_type(inspector_column, metadata_column) is False


def test_compare_type_ignores_unspecified_nullable_flag():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    inspector_column = Column("description", types.Nullable(types.String()))
    metadata_column = Column("description", types.String())
    assert context.impl.compare_type(inspector_column, metadata_column) is False


def test_utils_factories():
    # Test make_include_object
    filter_fn = make_include_object(exclude_tables=frozenset(["excluded"]), include_schemas=frozenset(["public"]))

    t1 = Table("ok", MetaData(), schema="public")
    assert filter_fn(t1, "ok", "table", False, None) is True

    t2 = Table("excluded", MetaData(), schema="public")
    assert filter_fn(t2, "excluded", "table", False, None) is False

    t3 = Table("ok", MetaData(), schema="other")
    assert filter_fn(t3, "ok", "table", False, None) is False

    # Test base include_object integration (system tables)
    t_sys = Table("query_log", MetaData(), schema="system")
    assert filter_fn(t_sys, "query_log", "table", False, None) is False


def test_include_filters_can_keep_tables_with_mv_suffix():
    table = Table("daily_mv", MetaData())
    assert make_include_name()(table.name, "table", {}) is False
    assert make_include_name(exclude_mv_pattern=None)(table.name, "table", {}) is True
    assert make_include_object()(table, table.name, "table", True, None) is False
    assert make_include_object(exclude_mv_pattern=None)(table, table.name, "table", True, None) is True


@pytest.mark.parametrize(
    "kind,entity_type,options",
    [
        ("view", ClickHouseView, {}),
        ("materialized_view", ClickHouseMaterializedView, {"engine": "Memory"}),
    ],
)
def test_include_filters_scope_views_by_database(kind, entity_type, options):
    schemas = frozenset({"analytics"})
    name = "rollup_mv"
    name_filter = make_include_name(include_schemas=schemas, default_schema="analytics")
    object_filter = make_include_object(include_schemas=schemas, exclude_tables=frozenset({name}))
    empty_name_filter = make_include_name(include_schemas=frozenset())
    empty_object_filter = make_include_object(include_schemas=frozenset())
    for schema, included in ((None, True), ("analytics", True), ("outside", False)):
        entity = entity_type(name, "SELECT 13 AS n", schema=schema, **options)
        assert name_filter(name, kind, {"schema_name": schema}) is included
        assert object_filter(entity, name, kind, True, None) is included
        assert empty_name_filter(name, kind, {"schema_name": schema}) is False
        assert empty_object_filter(entity, name, kind, True, None) is True


def test_include_filters_do_not_scope_global_functions():
    schemas = frozenset({"analytics"})
    function = ClickHouseFunction("score_mv", "n -> n + 13")
    assert make_include_name(include_schemas=schemas)(function.name, "function", {}) is True
    assert make_include_object(include_schemas=schemas)(function, function.name, "function", False, None) is True


def test_alembic_impl_version_table_sql():
    buffer = StringIO()
    impl = ClickHouseImpl(ClickHouseDialect(), None, True, False, buffer, {})
    version_table = impl.version_table_impl(
        version_table="alembic_version",
        version_table_schema=None,
        version_table_pk=True,
    )

    impl.create_table(version_table)
    impl._exec(version_table.insert().values(version_num=literal_column("'base'")))

    update_stmt = (
        version_table.update().values(version_num=literal_column("'head'")).where(version_table.c.version_num == literal_column("'base'"))
    )
    delete_stmt = version_table.delete().where(version_table.c.version_num == literal_column("'old'"))
    impl._exec(update_stmt)
    impl._exec(delete_stmt)

    sql = buffer.getvalue()
    assert "CREATE TABLE `alembic_version`" in sql
    assert "Engine MergeTree" in sql
    assert "INSERT INTO `alembic_version` (version_num) SETTINGS deduplicate_insert = 'disable' VALUES ('base')" in sql
    assert "INSERT INTO `alembic_version` (version_num) SETTINGS deduplicate_insert = 'disable' VALUES ('head')" in sql
    assert "ALTER TABLE `alembic_version` DELETE WHERE `version_num` = 'base' SETTINGS mutations_sync = 2" in sql
    assert "ALTER TABLE `alembic_version` DELETE WHERE `version_num` = 'old' SETTINGS mutations_sync = 2" in sql


@pytest.mark.parametrize("modern_setting", [False, True])
def test_version_insert_uses_supported_deduplication_setting(modern_setting):
    connection = Mock()
    connection.connection.dbapi_connection.client.server_settings = {"deduplicate_insert": object()} if modern_setting else {}
    impl = ClickHouseImpl(ClickHouseDialect(), connection, False, False, StringIO(), {})
    version = impl.version_table_impl(version_table="alembic_version", version_table_schema=None, version_table_pk=True)
    impl._exec(version.insert().values(version_num=literal_column("'revision_1'")))
    setting = "deduplicate_insert = 'disable'" if modern_setting else "insert_deduplicate = 0"
    assert f"SETTINGS {setting} VALUES ('revision_1')" in str(connection.execute.call_args.args[0])


def test_user_table_inserts_keep_default_deduplication():
    buffer = StringIO()
    impl = ClickHouseImpl(ClickHouseDialect(), None, True, False, buffer, {})
    table = Table("events", MetaData(), Column("value", types.UInt32()), MergeTree(order_by="value"))
    impl._exec(table.insert().values(value=13))
    assert "deduplicate" not in buffer.getvalue()


@pytest.mark.parametrize("update", [False, True])
def test_offline_version_writes_disable_deduplication(update):
    buffer = StringIO()
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": buffer})
    version = context._version
    statement = version.update() if update else version.insert()
    statement = statement.values(version_num=literal_column("'revision_1'"))
    if update:
        statement = statement.where(version.c.version_num == literal_column("'revision_0'"))
    context.impl._exec(statement)
    assert "SETTINGS deduplicate_insert = 'disable' VALUES ('revision_1')" in buffer.getvalue()


def test_version_table_schema_desync():
    """Version-table UPDATE/DELETE is intercepted as INSERT + ALTER...DELETE when the version Table has schema=None and context_opts.version_table_schema is set."""
    buffer = StringIO()
    # Simulate what happens when include_schemas=True auto-sets the schema
    opts = {"version_table": "alembic_version", "version_table_schema": "mydb"}
    impl = ClickHouseImpl(ClickHouseDialect(), None, True, False, buffer, opts)

    # Build version table WITHOUT schema (as Alembic does when version_table_schema
    # was None at the time MigrationContext captured it)
    version_table = impl.version_table_impl(
        version_table="alembic_version",
        version_table_schema=None,
        version_table_pk=True,
    )

    update_stmt = (
        version_table.update().values(version_num=literal_column("'rev2'")).where(version_table.c.version_num == literal_column("'rev1'"))
    )
    delete_stmt = version_table.delete().where(version_table.c.version_num == literal_column("'old'"))

    impl._exec(update_stmt)
    impl._exec(delete_stmt)

    sql = buffer.getvalue()
    # Must be intercepted as insert+delete, not fall through as raw UPDATE
    assert "INSERT INTO" in sql
    assert "ALTER TABLE" in sql
    assert "DELETE WHERE" in sql


def test_alembic_operations_add_column_passes_clickhouse_settings():
    """op.add_column forwards clickhouse_settings to the impl and emits ALTER TABLE ... ADD COLUMN ... SETTINGS ...."""
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect=ClickHouseDialect(),
        opts={"as_sql": True, "output_buffer": buffer},
    )
    op = Operations(context)

    op.add_column(
        "events",
        Column(
            "payload",
            String,
            server_default=text("'{}'"),
            clickhouse_after="id",
        ),
        schema="olap",
        if_not_exists=True,
        clickhouse_settings={"alter_sync": 2},
    )

    sql = buffer.getvalue()
    assert "ALTER TABLE `olap`.`events` ADD COLUMN IF NOT EXISTS `payload` VARCHAR DEFAULT '{}' AFTER `id` SETTINGS alter_sync = 2;" in sql


def test_add_column_autogenerate_render_preserves_op_kw():
    """Programmatic rewrites of AddColumnOp must round-trip clickhouse_settings via op.kw."""
    metadata = MetaData()
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": metadata})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )
    add_op = ops.AddColumnOp(
        "events",
        Column("payload", String, server_default=text("'{}'")),
        schema="olap",
        if_not_exists=True,
        clickhouse_settings={"alter_sync": 2},
    )

    rendered = render.render_op_text(autogen_context, add_op)
    assert "clickhouse_settings={'alter_sync': 2}" in rendered


def test_alembic_operations_table_comments():
    """Public table comment operations must use ClickHouse ALTER TABLE syntax."""
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect=ClickHouseDialect(),
        opts={"as_sql": True, "output_buffer": buffer},
    )
    op = Operations(context)

    op.create_table_comment(
        "events",
        "Application events table",
        schema="olap",
        existing_comment="Old comment",
    )
    op.drop_table_comment(
        "events",
        schema="olap",
        existing_comment="Application events table",
    )

    sql = buffer.getvalue()
    assert "ALTER TABLE `olap`.`events` MODIFY COMMENT 'Application events table';" in sql
    assert "ALTER TABLE `olap`.`events` MODIFY COMMENT '';" in sql
    assert "COMMENT ON TABLE" not in sql


@pytest.mark.parametrize(
    "comment",
    ["middle\\path", "trailing\\", "backslash\\'quote% adjacent%%"],
    ids=["middle-backslash", "trailing-backslash", "backslash-quote-percent"],
)
def test_alembic_comment_operations_use_clickhouse_escaping(comment):
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect=ClickHouseDialect(),
        opts={"as_sql": True, "output_buffer": buffer},
    )
    op = Operations(context)

    op.create_table_comment("events", comment, schema="olap")
    op.alter_column(
        "events",
        "payload",
        schema="olap",
        comment=comment,
        existing_type=String(),
    )

    rendered = format_str(comment)
    sql = buffer.getvalue()
    assert f"ALTER TABLE `olap`.`events` MODIFY COMMENT {rendered};" in sql
    assert f"ALTER TABLE `olap`.`events` COMMENT COLUMN `payload` {rendered};" in sql


def test_get_table_comment_missing_table_raises_no_such_table():
    class EmptyConnection:
        def execute(self, statement, parameters):
            return iter(())

    with pytest.raises(NoSuchTableError):
        ClickHouseDialect().get_table_comment(EmptyConnection(), "missing_events", schema="olap")


def test_alembic_impl_column_operations():
    buffer = StringIO()
    impl = ClickHouseImpl(ClickHouseDialect(), None, True, False, buffer, {})

    impl.add_column(
        "events",
        Column(
            "payload",
            String,
            server_default=text("'{}'"),
            clickhouse_after="id",
        ),
        schema="olap",
        if_not_exists=True,
        clickhouse_settings={"alter_sync": 2},
    )
    impl.alter_column(
        "events",
        "payload",
        schema="olap",
        existing_type=String(),
        server_default=text("'[]'"),
        if_exists=True,
        clickhouse_settings={"alter_sync": 2},
    )
    impl.drop_column(
        "events",
        Column("payload", String),
        schema="olap",
        if_exists=True,
    )

    sql = buffer.getvalue()
    assert "ALTER TABLE `olap`.`events` ADD COLUMN IF NOT EXISTS `payload` VARCHAR DEFAULT '{}' AFTER `id` SETTINGS alter_sync = 2;" in sql
    assert "ALTER TABLE `olap`.`events` MODIFY COLUMN IF EXISTS `payload` VARCHAR DEFAULT '[]' SETTINGS alter_sync = 2;" in sql
    assert "ALTER TABLE `olap`.`events` DROP COLUMN IF EXISTS `payload`;" in sql


def test_public_compat_exports():
    assert hasattr(engines, "MergeTree")
    assert hasattr(types, "String")


def test_alembic_public_exports():
    from clickhouse_connect.cc_sqlalchemy import alembic as ch_alembic

    assert set(ch_alembic.__all__) == {
        "AddClickHouseIndexOp",
        "AddClickHouseIndexesOp",
        "DropClickHouseIndexOp",
        "DropClickHouseIndexesOp",
        "MaterializeClickHouseIndexOp",
        "AddClickHouseProjectionOp",
        "AddClickHouseProjectionsOp",
        "DropClickHouseProjectionOp",
        "DropClickHouseProjectionsOp",
        "MaterializeClickHouseProjectionOp",
        "ModifyClickHouseTableSettingsOp",
        "ResetClickHouseTableSettingsOp",
        "CreateClickHouseViewOp",
        "DropClickHouseViewOp",
        "CreateClickHouseDatabaseOp",
        "CreateClickHouseFunctionOp",
        "DropClickHouseDatabaseOp",
        "DropClickHouseFunctionOp",
        "CreateClickHouseMaterializedViewOp",
        "DropClickHouseMaterializedViewOp",
        "ModifyClickHouseMaterializedViewRefreshOp",
        "ModifyClickHouseMaterializedViewQueryOp",
        "ModifyClickHouseDatabaseCommentOp",
        "ModifyClickHouseViewSQLSecurityOp",
        "CreateClickHouseDictionaryOp",
        "DropClickHouseDictionaryOp",
        "ReloadClickHouseDictionaryOp",
        "COMPARE_TABLE_OPTIONS_OPT",
        "COMPARE_INDEXES_OPT",
        "COMPARE_PROJECTIONS_OPT",
        "COMPARE_ENTITIES_OPT",
        "DROP_UNDECLARED_DATABASES_OPT",
        "DROP_UNDECLARED_FUNCTIONS_OPT",
        "DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT",
        "DROP_UNDECLARED_VIEWS_OPT",
        "ENTITY_SCRATCH_VIEWS_OPT",
        "EntityComparisonError",
        "IndexComparisonError",
        "ProjectionComparisonError",
        "patch_alembic_version",
        "clickhouse_writer",
        "include_object",
        "ClickHouseImpl",
        "make_include_name",
        "make_include_object",
        "prevent_empty_migrations",
        "ClickHouseIndex",
        "ClickHouseProjection",
        "ClickHouseRefresh",
        "ClickHouseDatabase",
        "ClickHouseEntity",
        "ClickHouseFunction",
        "ClickHouseMaterializedView",
        "ClickHouseView",
        "register_entities",
        "TableOptionDrift",
        "UnsupportedTableChangeError",
    }
    assert len([name for name in ch_alembic.__all__ if name.endswith("Op")]) == 27
    assert cc_sqlalchemy.ClickHouseDatabase is ch_alembic.ClickHouseDatabase
    assert cc_sqlalchemy.ClickHouseRefresh is ch_alembic.ClickHouseRefresh
    assert cc_sqlalchemy.ClickHouseMaterializedView is ch_alembic.ClickHouseMaterializedView


def test_positional_engine_autogenerate_render():
    metadata = MetaData()
    table = Table("events", metadata, Column("id", Integer), MergeTree(order_by="id"))
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": metadata})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(table))
    assert "clickhousedb_engine=MergeTree(order_by='id')" in rendered
    assert "nullable=True" not in rendered


@pytest.mark.parametrize(
    ("table_kwargs", "expected"),
    [
        ({}, "op.create_table('pv_example'\n)"),
        ({"schema": "db"}, "op.create_table('pv_example',\nschema='db'\n)"),
        ({"clickhousedb_table_type": "view"}, "op.create_table('pv_example',\nclickhousedb_table_type='view'\n)"),
    ],
    ids=["no-options", "schema", "view"],
)
def test_create_table_without_columns_renders_valid_python(table_kwargs, expected):
    table = Table("pv_example", MetaData(), **table_kwargs)
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(table))
    assert rendered == expected
    compile(rendered, "<migration>", "eval")


def test_dictionary_autogenerate_render():
    metadata = MetaData()
    dictionary = Dictionary(
        "dim_lookup",
        metadata,
        Column("id", Integer),
        source="CLICKHOUSE(TABLE 'system.one')",
        layout="FLAT",
        lifetime="MIN 0 MAX 10",
        primary_key="id",
    )
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": metadata})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(dictionary))
    assert "clickhousedb_table_type='dictionary'" in rendered
    assert "clickhousedb_dictionary_source=" in rendered
    assert "clickhousedb_dictionary_layout='FLAT'" in rendered
    assert "clickhousedb_dictionary_lifetime='MIN 0 MAX 10'" in rendered
    assert "clickhousedb_dictionary_primary_key='id'" in rendered
    assert "nullable=True" not in rendered


def test_explicit_nullable_column_still_renders_nullable_argument():
    metadata = MetaData()
    table = Table("events", metadata, Column("description", types.String(), nullable=True), MergeTree(order_by="description"))
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": metadata})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(table))
    assert "nullable=True" in rendered


def test_dictionary_drop_autogenerate_render():
    metadata = MetaData()
    dictionary = Dictionary(
        "dim_lookup",
        metadata,
        Column("id", Integer),
        source="CLICKHOUSE(TABLE 'system.one')",
        layout="FLAT",
        lifetime="MIN 0 MAX 10",
        primary_key="id",
    )
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": metadata})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(dictionary).reverse())
    assert "op.drop_table('dim_lookup'" in rendered
    assert "clickhousedb_table_type='dictionary'" in rendered
    assert "clickhousedb_dictionary_source=" in rendered
    assert "clickhousedb_dictionary_layout='FLAT'" in rendered
    assert "clickhousedb_dictionary_lifetime='MIN 0 MAX 10'" in rendered
    assert "clickhousedb_dictionary_primary_key='id'" in rendered


@pytest.mark.parametrize("prefix", ["clickhouse", "clickhousedb"])
@pytest.mark.parametrize("operation", ["create", "add", "drop"])
def test_schema_options_render_canonical_and_execute_offline(prefix, operation):
    table = Table(
        "events",
        MetaData(),
        Column("id", Integer, **{prefix + "_codec": "ZSTD(3)"}),
        **{prefix + "_engine": engines.Memory()},
    )
    create_op = ops.CreateTableOp.from_table(table)
    migration_op = {
        "create": create_op,
        "add": ops.AddColumnOp("events", table.c.id),
        "drop": create_op.reverse(),
    }[operation]
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )
    rendered = render.render_op_text(autogen_context, migration_op)
    assert "clickhouse_engine" not in rendered
    assert "clickhouse_codec" not in rendered
    if operation in ("create", "drop"):
        assert "clickhousedb_engine=Memory()" in rendered
    if operation in ("create", "add"):
        assert "clickhousedb_codec='ZSTD(3)'" in rendered

    buffer = StringIO()
    offline = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": buffer})
    exec(rendered, {"sa": sa, "op": Operations(offline), "Memory": engines.Memory})
    sql = buffer.getvalue().strip()
    if operation == "create":
        assert sql == "CREATE TABLE `events` (`id` INTEGER CODEC(ZSTD(3))) Engine Memory;"
    elif operation == "add":
        assert sql == "ALTER TABLE `events` ADD COLUMN `id` INTEGER CODEC(ZSTD(3));"
    else:
        assert sql == "DROP TABLE `events`;"


def test_include_object():
    t = Table("some_table", MetaData(), schema="default")
    assert include_object(t, "some_table", "table", False, None) is True

    t_version = Table("alembic_version", MetaData(), schema="default")
    assert include_object(t_version, "alembic_version", "table", False, None) is False

    t_sys = Table("query_log", MetaData(), schema="system")
    assert include_object(t_sys, "query_log", "table", False, None) is False

    t_inner = Table(".inner.some_mv", MetaData(), schema="default")
    assert include_object(t_inner, ".inner.some_mv", "table", False, None) is False

    indexed = Table("indexed_table", MetaData(), Column("id", Integer), schema="default")
    index = Index("idx_some_table", indexed.c.id)
    assert include_object(index, "idx_some_table", "index", True, None) is False
    with pytest.raises(CommandError, match="op.add_clickhouse_index"):
        include_object(index, "idx_some_table", "index", False, None)


def test_full_table_honors_schema_for_dotted_table_names():
    assert full_table("events.latest", None) == "`events.latest`"
    assert full_table("events.latest", "olap") == "`olap`.`events.latest`"

    op, buffer = _offline_op()
    op.rename_table("events.old", "events.new", schema="olap")
    assert "RENAME TABLE `olap`.`events.old` TO `olap`.`events.new`;" in buffer.getvalue()


def test_patch_alembic_version_is_noop():
    context = object()
    assert patch_alembic_version(context) is context


def test_clickhouse_writer_adds_template_imports():
    class _Ops:
        @staticmethod
        def is_empty() -> bool:
            return False

    class _Directive:
        def __init__(self, upgrade_ops=None, downgrade_ops=None):
            self.upgrade_ops = upgrade_ops
            self.downgrade_ops = downgrade_ops
            self.imports: set[str] = set()

    directive = _Directive(upgrade_ops=_Ops())
    clickhouse_writer(None, None, [directive])

    assert "from clickhouse_connect import cc_sqlalchemy" in directive.imports
    assert any("ddl.tableengine import *" in value for value in directive.imports)
    assert any("datatypes.sqltypes import *" in value for value in directive.imports)
    assert "from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name" in directive.imports

    downgrade_only = _Directive(downgrade_ops=_Ops())
    clickhouse_writer(None, None, [downgrade_only])
    assert any("ddl.tableengine import *" in value for value in downgrade_only.imports)
    assert any("datatypes.sqltypes import *" in value for value in downgrade_only.imports)
    assert "from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name" in downgrade_only.imports


def test_set_type_nullable_accepts_type_classes():
    assert str(ClickHouseImpl._set_type_nullable(types.UInt32, True).name) == "Nullable(UInt32)"


def test_clickhouse_settings_string_value_quoted():
    from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import ClickHouseDDLHelper

    rendered = ClickHouseDDLHelper.render_settings({"mutations_sync": "2", "alter_sync": 2})
    assert "mutations_sync = '2'" in rendered
    assert "alter_sync = 2" in rendered


def _non_clickhouse_autogen_context():
    """AutogenContext for a non-ClickHouse dialect, with the cc_sqlalchemy.alembic import side-effect active."""
    context = MigrationContext.configure(dialect_name="sqlite", opts={"target_metadata": MetaData()})
    return AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )


def test_non_clickhouse_add_column_render_keeps_nullable():
    """Importing the ClickHouse Alembic adapter must not corrupt autogenerate for other dialects (#832)."""
    autogen_context = _non_clickhouse_autogen_context()
    rendered = render.render_op_text(autogen_context, ops.AddColumnOp("widgets", Column("name", String(32))))
    assert rendered == "op.add_column('widgets', sa.Column('name', sa.String(length=32), nullable=True))"
    assert "cc_sqlalchemy" not in rendered


def test_non_clickhouse_create_table_render_keeps_nullable():
    autogen_context = _non_clickhouse_autogen_context()
    table = Table("widgets", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(32)))
    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(table))
    assert "sa.Column('id', sa.Integer(), nullable=False)" in rendered
    assert "sa.Column('name', sa.String(length=32), nullable=True)" in rendered
    assert "clickhousedb_engine" not in rendered


def test_non_clickhouse_drop_table_render_is_unmodified():
    autogen_context = _non_clickhouse_autogen_context()
    table = Table("widgets", MetaData(), Column("id", Integer, primary_key=True))
    rendered = render.render_op_text(autogen_context, ops.CreateTableOp.from_table(table).reverse())
    assert rendered == "op.drop_table('widgets')"


def test_captured_default_renderers_are_alembic_builtins():
    from clickhouse_connect.cc_sqlalchemy.alembic import adapter

    for op_type, ours in (
        (ops.CreateTableOp, adapter._render_create_table),
        (ops.AddColumnOp, adapter._render_add_column),
        (ops.DropTableOp, adapter._render_drop_table),
    ):
        default = adapter._DEFAULT_RENDERERS[op_type]
        assert default is not ours
        assert default.__module__.startswith("alembic.")


def _offline_op():
    buffer = StringIO()
    context = MigrationContext.configure(
        dialect=ClickHouseDialect(),
        opts={"as_sql": True, "output_buffer": buffer},
    )
    return Operations(context), buffer


def _statements(buffer: StringIO) -> list[str]:
    # Offline statements are terminated with ';' and separated by a blank line.
    return [s for s in buffer.getvalue().split("\n\n") if s.strip()]


@pytest.mark.parametrize(
    "call, expected",
    [
        pytest.param(
            lambda op: op.add_clickhouse_index(
                "events",
                "idx_1",
                "user_id",
                "bloom_filter(0.01)",
                granularity=13,
                if_not_exists=True,
                after_index="idx_prev",
                schema="olap",
                clickhouse_settings={"alter_sync": 2},
            ),
            "ALTER TABLE `olap`.`events` ADD INDEX IF NOT EXISTS `idx_1` user_id TYPE bloom_filter(0.01) "
            "GRANULARITY 13 AFTER `idx_prev` SETTINGS alter_sync = 2;",
            id="add_index_full",
        ),
        pytest.param(
            lambda op: op.add_clickhouse_index("events", "idx_1", "user_id", "minmax", first=True),
            "ALTER TABLE `events` ADD INDEX `idx_1` user_id TYPE minmax FIRST;",
            id="add_index_first",
        ),
        pytest.param(
            lambda op: op.add_clickhouse_index("events", "idx_1", "lower(name)", "minmax"),
            "ALTER TABLE `events` ADD INDEX `idx_1` lower(name) TYPE minmax;",
            id="add_index_minimal",
        ),
        pytest.param(
            lambda op: op.drop_clickhouse_index("events", "idx_1", if_exists=True, schema="olap"),
            "ALTER TABLE `olap`.`events` DROP INDEX IF EXISTS `idx_1`;",
            id="drop_index",
        ),
        pytest.param(
            lambda op: op.drop_clickhouse_index("events", "idx_1", clickhouse_settings={"alter_sync": 1}),
            "ALTER TABLE `events` DROP INDEX `idx_1` SETTINGS alter_sync = 1;",
            id="drop_index_settings",
        ),
        pytest.param(
            lambda op: op.materialize_clickhouse_index(
                "events",
                "idx_1",
                if_exists=True,
                partition="202401",
                clickhouse_settings={"mutations_sync": 1},
            ),
            "ALTER TABLE `events` MATERIALIZE INDEX IF EXISTS `idx_1` IN PARTITION 202401 SETTINGS mutations_sync = 1;",
            id="materialize_index",
        ),
        pytest.param(
            lambda op: op.materialize_clickhouse_index("events", "idx_1", schema="olap"),
            "ALTER TABLE `olap`.`events` MATERIALIZE INDEX `idx_1`;",
            id="materialize_index_no_partition",
        ),
        pytest.param(
            lambda op: op.add_clickhouse_projection(
                "events",
                "proj_1",
                "SELECT user_1, count() GROUP BY user_1",
                if_not_exists=True,
                after_projection="proj_prev",
                schema="olap",
            ),
            "ALTER TABLE `olap`.`events` ADD PROJECTION IF NOT EXISTS `proj_1` (SELECT user_1, count() GROUP BY user_1) AFTER `proj_prev`;",
            id="add_projection",
        ),
        pytest.param(
            lambda op: op.drop_clickhouse_projection("events", "proj_1", if_exists=True),
            "ALTER TABLE `events` DROP PROJECTION IF EXISTS `proj_1`;",
            id="drop_projection",
        ),
        pytest.param(
            lambda op: op.materialize_clickhouse_projection("events", "proj_1", if_exists=True, partition="202401"),
            "ALTER TABLE `events` MATERIALIZE PROJECTION IF EXISTS `proj_1` IN PARTITION 202401;",
            id="materialize_projection",
        ),
        pytest.param(
            lambda op: op.modify_clickhouse_table_settings(
                "events", {"merge_with_ttl_timeout": 79}, schema="olap", clickhouse_settings={"alter_sync": 2}
            ),
            "ALTER TABLE `olap`.`events` MODIFY SETTING merge_with_ttl_timeout = 79 SETTINGS alter_sync = 2;",
            id="modify_settings",
        ),
        pytest.param(
            lambda op: op.reset_clickhouse_table_settings("events", ["merge_with_ttl_timeout", "ttl_only_drop_parts"], schema="olap"),
            "ALTER TABLE `olap`.`events` RESET SETTING merge_with_ttl_timeout, ttl_only_drop_parts;",
            id="reset_settings",
        ),
        pytest.param(
            lambda op: op.reload_clickhouse_dictionary("dim_lookup", schema="olap"),
            "SYSTEM RELOAD DICTIONARY `olap`.`dim_lookup`;",
            id="reload_dictionary",
        ),
        pytest.param(
            lambda op: op.create_clickhouse_materialized_view(
                "events_mv",
                "events_sink",
                "SELECT id, name FROM events",
                if_not_exists=True,
                schema="olap",
                to_schema="olap",
            ),
            "CREATE MATERIALIZED VIEW IF NOT EXISTS `olap`.`events_mv` TO `olap`.`events_sink` AS SELECT id, name FROM events;",
            id="create_materialized_view",
        ),
        pytest.param(
            lambda op: op.drop_clickhouse_materialized_view("events_mv", if_exists=True, schema="olap"),
            "DROP VIEW IF EXISTS `olap`.`events_mv`;",
            id="drop_materialized_view",
        ),
        pytest.param(
            lambda op: op.create_clickhouse_dictionary(
                "dim_lookup",
                [Column("id", types.UInt32()), Column("value", types.String())],
                primary_key="id",
                source="CLICKHOUSE(TABLE 'dim_source')",
                layout="FLAT",
                lifetime="MIN 0 MAX 10",
                if_not_exists=True,
                schema="olap",
                comment="Lookup values",
            ),
            "CREATE DICTIONARY IF NOT EXISTS `olap`.`dim_lookup` (`id` UInt32, `value` String) "
            "PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dim_source')) LAYOUT(FLAT()) "
            "LIFETIME(MIN 0 MAX 10) COMMENT 'Lookup values';",
            id="create_dictionary",
        ),
        pytest.param(
            lambda op: op.drop_clickhouse_dictionary("dim_lookup", if_exists=True, schema="olap"),
            "DROP DICTIONARY IF EXISTS `olap`.`dim_lookup`;",
            id="drop_dictionary",
        ),
    ],
)
def test_clickhouse_ddl_ops_render_offline(call, expected):
    op, buffer = _offline_op()
    call(op)
    statements = _statements(buffer)
    assert len(statements) == 1
    assert statements[0] == expected


@pytest.mark.parametrize(
    "call",
    [
        lambda op: op.add_clickhouse_index("events", "idx_token", ":tenant", "minmax"),
        lambda op: op.add_clickhouse_projection("events", "proj_token", "SELECT :tenant AS tenant_id"),
        lambda op: op.materialize_clickhouse_index("events", "idx_token", partition=":tenant"),
        lambda op: op.create_clickhouse_materialized_view("events_mv", "events_sink", "SELECT ':tenant' AS tenant_id"),
        lambda op: op.create_clickhouse_dictionary(
            "dim_lookup",
            [Column("id", types.UInt32())],
            primary_key="id",
            source="CLICKHOUSE(QUERY 'SELECT :tenant AS id')",
            layout="FLAT",
            lifetime="MIN 0 MAX 10",
        ),
    ],
)
def test_raw_sql_passthrough_preserves_colon_tokens(call):
    op, buffer = _offline_op()
    call(op)
    sql = buffer.getvalue()
    assert ":tenant" in sql
    assert "NULL" not in sql


def test_dictionary_comment_escapes_backslashes_and_quotes():
    op, buffer = _offline_op()
    op.create_clickhouse_dictionary(
        "dim_lookup",
        [Column("id", types.UInt32())],
        primary_key="id",
        source="CLICKHOUSE(TABLE 'dim_source')",
        layout="FLAT",
        lifetime="MIN 0 MAX 10",
        comment="path\\:name it's",
    )
    assert "COMMENT 'path\\\\:name it\\'s';" in buffer.getvalue()


def test_dictionary_settings_without_comment_renders_valid_comment_slot():
    op, buffer = _offline_op()
    op.create_clickhouse_dictionary(
        "dim_lookup",
        [Column("id", types.UInt32())],
        primary_key="id",
        source="CLICKHOUSE(TABLE 'dim_source')",
        layout="FLAT",
        lifetime="MIN 0 MAX 10",
        clickhouse_settings={"log_queries": 0},
    )
    assert (
        "CREATE DICTIONARY `dim_lookup` (`id` UInt32) PRIMARY KEY id "
        "SOURCE(CLICKHOUSE(TABLE 'dim_source')) LAYOUT(FLAT()) LIFETIME(MIN 0 MAX 10) "
        "COMMENT '' SETTINGS log_queries = 0;"
    ) in buffer.getvalue()


def test_add_clickhouse_indexes_single_statement():
    op, buffer = _offline_op()
    op.add_clickhouse_indexes(
        "events",
        [
            ClickHouseIndex("idx_1", "user_id", "minmax"),
            ClickHouseIndex("idx_2", "lower(name)", "bloom_filter(0.01)", granularity=13),
        ],
        schema="olap",
        clickhouse_settings={"alter_sync": 1},
    )
    statements = _statements(buffer)
    assert len(statements) == 1
    assert statements[0] == (
        "ALTER TABLE `olap`.`events` ADD INDEX `idx_1` user_id TYPE minmax, "
        "ADD INDEX `idx_2` lower(name) TYPE bloom_filter(0.01) GRANULARITY 13 SETTINGS alter_sync = 1;"
    )


def test_drop_clickhouse_indexes_single_statement():
    op, buffer = _offline_op()
    op.drop_clickhouse_indexes(
        "events",
        ["idx_1", "idx_2"],
        if_exists=True,
        schema="olap",
        clickhouse_settings={"alter_sync": 2},
    )
    statements = _statements(buffer)
    assert len(statements) == 1
    assert statements[0] == (
        "ALTER TABLE `olap`.`events` DROP INDEX IF EXISTS `idx_1`, DROP INDEX IF EXISTS `idx_2` SETTINGS alter_sync = 2;"
    )


def test_add_clickhouse_projections_single_statement():
    op, buffer = _offline_op()
    op.add_clickhouse_projections(
        "events",
        [
            ClickHouseProjection("proj_1", "SELECT user_1"),
            ClickHouseProjection("proj_2", "SELECT user_2", if_not_exists=True),
        ],
    )
    statements = _statements(buffer)
    assert len(statements) == 1
    assert statements[0] == (
        "ALTER TABLE `events` ADD PROJECTION `proj_1` (SELECT user_1), ADD PROJECTION IF NOT EXISTS `proj_2` (SELECT user_2);"
    )


def test_drop_clickhouse_projections_single_statement():
    op, buffer = _offline_op()
    op.drop_clickhouse_projections(
        "events",
        ["proj_1", "proj_2"],
        if_exists=True,
        clickhouse_settings={"alter_sync": 2},
    )
    statements = _statements(buffer)
    assert len(statements) == 1
    assert statements[0] == (
        "ALTER TABLE `events` DROP PROJECTION IF EXISTS `proj_1`, DROP PROJECTION IF EXISTS `proj_2` SETTINGS alter_sync = 2;"
    )


@pytest.mark.parametrize("schema", [None, "olap"])
def test_rename_table_renders_rename_table(schema):
    op, buffer = _offline_op()
    op.rename_table("old_events", "new_events", schema=schema)
    sql = buffer.getvalue()
    if schema:
        assert "RENAME TABLE `olap`.`old_events` TO `olap`.`new_events`;" in sql
    else:
        assert "RENAME TABLE `old_events` TO `new_events`;" in sql
    # Unpatched DefaultImpl emits the ClickHouse-rejected ALTER TABLE ... RENAME TO form.
    assert "ALTER TABLE" not in sql
    assert "RENAME TO" not in sql


def test_create_index_raises_pointing_at_helper():
    op, _ = _offline_op()
    with pytest.raises(CommandError, match="op.add_clickhouse_index"):
        op.create_index("idx_1", "events", ["user_id"])


def test_drop_index_raises_pointing_at_helper():
    op, _ = _offline_op()
    with pytest.raises(CommandError, match="op.drop_clickhouse_index"):
        op.drop_index("idx_1", table_name="events")


def test_standard_index_paths_raise_before_sql():
    buffer = StringIO()
    impl = ClickHouseImpl(ClickHouseDialect(), None, True, False, buffer, {})
    metadata = MetaData()

    with pytest.raises(CommandError, match="Column\\(index=True\\)"):
        impl.add_column("events", Column("name", String, index=True))
    assert buffer.getvalue() == ""

    indexed_table = Table("events", metadata, Column("id", Integer), Column("name", String, index=True), MergeTree(order_by="id"))
    with pytest.raises(CommandError, match="op.add_clickhouse_index"):
        impl.create_table(indexed_table)
    assert buffer.getvalue() == ""

    batch_table = Table("batch_events", MetaData(), Column("id", Integer), MergeTree(order_by="id"))
    batch_impl = SimpleNamespace(new_indexes={"idx_name": object()}, indexes={})
    with pytest.raises(CommandError, match="op.add_clickhouse_index"):
        impl.prep_table_for_batch(batch_impl, batch_table)
    assert buffer.getvalue() == ""


@pytest.mark.parametrize(
    "call",
    [
        lambda op: op.modify_clickhouse_table_settings("events", {}),
        lambda op: op.reset_clickhouse_table_settings("events", []),
        lambda op: op.add_clickhouse_indexes("events", []),
        lambda op: op.drop_clickhouse_indexes("events", []),
        lambda op: op.add_clickhouse_projections("events", []),
        lambda op: op.drop_clickhouse_projections("events", []),
        lambda op: op.create_clickhouse_dictionary(
            "dim_lookup",
            [],
            primary_key="id",
            source="CLICKHOUSE(TABLE 'dim_source')",
            layout="FLAT",
            lifetime="MIN 0 MAX 10",
        ),
    ],
)
def test_list_ops_require_non_empty(call):
    op, _ = _offline_op()
    with pytest.raises(ValueError):
        call(op)


def test_add_index_reverse_round_trips():
    settings = {"alter_sync": 2}
    add_op = _AddClickHouseIndexOp("events", "idx_1", "user_id", "minmax", schema="olap", clickhouse_settings=settings)
    reversed_op = add_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseIndexOp)
    assert reversed_op.table_name == "events"
    assert reversed_op.name == "idx_1"
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings == settings


def test_add_indexes_reverse_round_trips():
    settings = {"alter_sync": 2}
    add_op = _AddClickHouseIndexesOp(
        "events",
        [ClickHouseIndex("idx_1", "user_id", "minmax"), ClickHouseIndex("idx_2", "event_name", "set(100)")],
        schema="olap",
        clickhouse_settings=settings,
    )
    reversed_op = add_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseIndexesOp)
    assert reversed_op.table_name == "events"
    assert reversed_op.names == ("idx_1", "idx_2")
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings == settings


def test_add_projection_reverse_round_trips():
    settings = {"alter_sync": 2}
    add_op = _AddClickHouseProjectionOp("events", "proj_1", "SELECT user_1", schema="olap", clickhouse_settings=settings)
    reversed_op = add_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseProjectionOp)
    assert reversed_op.table_name == "events"
    assert reversed_op.name == "proj_1"
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings == settings


def test_add_projections_reverse_round_trips():
    settings = {"alter_sync": 2}
    add_op = _AddClickHouseProjectionsOp(
        "events",
        [ClickHouseProjection("proj_1", "SELECT user_1"), ClickHouseProjection("proj_2", "SELECT user_2")],
        schema="olap",
        clickhouse_settings=settings,
    )
    reversed_op = add_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseProjectionsOp)
    assert reversed_op.table_name == "events"
    assert reversed_op.names == ("proj_1", "proj_2")
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings == settings


def test_create_materialized_view_reverse_round_trips():
    create_op = _CreateClickHouseMaterializedViewOp(
        "events_mv",
        "events_sink",
        "SELECT id FROM events",
        schema="olap",
    )
    reversed_op = create_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseMaterializedViewOp)
    assert reversed_op.name == "events_mv"
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings is None


def test_create_dictionary_reverse_round_trips():
    settings = {"distributed_ddl_task_timeout": 120}
    create_op = _CreateClickHouseDictionaryOp(
        "dim_lookup",
        [Column("id", types.UInt32())],
        primary_key="id",
        source="CLICKHOUSE(TABLE 'dim_source')",
        layout="FLAT",
        lifetime="MIN 0 MAX 10",
        schema="olap",
        clickhouse_settings=settings,
    )
    reversed_op = create_op.reverse()
    assert isinstance(reversed_op, _DropClickHouseDictionaryOp)
    assert reversed_op.name == "dim_lookup"
    assert reversed_op.if_exists is True
    assert reversed_op.schema == "olap"
    assert reversed_op.clickhouse_settings == settings


@pytest.mark.parametrize(
    "factory",
    [
        lambda: ClickHouseIndex("idx_1", "user_id", "minmax", first=True, after_index="idx_0"),
        lambda: ClickHouseProjection("proj_1", "SELECT user_1", first=True, after_projection="proj_0"),
        lambda: _AddClickHouseIndexOp("events", "idx_1", "user_id", "minmax", first=True, after_index="idx_0"),
        lambda: _AddClickHouseProjectionOp("events", "proj_1", "SELECT user_1", first=True, after_projection="proj_0"),
    ],
)
def test_first_and_after_are_mutually_exclusive(factory):
    with pytest.raises(ValueError):
        factory()


def test_clickhouse_ddl_ops_registered_on_operations():
    op, _ = _offline_op()
    for name in (
        "add_clickhouse_index",
        "add_clickhouse_indexes",
        "drop_clickhouse_index",
        "drop_clickhouse_indexes",
        "materialize_clickhouse_index",
        "add_clickhouse_projection",
        "add_clickhouse_projections",
        "drop_clickhouse_projection",
        "drop_clickhouse_projections",
        "materialize_clickhouse_projection",
        "modify_clickhouse_table_settings",
        "reset_clickhouse_table_settings",
        "create_clickhouse_materialized_view",
        "drop_clickhouse_materialized_view",
        "create_clickhouse_dictionary",
        "drop_clickhouse_dictionary",
        "reload_clickhouse_dictionary",
    ):
        assert callable(getattr(op, name))


def test_clickhouse_custom_ops_autogenerate_render():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    generated = render_python_code(
        ops.UpgradeOps(
            ops=[
                _AddClickHouseIndexOp("events", "idx_1", "user_id", "minmax", schema="olap"),
                _AddClickHouseIndexesOp("events", [ClickHouseIndex("idx_1", "user_id", "minmax")]),
                _DropClickHouseIndexOp("events", "idx_1", if_exists=True),
                _DropClickHouseIndexesOp("events", ["idx_1", "idx_2"]),
                _MaterializeClickHouseIndexOp("events", "idx_1", partition="202401"),
                _AddClickHouseProjectionOp("events", "proj_1", "SELECT user_1"),
                _AddClickHouseProjectionsOp("events", [ClickHouseProjection("proj_1", "SELECT user_1")]),
                _DropClickHouseProjectionOp("events", "proj_1"),
                _DropClickHouseProjectionsOp("events", ["proj_1", "proj_2"]),
                _MaterializeClickHouseProjectionOp("events", "proj_1"),
                _ModifyClickHouseTableSettingsOp("events", {"merge_with_ttl_timeout": 79}),
                _ResetClickHouseTableSettingsOp("events", ["merge_with_ttl_timeout"]),
                _CreateClickHouseMaterializedViewOp("events_mv", "events_sink", "SELECT id FROM events"),
                _DropClickHouseMaterializedViewOp("events_mv"),
                _CreateClickHouseDictionaryOp(
                    "dim_lookup",
                    [Column("id", types.UInt32())],
                    primary_key="id",
                    source="CLICKHOUSE(TABLE 'dim_source')",
                    layout="FLAT",
                    lifetime="MIN 0 MAX 10",
                ),
                _DropClickHouseDictionaryOp("dim_lookup"),
                _ReloadClickHouseDictionaryOp("dim_lookup"),
            ]
        ),
        migration_context=context,
    )

    for expected in (
        "op.add_clickhouse_index(",
        "op.add_clickhouse_indexes(",
        "op.drop_clickhouse_index(",
        "op.drop_clickhouse_indexes(",
        "op.materialize_clickhouse_index(",
        "op.add_clickhouse_projection(",
        "op.add_clickhouse_projections(",
        "op.drop_clickhouse_projection(",
        "op.drop_clickhouse_projections(",
        "op.materialize_clickhouse_projection(",
        "op.modify_clickhouse_table_settings(",
        "op.reset_clickhouse_table_settings(",
        "op.create_clickhouse_materialized_view(",
        "op.drop_clickhouse_materialized_view(",
        "op.create_clickhouse_dictionary(",
        "op.drop_clickhouse_dictionary(",
        "op.reload_clickhouse_dictionary(",
    ):
        assert expected in generated


@pytest.mark.parametrize(
    "operation",
    [
        _AddClickHouseIndexOp("events", "idx_1", "user_id", "minmax"),
        _AddClickHouseIndexesOp("events", [ClickHouseIndex("idx_1", "user_id", "minmax")]),
        _DropClickHouseIndexOp("events", "idx_1"),
        _DropClickHouseIndexesOp("events", ["idx_1"]),
        _MaterializeClickHouseIndexOp("events", "idx_1"),
        _AddClickHouseProjectionOp("events", "proj_1", "SELECT user_id"),
        _AddClickHouseProjectionsOp("events", [ClickHouseProjection("proj_1", "SELECT user_id")]),
        _DropClickHouseProjectionOp("events", "proj_1"),
        _DropClickHouseProjectionsOp("events", ["proj_1"]),
        _MaterializeClickHouseProjectionOp("events", "proj_1"),
        _ModifyClickHouseTableSettingsOp("events", {"merge_with_ttl_timeout": 79}),
        _ResetClickHouseTableSettingsOp("events", ["merge_with_ttl_timeout"]),
        _CreateClickHouseMaterializedViewOp("events_mv", "events", "SELECT user_id FROM events"),
        _DropClickHouseMaterializedViewOp("events_mv"),
        _CreateClickHouseDictionaryOp(
            "dim_lookup",
            [Column("id", types.UInt32())],
            primary_key="id",
            source="CLICKHOUSE(TABLE 'events')",
            layout="FLAT",
            lifetime="MIN 0 MAX 10",
        ),
        _DropClickHouseDictionaryOp("dim_lookup"),
        _ReloadClickHouseDictionaryOp("dim_lookup"),
    ],
    ids=lambda operation: type(operation).__name__,
)
def test_clickhouse_custom_ops_reject_batch_rendering(operation):
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    with pytest.raises(CommandError, match="do not support batch rendering.*render_as_batch=False"):
        render_python_code(
            ops.UpgradeOps(ops=[ops.ModifyTableOps("events", ops=[operation])]),
            migration_context=context,
            render_as_batch=True,
        )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("indexes", [None, ()])
def test_empty_index_options_do_not_change_table_rendering(reverse, indexes):
    context = MigrationContext.configure(dialect=ClickHouseDialect())
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )
    table = Table("events", MetaData(), Column("value", types.UInt32()), MergeTree(order_by="value"))
    operation = ops.CreateTableOp.from_table(table)
    if reverse:
        operation = operation.reverse()
    expected = render.render_op_text(autogen_context, operation)
    kwargs = operation.table_kw if reverse else operation.kw
    kwargs["clickhousedb_indexes"] = indexes
    assert render.render_op_text(autogen_context, operation) == expected


def test_clickhouse_custom_op_renderers_add_value_object_imports():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    autogen_context = AutogenContext(
        context,
        opts={"sqlalchemy_module_prefix": "sa.", "alembic_module_prefix": "op.", "user_module_prefix": None},
    )

    render.render_op_text(autogen_context, _AddClickHouseIndexesOp("events", [ClickHouseIndex("idx_1", "user_id", "minmax")]))
    render.render_op_text(
        autogen_context,
        _AddClickHouseProjectionsOp("events", [ClickHouseProjection("proj_1", "SELECT user_1")]),
    )

    assert "from clickhouse_connect.cc_sqlalchemy.alembic import ClickHouseIndex" in autogen_context.imports
    assert "from clickhouse_connect.cc_sqlalchemy.alembic import ClickHouseProjection" in autogen_context.imports


def test_clickhouse_custom_op_renderers_normalize_mapping_subclasses():
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"target_metadata": MetaData()})
    generated = render_python_code(
        ops.UpgradeOps(
            ops=[
                _AddClickHouseIndexOp(
                    "events",
                    "idx_1",
                    "user_id",
                    "minmax",
                    clickhouse_settings=MappingProxyType({"alter_sync": 2}),
                ),
                _ModifyClickHouseTableSettingsOp("events", MappingProxyType({"merge_with_ttl_timeout": 79})),
            ]
        ),
        migration_context=context,
    )

    assert "mappingproxy" not in generated
    assert "clickhouse_settings={'alter_sync': 2}" in generated
    assert "op.modify_clickhouse_table_settings('events', {'merge_with_ttl_timeout': 79})" in generated


def test_render_settings_module_level_matches_helper():
    from clickhouse_connect.cc_sqlalchemy.sql.ddlcompiler import ClickHouseDDLHelper, render_settings

    settings = {"flag": True, "off": False, "count": 13, "ratio": 0.5, "label": "high"}
    rendered = render_settings(settings)
    assert rendered == "flag = 1, off = 0, count = 13, ratio = 0.5, label = 'high'"
    assert ClickHouseDDLHelper.render_settings(settings) == rendered
    assert render_settings(None) == ""
    assert render_settings({}) == ""


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({}, "exactly one of every or after"),
        ({"every": "1 HOUR", "after": "1 DAY"}, "exactly one of every or after"),
        ({"after": "1 HOUR", "offset": "1 MINUTE"}, "offset requires every"),
        ({"every": ""}, "every must be a non-empty string"),
        ({"after": " "}, "after must be a non-empty string"),
        ({"every": 3600}, "every must be a non-empty string"),
        ({"every": "1 HOUR", "offset": ""}, "offset must be a non-empty string"),
        ({"every": "1 HOUR", "randomize_for": " "}, "randomize_for must be a non-empty string"),
        ({"every": "1 HOUR", "depends_on": [("db",)]}, "depends_on entries"),
        ({"every": "1 HOUR", "depends_on": [("db", "a", "b")]}, "depends_on entries"),
        ({"every": "1 HOUR", "depends_on": [("db", 13)]}, "depends_on entries"),
        ({"every": "1 HOUR", "depends_on": [13]}, "depends_on entries"),
        ({"every": "1 HOUR", "depends_on": [None]}, "depends_on entries"),
    ],
)
def test_refresh_validation(kwargs, match):
    with pytest.raises(ValueError, match=match):
        ClickHouseRefresh(**kwargs)


def test_refresh_dependency_list_entries_normalized():
    refresh = ClickHouseRefresh(every="1 HOUR", depends_on=[["db", "src"]])
    assert refresh.depends_on == (("db", "src"),)
    assert hash(refresh) == hash(ClickHouseRefresh(every="1 HOUR", depends_on=(("db", "src"),)))


def test_refresh_dependency_string_rejected():
    with pytest.raises(TypeError, match="depends_on"):
        ClickHouseRefresh(every="1 HOUR", depends_on="db.src")


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"every": "1 DAY 2 HOUR"}, "REFRESH EVERY 1 DAY 2 HOUR"),
        ({"after": "1 HOUR", "depends_on": ("src",)}, "REFRESH AFTER 1 HOUR DEPENDS ON `src`"),
        (
            {
                "every": "1 DAY",
                "offset": "2 HOUR",
                "randomize_for": "1 HOUR",
                "depends_on": ["db.src", ("odd.db", "view.name"), "unqualified`view", "db.a.b"],
                "settings": {"refresh_retries": 13, "all_replicas": True, "value": "a'b\\c%"},
                "append": True,
            },
            "REFRESH EVERY 1 DAY OFFSET 2 HOUR RANDOMIZE FOR 1 HOUR "
            "DEPENDS ON `db`.`src`, `odd.db`.`view.name`, `unqualified\\`view`, `db`.`a.b` "
            "SETTINGS refresh_retries = 13, all_replicas = 1, value = 'a\\'b\\\\c%' APPEND",
        ),
    ],
)
def test_refresh_render_and_repr(kwargs, expected):
    refresh = ClickHouseRefresh(**kwargs)
    assert refresh.render() == expected
    assert isinstance(refresh.depends_on, tuple)
    assert eval(repr(refresh), {"ClickHouseRefresh": ClickHouseRefresh}) == refresh


def test_refresh_settings_copy_equality_hash_and_defaults():
    settings = {"refresh_retries": 13}
    refresh = ClickHouseRefresh(every="1 HOUR", settings=MappingProxyType(settings))
    equal = ClickHouseRefresh(every="1 HOUR", settings=settings)
    assert refresh == equal
    assert hash(refresh) == hash(equal)
    assert refresh != ClickHouseRefresh(every="1 HOUR", settings={"refresh_retries": 79})
    settings["refresh_retries"] = 79
    assert refresh.settings == {"refresh_retries": 13}
    assert isinstance(refresh.settings, dict)
    empty = ClickHouseRefresh(every="1 HOUR", settings={})
    assert empty.settings is None
    assert repr(empty) == "ClickHouseRefresh(every='1 HOUR')"


@pytest.mark.parametrize(
    ("to_table", "kwargs", "clause"),
    [
        ("sink", {}, "TO `sink`"),
        ("sink", {"refresh": ClickHouseRefresh(every="1 HOUR")}, "REFRESH EVERY 1 HOUR TO `sink`"),
        (
            "sink",
            {"refresh": ClickHouseRefresh(after="1 HOUR", append=True), "empty": True},
            "REFRESH AFTER 1 HOUR APPEND TO `sink` EMPTY",
        ),
        (None, {"engine": engines.Memory()}, "Engine Memory"),
        (None, {"engine": "MergeTree ORDER BY id"}, "ENGINE = MergeTree ORDER BY id"),
        (
            None,
            {"engine": engines.MergeTree(order_by="id", partition_by="id", ttl="now()", settings={"index_granularity": 79})},
            "Engine MergeTree ORDER BY id PARTITION BY id TTL now() SETTINGS index_granularity = 79",
        ),
        (
            None,
            {"engine": "Memory", "refresh": ClickHouseRefresh(every="1 DAY"), "empty": True, "comment": "owner's\\view%"},
            "REFRESH EVERY 1 DAY ENGINE = Memory EMPTY COMMENT 'owner\\'s\\\\view%'",
        ),
        ("sink", {"comment": ""}, "TO `sink` COMMENT ''"),
        (
            "(sink)",
            {"columns": [Column("id`%", types.UInt32)], "sql_security": "none", "to_schema": "reporting"},
            "TO `reporting`.`(sink)` (`id\\`%` UInt32) SQL SECURITY NONE",
        ),
        (
            None,
            {
                "refresh": ClickHouseRefresh(after="1 DAY"),
                "columns": [Column("id", types.UInt32, clickhousedb_codec="LZ4")],
                "engine": "Memory",
                "empty": True,
                "definer": "CURRENT_USER",
                "sql_security": "definer",
                "comment": "hourly",
            },
            "REFRESH AFTER 1 DAY (`id` UInt32 CODEC(LZ4)) ENGINE = Memory EMPTY DEFINER = CURRENT_USER SQL SECURITY DEFINER COMMENT 'hourly'",
        ),
    ],
)
def test_materialized_view_forms_offline(to_table, kwargs, clause):
    op, buffer = _offline_op()
    op.create_clickhouse_materialized_view("mv", to_table, "SELECT 13 AS id", schema="olap", **kwargs)
    assert buffer.getvalue() == f"CREATE MATERIALIZED VIEW `olap`.`mv` {clause} AS SELECT 13 AS id;\n\n"


@pytest.mark.parametrize(
    ("to_table", "kwargs", "match"),
    [
        (None, {}, "exactly one of to_table or engine"),
        ("sink", {"engine": "Memory"}, "exactly one of to_table or engine"),
        (None, {"engine": "Memory", "to_schema": "olap"}, "to_schema requires to_table"),
        ("sink", {"empty": True}, "empty requires refresh"),
        (None, {"engine": "Memory", "empty": True}, "empty requires refresh"),
        ("sink", {"refresh": "EVERY 1 HOUR"}, "refresh must be a ClickHouseRefresh"),
        (None, {"engine": ""}, "engine must be"),
        (None, {"engine": " "}, "engine must be"),
        (None, {"engine": 13}, "engine must be"),
        ("sink", {"sql_security": "invoker"}, "INVOKER"),
        (None, {"engine": "Memory", "sql_security": "wrong"}, "sql_security must be"),
    ],
)
def test_materialized_view_validation(to_table, kwargs, match):
    op, buffer = _offline_op()
    with pytest.raises(ValueError, match=match):
        op.create_clickhouse_materialized_view("mv", to_table, "SELECT 13", **kwargs)
    assert buffer.getvalue() == ""


def test_materialized_view_revision_with_quoted_engine_column():
    column = Column("unit cost", types.UInt32)
    operation = _CreateClickHouseMaterializedViewOp(
        "(mv)", None, "SELECT 13 AS `unit cost`", schema="olap", columns=[column], engine=MergeTree(order_by=column)
    )
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=MigrationContext.configure(dialect=ClickHouseDialect()))
    op, buffer = _offline_op()
    exec(
        "\n".join(line[4:] for line in code.splitlines() if line.startswith("    ")),
        {"op": op, "sa": sa, "UInt32": types.UInt32, "MergeTree": MergeTree},
    )
    op.invoke(operation.reverse())
    assert buffer.getvalue().splitlines()[::2] == [
        "CREATE MATERIALIZED VIEW `olap`.`(mv)` (`unit cost` UInt32) Engine MergeTree ORDER BY `unit cost` AS SELECT 13 AS `unit cost`;",
        "DROP VIEW IF EXISTS `olap`.`(mv)`;",
    ]


@pytest.mark.parametrize("if_not_exists", [False, True])
@pytest.mark.parametrize("engine", [None, "Memory"])
@pytest.mark.parametrize("refresh", [None, ClickHouseRefresh(every="1 HOUR")])
def test_materialized_view_reverse_forms(if_not_exists, engine, refresh):
    operation = _CreateClickHouseMaterializedViewOp(
        "mv",
        "sink" if engine is None else None,
        "SELECT 13",
        schema="olap",
        engine=engine,
        refresh=refresh,
        if_not_exists=if_not_exists,
    )
    if if_not_exists and (engine is not None or refresh is not None):
        with pytest.raises(NotImplementedError, match="Guarded creation of an inner-engine or refreshable materialized view"):
            operation.reverse()
    else:
        reverse = operation.reverse()
        assert isinstance(reverse, _DropClickHouseMaterializedViewOp)
        assert (reverse.name, reverse.schema, reverse.if_exists) == ("mv", "olap", True)


@pytest.mark.parametrize(
    "operation",
    [
        _CreateClickHouseMaterializedViewOp("mv", "sink", "SELECT 13"),
        _CreateClickHouseMaterializedViewOp("mv", "sink", "SELECT 13", if_not_exists=True, schema="olap", to_schema="olap"),
        _CreateClickHouseMaterializedViewOp(
            "mv",
            None,
            "SELECT 13 AS id",
            engine=MergeTree(order_by="id"),
            refresh=ClickHouseRefresh(every="1 HOUR", settings={"refresh_retries": 13}),
            empty=True,
            comment="owner's\\view%",
        ),
        _CreateClickHouseMaterializedViewOp("mv", None, "SELECT 13", engine="Memory"),
        _ModifyClickHouseMaterializedViewRefreshOp(
            "mv", ClickHouseRefresh(every="2 HOUR"), schema="olap", existing_refresh=ClickHouseRefresh(every="1 HOUR")
        ),
        _ModifyClickHouseMaterializedViewQueryOp("mv", "SELECT '%%' AS id", schema="olap", existing_select="SELECT 13 AS id"),
    ],
)
def test_materialized_view_render_round_trip(operation):
    context = AutogenContext(MigrationContext.configure(dialect=ClickHouseDialect()), opts={"alembic_module_prefix": "op."})
    code = render.render_op_text(context, operation)
    captured = Mock()
    exec(code, {"op": captured, "ClickHouseRefresh": ClickHouseRefresh, "MergeTree": MergeTree})
    args, kwargs = captured.method_calls[0][1:]
    restored = type(operation)(*args, **kwargs)
    for name, value in vars(operation).items():
        if name.startswith("existing_"):
            assert name not in code
            assert getattr(restored, name) is None
        elif name == "engine" and isinstance(value, engines.TableEngine):
            assert restored.engine.compile() == value.compile()
        else:
            assert getattr(restored, name) == value
    if getattr(operation, "refresh", None) is not None:
        assert "from clickhouse_connect.cc_sqlalchemy.alembic import ClickHouseRefresh" in context.imports
    if isinstance(getattr(operation, "engine", None), engines.TableEngine):
        assert "from clickhouse_connect.cc_sqlalchemy.ddl.tableengine import *  # noqa: F401,F403" in context.imports
    if type(operation) is _CreateClickHouseMaterializedViewOp and operation.engine is None and operation.refresh is None:
        suffix = ", if_not_exists=True, schema='olap', to_schema='olap'" if operation.if_not_exists else ""
        assert code == f"op.create_clickhouse_materialized_view('mv', 'sink', 'SELECT 13'{suffix})"
    direct, direct_buffer = _offline_op()
    direct.invoke(operation)
    rendered, buffer = _offline_op()
    exec(code, {"op": rendered, "ClickHouseRefresh": ClickHouseRefresh, "MergeTree": MergeTree})
    assert buffer.getvalue() == direct_buffer.getvalue()


@pytest.mark.parametrize(
    ("operation", "field", "old", "new"),
    [
        (
            _ModifyClickHouseMaterializedViewRefreshOp,
            "refresh",
            ClickHouseRefresh(every="1 HOUR", append=True),
            ClickHouseRefresh(after="2 HOUR", append=True),
        ),
        (_ModifyClickHouseMaterializedViewQueryOp, "select", "SELECT 13", "SELECT 79"),
    ],
)
def test_materialized_view_modify_reverse(operation, field, old, new):
    with pytest.raises(NotImplementedError, match=f"needs existing_{field} to reverse"):
        operation("mv", new).reverse()
    forward = operation("mv", new, schema="olap", **{f"existing_{field}": old})
    reverse = forward.reverse()
    assert (reverse.name, reverse.schema) == ("mv", "olap")
    assert getattr(reverse, field) == old
    assert getattr(reverse, f"existing_{field}") == new
    assert getattr(reverse.reverse(), field) == new


@pytest.mark.parametrize(
    ("refresh", "existing_refresh", "match"),
    [
        (ClickHouseRefresh(every="1 HOUR", append=True), ClickHouseRefresh(every="1 HOUR"), "cannot change APPEND"),
        ("EVERY 1 HOUR", None, "refresh must be a ClickHouseRefresh"),
        (None, None, "refresh must be a ClickHouseRefresh"),
        (ClickHouseRefresh(every="1 HOUR"), "EVERY 2 HOUR", "existing_refresh must be a ClickHouseRefresh"),
    ],
)
def test_materialized_view_modify_refresh_validation(refresh, existing_refresh, match):
    with pytest.raises(ValueError, match=match):
        _ModifyClickHouseMaterializedViewRefreshOp("mv", refresh, existing_refresh=existing_refresh)


@pytest.mark.parametrize(
    ("method", "value", "clause"),
    [
        ("modify_clickhouse_materialized_view_refresh", ClickHouseRefresh(every="2 HOUR"), "REFRESH EVERY 2 HOUR"),
        ("modify_clickhouse_materialized_view_query", "SELECT '%%' AS value", "QUERY SELECT '%%' AS value"),
        (
            "modify_clickhouse_materialized_view_refresh",
            ClickHouseRefresh(every="2 HOUR", depends_on=("dep%%",)),
            "REFRESH EVERY 2 HOUR DEPENDS ON `dep%%`",
        ),
    ],
)
def test_materialized_view_modify_sql_and_literal_percent(method, value, clause):
    op, buffer = _offline_op()
    getattr(op, method)("(mv%%)", value, schema="olap")
    expected = f"ALTER TABLE `olap`.`(mv%%)` MODIFY {clause}"
    assert buffer.getvalue() == expected + ";\n\n"
    connection = Mock(dialect=ClickHouseDialect())
    context = MigrationContext.configure(connection=connection)
    getattr(Operations(context), method)("(mv%%)", value, schema="olap")
    connection.exec_driver_sql.assert_called_once_with(expected.replace("%", "%%"))
