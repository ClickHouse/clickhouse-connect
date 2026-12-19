from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from alembic.autogenerate import render_python_code
from alembic.autogenerate.api import AutogenContext
from alembic.operations import Operations, ops
from alembic.runtime.migration import MigrationContext
from sqlalchemy import MetaData
from sqlalchemy.exc import SQLAlchemyError

from clickhouse_connect.cc_sqlalchemy import ClickHouseDatabase, ClickHouseFunction, register_entities
from clickhouse_connect.cc_sqlalchemy.alembic import (
    COMPARE_ENTITIES_OPT,
    DROP_UNDECLARED_DATABASES_OPT,
    CreateClickHouseDatabaseOp,
    CreateClickHouseFunctionOp,
    DropClickHouseDatabaseOp,
    DropClickHouseFunctionOp,
    DropClickHouseMaterializedViewOp,
    EntityComparisonError,
    ModifyClickHouseDatabaseCommentOp,
    make_include_name,
    make_include_object,
)
from clickhouse_connect.cc_sqlalchemy.alembic.entities import _compare_clickhouse_entities
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect


@pytest.mark.parametrize("changes", [{"engine": "Memory"}, {"comment": "changed"}])
def test_database_registration(changes):
    metadata = MetaData()
    database = ClickHouseDatabase("managed")
    register_entities(metadata, [database, ClickHouseDatabase("managed"), ClickHouseFunction("managed", "x -> x")])
    with pytest.raises(ValueError, match="Conflicting ClickHouse entity"):
        register_entities(metadata, [ClickHouseDatabase("managed", **changes)])


@pytest.mark.parametrize(
    ("name", "engine", "message"),
    [
        ("", None, "database name"),
        ("  \t", None, "database name"),
        (13, None, "database name"),
        ("managed", "", "database engine"),
        ("managed", "  \t", "database engine"),
        ("managed", 13, "database engine"),
    ],
)
def test_database_rejects_empty_name_or_engine(name, engine, message):
    with pytest.raises(ValueError, match=message):
        ClickHouseDatabase(name, engine)


def test_database_is_not_an_entity_dependency():
    with pytest.raises(TypeError, match="depends_on"):
        ClickHouseFunction("dependent", "x -> x", depends_on=[ClickHouseDatabase("managed")])


@pytest.mark.parametrize(
    ("operation", "diff", "reverse_diff", "sql"),
    [
        (
            CreateClickHouseDatabaseOp("managed`db"),
            ("create_clickhouse_database", "managed`db", None, None),
            ("drop_clickhouse_database", "managed`db"),
            r"CREATE DATABASE `managed\`db`",
        ),
        (
            CreateClickHouseDatabaseOp("managed", engine="Memory", comment="it's \\ 100%%"),
            ("create_clickhouse_database", "managed", "Memory", "it's \\ 100%%"),
            ("drop_clickhouse_database", "managed"),
            r"CREATE DATABASE `managed` ENGINE = Memory COMMENT 'it\'s \\ 100%%'",
        ),
        (
            DropClickHouseDatabaseOp("managed", if_exists=True, existing_comment=""),
            ("drop_clickhouse_database", "managed"),
            ("create_clickhouse_database", "managed", None, None),
            "DROP DATABASE IF EXISTS `managed` SYNC",
        ),
        (
            DropClickHouseDatabaseOp("managed", existing_engine="Memory", existing_comment="stored"),
            ("drop_clickhouse_database", "managed"),
            ("create_clickhouse_database", "managed", "Memory", "stored"),
            "DROP DATABASE `managed` SYNC",
        ),
        (
            ModifyClickHouseDatabaseCommentOp("managed", None, existing_comment="stored"),
            ("modify_clickhouse_database_comment", "managed", "stored", None),
            ("modify_clickhouse_database_comment", "managed", "", "stored"),
            "ALTER DATABASE `managed` MODIFY COMMENT ''",
        ),
    ],
)
def test_database_operation_render_and_reverse(operation, diff, reverse_diff, sql):
    dialect = ClickHouseDialect()
    context = MigrationContext.configure(dialect=dialect)
    buffer = StringIO()
    offline = MigrationContext.configure(dialect=dialect, opts={"as_sql": True, "output_buffer": buffer})
    assert operation.to_diff_tuple() == diff
    assert operation.reverse().to_diff_tuple() == reverse_diff
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=context)
    exec("def run():\n" + code, namespace := {"op": Operations(offline)})
    namespace["run"]()
    assert buffer.getvalue().strip() == sql + ";"


@pytest.mark.parametrize(
    "operation",
    [
        CreateClickHouseDatabaseOp("managed", if_not_exists=True),
        DropClickHouseDatabaseOp("managed"),
        ModifyClickHouseDatabaseCommentOp("managed", "new"),
    ],
)
def test_database_operation_without_state_cannot_reverse(operation):
    with pytest.raises(NotImplementedError):
        operation.reverse()


def _compare(declarations=None, *, databases=(), relations=(), options=None, operations=(), unlisted=()):
    metadata = MetaData()
    if declarations is not None:
        register_entities(metadata, declarations)
    connection = Mock(dialect=ClickHouseDialect())

    def execute(statement, *args):
        sql = str(statement)
        if sql == "SELECT currentDatabase()":
            return Mock(scalar=lambda: "migration_db")
        if "FROM system.databases" in sql:
            if isinstance(databases, Exception):
                raise databases
            return databases
        if "FROM system.tables" in sql:
            if isinstance(relations, Exception):
                raise relations
            return relations
        if "FROM system.functions" in sql:
            return [SimpleNamespace(name="obsolete_fn", create_query="CREATE FUNCTION obsolete_fn AS x -> x")]
        if sql.startswith("EXISTS DATABASE"):
            return Mock(fetchone=lambda: (int(sql.split("`")[1] in unlisted),))
        raise AssertionError(sql)

    connection.execute.side_effect = execute
    context = MigrationContext.configure(connection, opts={"target_metadata": metadata, **(options or {})})
    upgrade = ops.UpgradeOps(list(operations))
    _compare_clickhouse_entities(AutogenContext(context), upgrade, {None})
    return upgrade, [str(call.args[0]) for call in connection.execute.call_args_list]


def _database(name, engine="Atomic", comment="", *, engine_full=""):
    return SimpleNamespace(name=name, engine=engine, comment=comment, engine_full=engine_full)


@pytest.mark.parametrize(
    ("declarations", "options", "diffs", "catalogs"),
    [
        (None, {DROP_UNDECLARED_DATABASES_OPT: True}, [], []),
        ([], {}, [], []),
        ([ClickHouseFunction("new_fn", "x -> x")], {}, [("create_clickhouse_function", "new_fn", "x -> x")], ["system.functions"]),
        ([ClickHouseDatabase("managed")], {COMPARE_ENTITIES_OPT: False, DROP_UNDECLARED_DATABASES_OPT: True}, [], []),
    ],
)
def test_database_catalog_gating(declarations, options, diffs, catalogs):
    upgrade, queries = _compare(declarations, options=options)
    assert upgrade.as_diffs() == diffs
    for query, catalog in zip(queries, catalogs, strict=True):
        assert f"FROM {catalog}" in query


def test_database_operation_order():
    declarations = [ClickHouseDatabase("new"), ClickHouseFunction("new_fn", "x -> x")]
    table_create = ops.CreateTableOp("new_table", [], schema="new")
    table_drop = ops.DropTableOp("old_table", schema="old", _reverse=ops.CreateTableOp("old_table", [], schema="old"))
    upgrade, queries = _compare(
        declarations,
        databases=[_database("old")],
        relations=[SimpleNamespace(database="old", name="old_table", engine="Memory")],
        options={DROP_UNDECLARED_DATABASES_OPT: True, "clickhousedb_drop_undeclared_functions": True},
        operations=[table_create, table_drop],
    )
    assert [type(op) for op in upgrade.ops] == [
        CreateClickHouseDatabaseOp,
        CreateClickHouseFunctionOp,
        ops.CreateTableOp,
        ops.DropTableOp,
        DropClickHouseFunctionOp,
        DropClickHouseDatabaseOp,
    ]
    assert [type(op) for op in upgrade.reverse().ops] == [
        CreateClickHouseDatabaseOp,
        CreateClickHouseFunctionOp,
        ops.CreateTableOp,
        ops.DropTableOp,
        DropClickHouseFunctionOp,
        DropClickHouseDatabaseOp,
    ]
    assert [op.name for op in upgrade.ops if isinstance(op, (CreateClickHouseDatabaseOp, DropClickHouseDatabaseOp))] == ["new", "old"]
    assert sum("FROM system.databases" in sql for sql in queries) == 1
    assert sum("FROM system.tables" in sql for sql in queries) == 1


def test_database_missing_from_catalog_is_not_created():
    upgrade, queries = _compare([ClickHouseDatabase("lake"), ClickHouseDatabase("new")], unlisted={"lake"})
    assert upgrade.as_diffs() == [("create_clickhouse_database", "new", None, None)]
    assert [sql for sql in queries if sql.startswith("EXISTS DATABASE")] == ["EXISTS DATABASE `lake`", "EXISTS DATABASE `new`"]


@pytest.mark.parametrize("hook", ["include_name", "include_object"])
def test_database_schema_filters(hook):
    schemas = frozenset({"included"})
    callback = make_include_name(schemas) if hook == "include_name" else make_include_object(include_schemas=schemas)
    options = {DROP_UNDECLARED_DATABASES_OPT: True, hook: callback}
    upgrade, queries = _compare([ClickHouseDatabase("ignored")], databases=[_database("hidden")], options=options)
    assert upgrade.is_empty()
    assert all("FROM system.tables" not in sql for sql in queries)
    upgrade, _ = _compare([], databases=[_database("included"), _database("hidden")], options=options)
    assert upgrade.as_diffs() == [("drop_clickhouse_database", "included")]


@pytest.mark.parametrize(
    ("engine", "engine_full", "matches"),
    [
        (None, "", True),
        (" Replicated ", "", True),
        ("Replicated()", "", True),
        (" Replicated ( '/db path' , 's1', 'r1' )", "Replicated('/db path', 's1', 'r1')", True),
        ("Replicated('/db  path', 's1', 'r1')", "Replicated('/db path', 's1', 'r1')", False),
        ("Atomic", "", False),
    ],
)
def test_database_engine_comparison(engine, engine_full, matches):
    declared = ClickHouseDatabase("managed", engine)
    databases = [_database("managed", "Replicated", engine_full=engine_full)]
    if matches:
        upgrade, queries = _compare([declared], databases=databases)
        assert upgrade.is_empty()
        assert all("FROM system.tables" not in sql for sql in queries)
    else:
        with pytest.raises(EntityComparisonError, match="differs from stored engine") as raised:
            _compare([declared], databases=databases)
        assert raised.value.declared == declared
        assert raised.value.reflected.engine == (engine_full or "Replicated")


@pytest.mark.parametrize(
    ("catalog", "kwargs"),
    [
        ("database catalog", {"declarations": [ClickHouseDatabase("managed")], "databases": SQLAlchemyError("denied")}),
        (
            "database contents",
            {
                "declarations": [],
                "databases": [_database("managed")],
                "relations": SQLAlchemyError("denied"),
                "options": {DROP_UNDECLARED_DATABASES_OPT: True},
            },
        ),
    ],
)
def test_database_catalog_error(catalog, kwargs):
    with pytest.raises(EntityComparisonError, match=f"cannot read {catalog}: denied"):
        _compare(**kwargs)


@pytest.mark.parametrize(
    ("engine", "full", "restore"),
    [("Atomic", "", None), ("Shared", "Shared", None), ("Replicated", "Replicated('/db', 's1', 'r1')", "Replicated('/db', 's1', 'r1')")],
)
def test_drop_database_restores_engine(engine, full, restore):
    upgrade, _ = _compare([], databases=[_database("managed", engine, engine_full=full)], options={DROP_UNDECLARED_DATABASES_OPT: True})
    assert upgrade.reverse().as_diffs() == [("create_clickhouse_database", "managed", restore, None)]


@pytest.mark.parametrize(
    ("engine", "engine_full", "reason", "advice"),
    [
        ("Replicated", "", "the catalog has no full engine definition for downgrade", f"pass {COMPARE_ENTITIES_OPT}=False"),
        (
            "PostgreSQL",
            "PostgreSQL('host', 'db', 'user_1', '[HIDDEN]')",
            "the catalog masks engine secrets",
            f"schema filters or pass {DROP_UNDECLARED_DATABASES_OPT}=False",
        ),
        (
            "PostgreSQL",
            "PostgreSQL('host', 'db', 'user_1', [HIDDEN])",
            "the catalog masks engine secrets",
            f"schema filters or pass {DROP_UNDECLARED_DATABASES_OPT}=False",
        ),
    ],
)
def test_drop_database_requires_engine_definition(engine, engine_full, reason, advice):
    with pytest.raises(EntityComparisonError, match=reason) as raised:
        _compare([], databases=[_database("managed", engine, engine_full=engine_full)], options={DROP_UNDECLARED_DATABASES_OPT: True})
    assert advice in raised.value.advice
    assert raised.value.advice in str(raised.value)


def test_excluded_databases_are_not_dropped():
    databases = [_database(name) for name in ("default", "migration_db", "system", "information_schema", "INFORMATION_SCHEMA")]
    upgrade, queries = _compare([], databases=databases, options={DROP_UNDECLARED_DATABASES_OPT: True})
    assert upgrade.is_empty()
    assert all("FROM system.tables" not in sql for sql in queries)


def test_database_cannot_drop_if_revision_adds_objects_to_it():
    with pytest.raises(EntityComparisonError, match=r"objects remain in this revision: `managed`\.`new_table`, `other`\.`kept`") as raised:
        _compare(
            [],
            databases=[_database("managed"), _database("other")],
            relations=[SimpleNamespace(database="other", name="kept", engine="Memory")],
            options={DROP_UNDECLARED_DATABASES_OPT: True},
            operations=[ops.CreateTableOp("new_table", [], schema="managed")],
        )
    assert "schema filters" in str(raised.value)
    assert f"{DROP_UNDECLARED_DATABASES_OPT}=False" in str(raised.value)
    assert COMPARE_ENTITIES_OPT not in str(raised.value)


@pytest.mark.parametrize(
    "inner, uuid", [(True, "1a77b346-7f00-4ad7-9a3e-e2cd56a754fa"), (True, None), (False, "1a77b346-7f00-4ad7-9a3e-e2cd56a754fa")]
)
def test_database_drop_checks_materialized_view_ownership(inner, uuid):
    inner_name = f".inner_id.{uuid}" if uuid is not None else ".inner.mv"
    uuid = uuid or "00000000-0000-0000-0000-000000000000"
    target = "ENGINE = Memory" if inner else "TO managed.external"
    drop = DropClickHouseMaterializedViewOp(
        "mv", schema="managed", existing_sql=f"CREATE MATERIALIZED VIEW managed.mv {target} AS SELECT 13 AS id"
    )
    options = {
        "declarations": [],
        "databases": [_database("managed")],
        "relations": [
            SimpleNamespace(database="managed", name="mv", engine="MaterializedView", uuid=uuid),
            SimpleNamespace(database="managed", name=inner_name, engine="Memory"),
        ],
        "options": {DROP_UNDECLARED_DATABASES_OPT: True},
        "operations": [drop],
    }
    if inner:
        upgrade, _ = _compare(**options)
        assert isinstance(upgrade.ops[-1], DropClickHouseDatabaseOp)
    else:
        with pytest.raises(EntityComparisonError, match=inner_name):
            _compare(**options)


def test_default_database_comment_can_be_managed():
    upgrade, _ = _compare([ClickHouseDatabase("default", comment="updated")], databases=[_database("default")])
    assert upgrade.as_diffs() == [("modify_clickhouse_database_comment", "default", "", "updated")]


def test_database_object_filter_arguments():
    new = ClickHouseDatabase("added")
    existing = ClickHouseDatabase("existing", comment="updated")
    seen = []

    def include_object(entity, name, type_, reflected, compare_to):
        seen.append((entity, name, type_, reflected, compare_to))
        return True

    _compare(
        [new, existing],
        databases=[_database("removed"), _database("existing", comment="previous")],
        options={DROP_UNDECLARED_DATABASES_OPT: True, "include_object": include_object},
    )
    assert seen == [
        (new, "added", "database", False, None),
        (existing, "existing", "database", False, ClickHouseDatabase("existing", "Atomic", "previous")),
        (ClickHouseDatabase("removed", "Atomic", ""), "removed", "database", True, None),
    ]


def test_database_comparison_with_masked_engine():
    database = _database("managed", "PostgreSQL", engine_full="PostgreSQL('host', 'db', 'user_1', '[HIDDEN]')")
    upgrade, _ = _compare([ClickHouseDatabase("managed", comment="updated")], databases=[database])
    assert upgrade.as_diffs() == [("modify_clickhouse_database_comment", "managed", "", "updated")]
    upgrade, _ = _compare([ClickHouseDatabase("managed", engine="PostgreSQL")], databases=[database])
    assert upgrade.is_empty()
    engine = "PostgreSQL('host', 'db', 'user_1', 'test_password')"
    with pytest.raises(EntityComparisonError, match="catalog hides engine arguments") as raised:
        _compare([ClickHouseDatabase("managed", engine=engine)], databases=[database])
    assert "test_password" not in str(raised.value)
    assert "schema filters" in raised.value.advice
    assert f"{DROP_UNDECLARED_DATABASES_OPT}=False" in raised.value.advice
    assert raised.value.advice in str(raised.value)
    assert COMPARE_ENTITIES_OPT not in str(raised.value)


def test_database_engine_mismatch_does_not_echo_declared_arguments():
    declared = ClickHouseDatabase("managed", engine="PostgreSQL('host', 'db', 'user_1', 'test_password')")
    with pytest.raises(EntityComparisonError, match="declared engine differs from stored engine 'Atomic'") as raised:
        _compare([declared], databases=[_database("managed", engine_full="Atomic")])
    assert "test_password" not in str(raised.value)
