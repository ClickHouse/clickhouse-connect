import subprocess
import sys
from dataclasses import FrozenInstanceError, replace
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from alembic.autogenerate import render_python_code
from alembic.autogenerate.api import AutogenContext
from alembic.operations import Operations, ops
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Column, MetaData, text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from clickhouse_connect.cc_sqlalchemy import (
    ClickHouseFunction,
    ClickHouseMaterializedView,
    ClickHouseRefresh,
    ClickHouseView,
    register_entities,
    types,
)
from clickhouse_connect.cc_sqlalchemy.alembic import (
    COMPARE_ENTITIES_OPT,
    DROP_UNDECLARED_FUNCTIONS_OPT,
    DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT,
    DROP_UNDECLARED_VIEWS_OPT,
    ENTITY_SCRATCH_VIEWS_OPT,
    CreateClickHouseMaterializedViewOp,
    CreateClickHouseViewOp,
    DropClickHouseFunctionOp,
    DropClickHouseMaterializedViewOp,
    DropClickHouseViewOp,
    EntityComparisonError,
    ModifyClickHouseMaterializedViewRefreshOp,
    ModifyClickHouseViewSQLSecurityOp,
)
from clickhouse_connect.cc_sqlalchemy.alembic import entities as compare
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.driver.exceptions import DatabaseError


def _context(*entities, **options):
    metadata = MetaData()
    register_entities(metadata, entities)
    context = AutogenContext(MigrationContext.configure(dialect=ClickHouseDialect(), opts=options), metadata=metadata)
    context.connection = Mock()
    return context


def test_registry_repeats_and_checks_dependencies():
    metadata = MetaData()
    function = ClickHouseFunction("adjust", "x -> x + 13")
    view = ClickHouseView("results", "SELECT adjust(79) AS value", columns=[Column("value", types.UInt32)], depends_on=[function])
    with pytest.raises(ValueError, match="not registered"):
        register_entities(metadata, [view])
    assert not metadata.info
    register_entities(metadata, [view, function])
    register_entities(
        metadata,
        [ClickHouseView("results", view.select, columns=[Column("value", types.UInt32)], depends_on=[function]), function],
    )
    assert len(metadata.info["clickhousedb_entities"]) == 2
    assert isinstance(view.columns, tuple) and view.depends_on == (function,)
    with pytest.raises(ValueError, match="Conflicting"):
        register_entities(metadata, [ClickHouseFunction("adjust", "x -> x - 13")])
    with pytest.raises(FrozenInstanceError):
        view.name = "new_name"


@pytest.mark.parametrize(
    "make,error",
    [
        (lambda: ClickHouseView("v", "SELECT 13", columns=[]), ValueError),
        (lambda: ClickHouseView("v", "SELECT 13", columns=["bad"]), TypeError),
        (lambda: ClickHouseView("v", "SELECT 13", sql_security="bad"), ValueError),
        (lambda: ClickHouseView("v", "SELECT 13", schema=""), ValueError),
        (lambda: ClickHouseFunction("f", "x -> x", depends_on=["missing"]), TypeError),
        (lambda: register_entities(MetaData(), ClickHouseFunction("f", "x -> x")), TypeError),
    ],
)
def test_invalid_entities(make, error):
    with pytest.raises(error):
        make()


def test_sqlalchemy_import_does_not_import_alembic():
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from clickhouse_connect.cc_sqlalchemy import ClickHouseEntity, register_entities; "
            "assert 'alembic' not in sys.modules",
        ],
        check=True,
    )


def test_view_reverse_preserves_security_and_columns():
    columns = [Column("n", types.UInt32)]
    replace = CreateClickHouseViewOp(
        "v",
        "SELECT 79 AS n",
        schema="warehouse",
        or_replace=True,
        existing_select="SELECT 13 AS n",
        existing_columns=columns,
        existing_definer="owner",
        existing_sql_security="definer",
    )
    old = replace.reverse()
    assert (old.select, old.columns, old.definer, old.sql_security) == ("SELECT 13 AS n", tuple(columns), "owner", "DEFINER")
    assert old.reverse().to_diff_tuple() == replace.to_diff_tuple()
    assert DropClickHouseViewOp("v", existing_select=old.select).reverse().select == old.select
    assert DropClickHouseFunctionOp("f", existing_expression="x -> x").reverse().expression == "x -> x"


@pytest.mark.parametrize("field", ["columns", "definer", "sql_security"])
def test_view_property_changes_with_identical_select(monkeypatch, field):
    select = "SELECT 13 AS n"
    old = compare._ViewRow(select, "CREATE VIEW v (`n` UInt8) DEFINER = owner SQL SECURITY DEFINER AS SELECT 13 AS n", "owner")
    changed = {"columns": [Column("n", types.UInt32)], "definer": "other_owner", "sql_security": "INVOKER"}
    context = _context(ClickHouseView("v", select, **{field: changed[field]}))
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args: {"v": old})
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (Column("n", types.UInt8),))
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    (operation,) = upgrade.ops
    assert isinstance(operation, CreateClickHouseViewOp) and operation.or_replace


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("CREATE VIEW db.v (`sql security` String DEFAULT 'AS (') AS SELECT 13", (None, None, "`sql security` String DEFAULT 'AS ('")),
        ("CREATE VIEW db.as (`n` UInt32) SQL SECURITY INVOKER AS SELECT 13 AS n", ("INVOKER", None, "`n` UInt32")),
        ("CREATE VIEW `a.b`.`SQL` DEFINER = `a b` SQL SECURITY DEFINER AS SELECT 13", ("DEFINER", "a b", None)),
    ],
)
def test_view_head(sql, expected):
    head = compare._view_head(sql)
    assert (head.mode, head.definer, head.columns) == expected
    assert head.target is head.engine is head.refresh is None


@pytest.mark.parametrize("sql", ["SELECT 13", "CREATE VIEW v (`n` UInt32) SQL FOO NONE AS SELECT 13", "CREATE VIEW v AS"])
def test_bad_view_head(sql):
    with pytest.raises(ValueError):
        compare._view_head(sql)


@pytest.mark.parametrize(
    "kwargs,error",
    [
        ({}, ValueError),
        ({"engine": "Memory", "sql_security": "invoker"}, ValueError),
        ({"engine": "Memory", "schema": ""}, ValueError),
        ({"engine": "Memory", "columns": ["bad"]}, TypeError),
        ({"engine": "Memory", "depends_on": ["bad"]}, TypeError),
    ],
)
def test_invalid_materialized_view(kwargs, error):
    with pytest.raises(error):
        ClickHouseMaterializedView("mv", "SELECT 13", **kwargs)


def test_materialized_view_registration():
    metadata = MetaData()

    def declare(column_type):
        return ClickHouseMaterializedView("v", "SELECT 13 AS n", engine="Memory", columns=[Column("n", column_type)])

    mv = declare(types.UInt8)
    consumer = ClickHouseView("consumer", "SELECT n FROM v", depends_on=[mv])
    with pytest.raises(ValueError, match="not registered"):
        register_entities(metadata, [consumer])
    register_entities(metadata, [mv, consumer])
    register_entities(metadata, [declare(types.UInt8), consumer])
    assert isinstance(mv.columns, tuple)
    with pytest.raises(ValueError, match="Conflicting"):
        register_entities(metadata, [declare(types.UInt32)])
    with pytest.raises(ValueError, match="Conflicting"):
        register_entities(metadata, [ClickHouseView(mv.name, mv.select)])


@pytest.mark.parametrize(
    "clause,target,engine",
    [
        ("TO `a.b`.`AS` (`n` UInt8)", ("a.b", "AS"), None),
        ("(`n` UInt8) ENGINE = MergeTree ORDER BY (n)", None, "MergeTree ORDER BY (n)"),
    ],
)
def test_materialized_view_head(clause, target, engine):
    refresh = "REFRESH EVERY 1 DAY OFFSET 2 HOURS RANDOMIZE FOR 5 MINUTES DEPENDS ON db.`TO` SETTINGS refresh_retries = 3 APPEND"
    head = compare._view_head(f"CREATE MATERIALIZED VIEW db.as {refresh} {clause} DEFINER = `user 1` SQL SECURITY DEFINER AS SELECT 13")
    assert (head.target, head.engine, head.refresh, head.columns) == (target, engine, refresh, "`n` UInt8")
    assert (head.mode, head.definer) == ("DEFINER", "user 1")
    assert compare._stored_refresh(head.refresh) == ClickHouseRefresh(
        every="1 DAY",
        offset="2 HOURS",
        randomize_for="5 MINUTES",
        depends_on=(("db", "TO"),),
        settings={"refresh_retries": 3},
        append=True,
    )


@pytest.mark.parametrize("column", ["as", "comment", "definer", "engine", "refresh", "sql", "to"])
def test_materialized_view_head_engine_keyword_identifier(column):
    engine = f"MergeTree ORDER BY {column} SETTINGS index_granularity = 8192"
    head = compare._view_head(
        f"CREATE MATERIALIZED VIEW db.v (`{column}` UInt8) ENGINE = {engine} COMMENT '' AS SELECT toUInt8(13) AS `{column}`"
    )
    assert head.engine == engine
    assert head.has_comment


@pytest.mark.parametrize("expression", ["engine = 1", "definer = 1"])
def test_materialized_view_head_keyword_in_engine_expression(expression):
    engine = f"MergeTree ORDER BY {expression}"
    head = compare._view_head(f"CREATE MATERIALIZED VIEW v (`n` UInt8) ENGINE = {engine} AS SELECT toUInt8(13) AS n")
    assert head.engine == engine
    assert head.definer is None


@pytest.mark.parametrize("schema", ["append", "appending"])
@pytest.mark.parametrize("append", [False, True])
def test_stored_refresh_dependency_named_like_append(schema, append):
    sql = f"REFRESH EVERY 1 DAY DEPENDS ON default.first, {schema}.second" + (" APPEND" if append else "")
    refresh = compare._stored_refresh(sql)
    assert refresh == ClickHouseRefresh(every="1 DAY", depends_on=(("default", "first"), (schema, "second")), append=append)


@pytest.mark.parametrize("cycle", [False, True])
def test_refresh_dependency_ordering(monkeypatch, cycle):
    first = ClickHouseMaterializedView(
        "z_mv", "SELECT 13", to_table="target", refresh=ClickHouseRefresh(every="1 DAY", depends_on=("a_mv",) if cycle else ())
    )
    second = ClickHouseMaterializedView(
        "a_mv", "SELECT 13", to_table="target", refresh=ClickHouseRefresh(every="1 DAY", depends_on=(("my_db", "z_mv"),))
    )
    context = _context(second, first)
    monkeypatch.setattr(compare, "_database_name", lambda *args: "my_db")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {})
    upgrade = ops.UpgradeOps([])
    if cycle:
        with pytest.raises(EntityComparisonError, match="dependency cycle") as exc:
            compare._compare_clickhouse_entities(context, upgrade, {None})
        assert exc.value.kind == "materialized_view"
    else:
        compare._compare_clickhouse_entities(context, upgrade, {None})
        assert [op.name for op in upgrade.ops if isinstance(op, CreateClickHouseMaterializedViewOp)] == ["z_mv", "a_mv"]


@pytest.mark.parametrize(
    ("fragment", "reason"),
    [
        (r"\\:word", r"contains \\:"),
        (":$", r"version-dependent bind parameter pattern with \$"),
        (":$x", r"version-dependent bind parameter pattern with \$"),
        ("$:x", r"version-dependent bind parameter pattern with \$"),
        (":a$:", r"version-dependent bind parameter pattern with \$"),
    ],
)
def test_materialized_view_refuses_unreplayable_stored_sql(monkeypatch, fragment, reason):
    context = _context(**{DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT: True})
    select = "SELECT 13 AS n"
    old = compare._ViewRow(select, f"CREATE MATERIALIZED VIEW mv TO target COMMENT '{fragment}' AS {select}", "", "MaterializedView")
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {"mv": old})
    with pytest.raises(EntityComparisonError, match=reason + " and cannot be replayed") as exc:
        compare._compare_clickhouse_entities(context, ops.UpgradeOps([]), {None})
    assert isinstance(exc.value.reflected, ClickHouseMaterializedView)


@pytest.mark.parametrize("declared", [True, False])
def test_incremental_refresh_requires_manual_comparison(monkeypatch, declared):
    select = "SELECT 13 AS n"
    mv = ClickHouseMaterializedView("mv", select, to_table="target", refresh=ClickHouseRefresh(every="1 DAY", append=True))
    old = compare._ViewRow(
        select, f"CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 DAY APPEND INCREMENTAL TO target AS {select}", "", "MaterializedView"
    )
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {"mv": old})
    context = _context(*([mv] if declared else []), **{DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT: True})
    upgrade = ops.UpgradeOps([])
    if declared:
        with pytest.raises(EntityComparisonError, match="incremental refresh requires an explicit migration"):
            compare._compare_clickhouse_entities(context, upgrade, {None})
    else:
        compare._compare_clickhouse_entities(context, upgrade, {None})
        (drop,) = upgrade.ops
        assert isinstance(drop, DropClickHouseMaterializedViewOp)
        reverse = drop.reverse()
        assert isinstance(reverse, ops.ExecuteSQLOp)
        assert reverse.sqltext == old.create_query


@pytest.mark.parametrize("fragment", [":word", "[[:alpha:]]", "x::UInt8", "12:30", "%", "%%", "{p:T}"])
def test_materialized_view_replay_text(fragment):
    sql = f"CREATE MATERIALIZED VIEW mv ENGINE = Memory AS SELECT '{fragment}' AS n"
    reverse = DropClickHouseMaterializedViewOp("mv", existing_sql=sql).reverse()
    assert isinstance(reverse, ops.ExecuteSQLOp)
    compiled = text(reverse.sqltext).compile(dialect=ClickHouseDialect(paramstyle="pyformat"))
    assert not compiled.params
    assert str(compiled) % {} == sql


@pytest.mark.parametrize("kind", ["drop", "refresh"])
def test_materialized_view_reverse_existing_sql(kind):
    if kind == "drop":
        make_op = DropClickHouseMaterializedViewOp
        old_sql = "CREATE MATERIALIZED VIEW mv ENGINE = Memory AS SELECT 13 AS n"
    else:

        def make_op(name, **kwargs):
            return ModifyClickHouseMaterializedViewRefreshOp(name, ClickHouseRefresh(every="2 DAYS"), **kwargs)

        old_sql = "ALTER TABLE mv MODIFY REFRESH EVERY 1 DAY"
    with pytest.raises(NotImplementedError):
        make_op("mv").reverse()
    reverse = make_op("mv", existing_sql=old_sql).reverse()
    assert isinstance(reverse, ops.ExecuteSQLOp)
    assert reverse.sqltext == old_sql
    with pytest.raises(ValueError, match="cannot be replayed"):
        make_op("mv", existing_sql=old_sql + r" /* \:literal */").reverse()


@pytest.mark.parametrize("change", ["definer", "remove_refresh", "no_security_with_new_target"])
def test_materialized_view_security_and_refresh_changes(monkeypatch, change):
    select = "SELECT 13 AS n"
    refresh = ClickHouseRefresh(every="1 DAY") if change == "remove_refresh" else None
    security = "" if change == "no_security_with_new_target" else " DEFINER = owner SQL SECURITY DEFINER"
    schedule = f" {refresh.render()}" if refresh else ""
    row = compare._ViewRow(
        select,
        f"CREATE MATERIALIZED VIEW mv{schedule} TO default.target{security} AS {select}",
        "owner" if security else "",
        "MaterializedView",
    )
    mv = ClickHouseMaterializedView("mv", select, to_table="target", refresh=refresh)
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {"mv": row})
    upgrade = ops.UpgradeOps([])
    if change == "no_security_with_new_target":
        with pytest.raises(EntityComparisonError, match="no security clause"):
            compare._compare_clickhouse_entities(_context(replace(mv, to_table="other", definer="other_owner")), upgrade, {None})
        return
    if change == "remove_refresh":
        compare._compare_clickhouse_entities(_context(replace(mv, refresh=None)), upgrade, {None})
        drop, create, marker = upgrade.ops
        assert isinstance(drop, DropClickHouseMaterializedViewOp)
        assert isinstance(create, CreateClickHouseMaterializedViewOp) and create.refresh is None
        assert isinstance(marker, compare._ReplayDatabaseCheck)
        assert marker.database == "default"
        guard, *_ = upgrade.reverse().ops
        assert isinstance(guard, compare._ReplayDatabaseCheck)
        assert guard.database == "default"
        output = StringIO()
        runner = Operations(MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": output}))
        runner.invoke(marker)
        assert not output.getvalue()
        runner.invoke(guard)
        assert output.getvalue().startswith("SELECT throwIf(")
    else:
        compare._compare_clickhouse_entities(_context(replace(mv, definer="other_owner")), upgrade, {None})
        (change_security,) = upgrade.ops
        assert isinstance(change_security, ModifyClickHouseViewSQLSecurityOp)
        assert change_security.definer == "other_owner" and change_security.reverse().definer == "owner"


@pytest.mark.parametrize(
    "database,select,uses_database",
    [
        ("db's", r"SELECT dictGet('db\'s.dict', 'label', 13)", True),
        ("db's", r"SELECT dictHas('db\'s_other.dict', 13)", False),
        ("db's", r"SELECT * FROM `db\'s`.source", True),
        ("db's", r"SELECT 'db\'s' FROM external.source", True),
        ("db\nname", r"SELECT * FROM `db\nname`.source", True),
    ],
)
def test_catalog_replay_database_references(database, select, uses_database):
    assert compare._sql_uses_database(select, database) is uses_database


def test_view_and_materialized_view_conflict_across_metadata(monkeypatch):
    select = "SELECT 13 AS n"
    context = _context(ClickHouseView("v", select))
    other = _context(ClickHouseMaterializedView("v", select, schema="default", engine="Memory"))
    context.metadata = [context.metadata, other.metadata]
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    with pytest.raises(EntityComparisonError, match="share the same name"):
        compare._compare_clickhouse_entities(context, ops.UpgradeOps([]), {None})


@pytest.mark.parametrize("declared_kind", ["view", "materialized_view"])
@pytest.mark.parametrize("drop", [None, False, True])
def test_declared_kind_differs_from_stored_kind(monkeypatch, declared_kind, drop):
    select = "SELECT 13 AS n"
    if declared_kind == "view":
        declared = ClickHouseView("v", select)
        row = compare._ViewRow(select, f"CREATE MATERIALIZED VIEW default.v TO default.t (`n` UInt8) AS {select}", "", "MaterializedView")
        option = DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT
        expected = ["drop_clickhouse_materialized_view", "create_clickhouse_view"]
    else:
        declared = ClickHouseMaterializedView("v", select, to_table="t")
        row = compare._ViewRow(select, f"CREATE VIEW default.v AS {select}", "")
        option = DROP_UNDECLARED_VIEWS_OPT
        expected = ["drop_clickhouse_view", "create_clickhouse_materialized_view"]
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {"v": row})
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (Column("n", types.UInt8),))
    upgrade = ops.UpgradeOps([])
    context = _context(declared, **{option: drop})
    if drop is not True:
        with pytest.raises(EntityComparisonError, match="stored object with this name is a") as error:
            compare._compare_clickhouse_entities(context, upgrade, {None})
        assert error.value.kind == declared_kind and error.value.name == "v"
        return
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert [diff[0] for diff in upgrade.as_diffs()] == expected


def test_managed_materialized_view_filters_inner_table_drops(monkeypatch):
    mv = ClickHouseMaterializedView("mv", "SELECT 13 AS n", schema="reporting", engine="Memory")
    default_inner = ops.DropTableOp(".inner_id.default")
    reporting_inner = ops.DropTableOp(".inner_id.reporting", schema="reporting")
    other_inner = ops.DropTableOp(".inner_id.other", schema="other")
    ordinary = ops.DropTableOp("table", schema="reporting")
    upgrade = ops.UpgradeOps([default_inner, reporting_inner, other_inner, ordinary])
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args, **kwargs: {})
    compare._compare_clickhouse_entities(_context(mv), upgrade, {None})
    assert isinstance(upgrade.ops[0], CreateClickHouseMaterializedViewOp)
    assert upgrade.ops[1:] == [other_inner, ordinary]


def test_refresh_modify_qualifies_session_dependencies(monkeypatch):
    select = "SELECT 13 AS n"
    refresh = ClickHouseRefresh(every="1 DAY", depends_on=("upstream",))
    mv = ClickHouseMaterializedView("mv", select, schema="reporting", to_table="target", refresh=refresh)
    row = compare._ViewRow(
        select, f"CREATE MATERIALIZED VIEW reporting.mv REFRESH EVERY 1 DAY TO default.target AS {select}", "", "MaterializedView"
    )
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda _, __, database, *args, **kwargs: {"mv": row} if database == "reporting" else {})
    monkeypatch.setattr(compare, "_format_query", lambda _, sql: sql)
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(_context(mv), upgrade, {None})
    (change,) = upgrade.ops
    assert isinstance(change, ModifyClickHouseMaterializedViewRefreshOp)
    assert change.refresh.depends_on == (("default", "upstream"),)


@pytest.mark.parametrize(
    "view_drop,function_drop,registered,expected",
    [
        (None, None, False, []),
        (True, True, False, ["drop_clickhouse_view", "drop_clickhouse_function"]),
        (True, True, True, ["drop_clickhouse_view", "create_clickhouse_function", "create_clickhouse_view", "drop_clickhouse_function"]),
        (None, None, True, ["drop_clickhouse_view", "create_clickhouse_function", "create_clickhouse_view"]),
        (False, False, True, ["create_clickhouse_function", "create_clickhouse_view"]),
    ],
)
def test_drop_options(monkeypatch, view_drop, function_drop, registered, expected):
    view = ClickHouseView("new_view", "SELECT 79 AS n")
    function = ClickHouseFunction("new_func", "x -> x")
    context = _context(
        *([view, function] if registered else []), **{DROP_UNDECLARED_VIEWS_OPT: view_drop, DROP_UNDECLARED_FUNCTIONS_OPT: function_drop}
    )
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(
        compare, "_view_catalog", lambda *args: {"old_view": compare._ViewRow("SELECT 13", "CREATE VIEW old_view AS SELECT 13", "")}
    )
    monkeypatch.setattr(compare, "_function_catalog", lambda *args: {"old_func": "CREATE FUNCTION old_func AS x -> x + 13"})
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (Column("n", types.UInt8),))
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert [diff[0] for diff in upgrade.as_diffs()] == expected


@pytest.mark.parametrize("mode", ["name", "object"])
def test_entity_filters(monkeypatch, mode):
    new = ClickHouseFunction("new", "x -> x")
    seen = []

    def filter_name(name, type_, parents):
        if mode == "name":
            seen.append((name, type_))
        return mode != "name"

    def filter_object(obj, name, type_, reflected, compare_to):
        assert isinstance(obj, ClickHouseFunction) and reflected == (name == "old")
        assert compare_to is None
        seen.append((name, type_))
        return False

    context = _context(new, include_name=filter_name, include_object=filter_object, **{DROP_UNDECLARED_FUNCTIONS_OPT: True})
    monkeypatch.setattr(compare, "_function_catalog", lambda *args: {"old": "CREATE FUNCTION old AS x -> x"})
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert seen == [("new", "function"), ("old", "function")]
    assert upgrade.is_empty()


def test_orders_dependencies_and_table_ops(monkeypatch):
    f_base = ClickHouseFunction("z_base", "x -> x + 13")
    f_dep = ClickHouseFunction("a_dep", "x -> z_base(x)", depends_on=[f_base])
    v_base = ClickHouseView("z_base", "SELECT a_dep(79)", depends_on=[f_dep])
    v_dep = ClickHouseView("a_dep", "SELECT * FROM z_base", depends_on=[v_base])
    v_tie = ClickHouseView("b_tie", "SELECT 13")
    context = _context(v_dep, f_dep, v_base, f_base, v_tie, **{DROP_UNDECLARED_FUNCTIONS_OPT: True})
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(
        compare, "_view_catalog", lambda *args: {"v_old": compare._ViewRow("SELECT 13", "CREATE VIEW v_old AS SELECT 13", "")}
    )
    monkeypatch.setattr(compare, "_function_catalog", lambda *args: {"f_old": "CREATE FUNCTION f_old AS x -> x"})
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (Column("n", types.UInt8),))
    table_op = ops.CreateTableOp("t", [Column("n", types.UInt8)])
    scratch_drop = ops.DropTableOp("_cc_scratch_test", table_kw={"clickhousedb_table_type": "view"})
    upgrade = ops.UpgradeOps([ops.DropTableOp("v_old"), scratch_drop, table_op])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert [getattr(op, "name", None) for op in upgrade.ops] == ["v_old", "z_base", "a_dep", None, "b_tie", "z_base", "a_dep", "f_old"]
    assert upgrade.ops[3] is table_op
    rendered = render_python_code(upgrade.reverse(), migration_context=context.migration_context)
    assert "op.create_clickhouse_function('f_old', 'x -> x')" in rendered
    assert "op.create_clickhouse_view('v_old', 'SELECT 13', columns=[sa.Column('n', UInt8," in rendered


def test_disabled_catalog_and_catalog_error():
    function = ClickHouseFunction("f", "x -> x")
    off = _context(function, **{COMPARE_ENTITIES_OPT: False})
    compare._compare_clickhouse_entities(off, ops.UpgradeOps([]), {None})
    off.connection.execute.assert_not_called()
    on = _context(function)
    on.connection.execute.side_effect = SQLAlchemyError("catalog denied")
    with pytest.raises(EntityComparisonError, match="catalog denied") as error:
        compare._compare_clickhouse_entities(on, ops.UpgradeOps([]), {None})
    assert error.value.kind == "function"


@pytest.mark.parametrize("code", [None, 60, 46, 47, 81, 164])
def test_scratch_cleanup_and_errors(code):
    connection = Mock()
    message = "scratch create failed"
    if code:
        connection.exec_driver_sql.side_effect = DBAPIError("create", {}, DatabaseError(message, code=code))
    else:
        connection.execute.side_effect = SQLAlchemyError("scratch catalog failed")
    if code in (60, 46, 47, 81):
        assert compare._scratch_select(connection, "default", "SELECT 13") is None
    else:
        with pytest.raises(SQLAlchemyError, match=message if code else "scratch catalog failed"):
            compare._scratch_select(connection, "default", "SELECT 13")
    queries = [call.args[0] for call in connection.exec_driver_sql.call_args_list]
    assert queries[0].startswith("CREATE VIEW `default`.`_cc_scratch_")
    assert len(queries) == (1 if code else 2)
    if not code:
        assert queries[1].startswith("DROP VIEW IF EXISTS `default`.`_cc_scratch_")


def test_scratch_parentheses_and_changed_dependency(monkeypatch):
    context = _context(**{ENTITY_SCRATCH_VIEWS_OPT: True})
    state = compare._ComparisonState()
    monkeypatch.setattr(compare, "_format_query", lambda _, sql: sql)
    monkeypatch.setattr(compare, "_ast_dump", lambda _, select, db: ("Function udf",) if "udf" in select else ("Function plus",))
    monkeypatch.setattr(compare, "_function_names", lambda _: ({}, {}))
    scratch = Mock(return_value="SELECT (n + 13)")
    monkeypatch.setattr(compare, "_scratch_select", scratch)
    args = (context, state, context.connection, "SELECT udf(n)", "SELECT n + 13", "default")
    assert not compare._select_matches(*args, True)
    scratch.assert_not_called()
    assert compare._select_matches(*args, False)


def test_removing_view_parameter_is_a_change(monkeypatch):
    context = _context()
    monkeypatch.setattr(compare, "_format_query", lambda _, sql: sql)
    monkeypatch.setattr(compare, "_ast_dump", lambda _, sql, db: None if "{" in sql else ("Literal UInt64_13",))
    assert not compare._select_matches(
        context, compare._ComparisonState(), context.connection, "SELECT 13", "SELECT {n:UInt64}", "default", False
    )


def test_scratch_escapes_percent_signs_in_the_full_statement():
    connection = Mock()
    connection.execute.return_value.scalar_one.return_value = "SELECT '%%'"
    assert compare._scratch_select(connection, "scratch%%db", "SELECT '%%'") == "SELECT '%%'"
    create, drop = (call.args[0] for call in connection.exec_driver_sql.call_args_list)
    assert create.startswith("CREATE VIEW `scratch%%%%db`.`_cc_scratch_")
    assert create.endswith("AS SELECT '%%%%'")
    assert drop.startswith("DROP VIEW IF EXISTS `scratch%%%%db`.`_cc_scratch_")


def test_catalog_cached_for_context():
    context = _context(ClickHouseFunction("f", "x -> x"))
    context.connection.execute.return_value = [SimpleNamespace(name="another", create_query="CREATE FUNCTION another AS x -> x")]
    for _ in range(2):
        compare._compare_clickhouse_entities(context, ops.UpgradeOps([]), {None})
    context.connection.execute.assert_called_once()


def test_conflict_across_metadata_reports_identity():
    one, two = MetaData(), MetaData()
    function = ClickHouseFunction("f", "x -> x")
    register_entities(one, [function])
    register_entities(two, [ClickHouseFunction("f", "x -> x + 13")])
    context = _context()
    context.metadata = [one, two]
    with pytest.raises(EntityComparisonError) as exc:
        compare._compare_clickhouse_entities(context, ops.UpgradeOps([]), {None})
    assert (exc.value.kind, exc.value.name, exc.value.schema) == ("function", "f", None)


@pytest.mark.parametrize("source", ["FROM {ref}", "FROM src JOIN {ref} USING (n)", "FROM src WHERE n IN (SELECT n FROM {ref})"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("scratch", [False, True])
def test_cte_shadows_session_table(monkeypatch, source, reverse, scratch):
    context = _context(**{ENTITY_SCRATCH_VIEWS_OPT: scratch})
    local = "WITH n0 AS (SELECT 79 AS n), `shadow` AS (SELECT 13 AS n) SELECT n " + source.format(ref="shadow")
    qualified = local.rsplit("shadow", 1)
    remote = "db.shadow".join(qualified)
    declared, reflected = (remote, local) if reverse else (local, remote)
    monkeypatch.setattr(compare, "_format_query", lambda _, sql: sql)
    monkeypatch.setattr(compare, "_function_names", lambda _: ({}, {}))
    monkeypatch.setattr(compare, "_scratch_select", lambda *args: declared)
    context.connection.exec_driver_sql.return_value.fetchall.side_effect = lambda: [
        (
            "      TableIdentifier db.shadow"
            if "db.shadow" in context.connection.exec_driver_sql.call_args.args[0]
            else "      TableIdentifier shadow",
        )
    ]
    assert not compare._select_matches(context, compare._ComparisonState(), context.connection, declared, reflected, "db", False)


def test_system_view_catalogs_are_excluded(monkeypatch):
    context = _context(ClickHouseView("v", "SELECT 13 AS n"))
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    catalog = Mock(return_value={})
    monkeypatch.setattr(compare, "_view_catalog", catalog)
    compare._compare_clickhouse_entities(context, ops.UpgradeOps([]), {None, "system", "information_schema", "INFORMATION_SCHEMA"})
    catalog.assert_called_once_with(context.connection, compare._comparison_state(context), "default", None)


@pytest.mark.parametrize("kind", ["view", "function"])
def test_catalog_query_overrides_driver_limit(kind):
    connection = Mock()
    connection.execute.return_value = []
    state = compare._ComparisonState()
    if kind == "view":
        compare._view_catalog(connection, state, "default", None)
    else:
        compare._function_catalog(connection, state)
    assert str(connection.execute.call_args.args[0]).endswith("LIMIT 18446744073709551615")


@pytest.mark.parametrize(
    "old_type,new_type,changed",
    [
        (types.UInt32, types.Nullable(types.UInt32), True),
        (types.Nullable(types.UInt32), types.UInt32, True),
        (types.LowCardinality(types.UInt32), types.LowCardinality(types.Nullable(types.UInt32)), True),
        (types.Array(types.UInt32), types.Array(types.Nullable(types.UInt32)), True),
        (types.Array(types.Nullable(types.UInt32)), types.Array(types.Nullable(types.UInt32)), False),
    ],
)
def test_view_column_nullability(monkeypatch, old_type, new_type, changed):
    select = "SELECT 13 AS n"
    context = _context(ClickHouseView("v", select, columns=[Column("n", new_type)]))
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(compare, "_view_catalog", lambda *args: {"v": compare._ViewRow(select, f"CREATE VIEW v AS {select}", "")})
    old = Column("n", old_type)
    old.nullable = old.type.nullable
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (old,))
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert bool(upgrade.ops) == changed


def test_transitive_dependency_changes_skip_scratch(monkeypatch):
    leaf = ClickHouseFunction("leaf", "x -> x + 79")
    parent = ClickHouseFunction("parent", "x -> leaf(x)", depends_on=[leaf])
    view = ClickHouseView("v", "SELECT parent(13) AS n", depends_on=[parent])
    context = _context(view, parent, leaf, **{ENTITY_SCRATCH_VIEWS_OPT: True})
    monkeypatch.setattr(compare, "_database_name", lambda *args: "default")
    monkeypatch.setattr(
        compare, "_view_catalog", lambda *args: {"v": compare._ViewRow("SELECT 26 AS n", "CREATE VIEW v AS SELECT 26 AS n", "")}
    )
    monkeypatch.setattr(compare, "_view_columns", lambda *args: (Column("n", types.UInt8),))
    monkeypatch.setattr(
        compare,
        "_function_catalog",
        lambda *args: {
            "leaf": "CREATE FUNCTION leaf AS x -> x + 13",
            "parent": "CREATE FUNCTION parent AS x -> leaf(x)",
        },
    )
    formatted = {"leaf": "CREATE FUNCTION leaf AS x -> x + 79", "parent": "CREATE FUNCTION parent AS x -> leaf(x)"}
    monkeypatch.setattr(compare, "_format_query", lambda _, sql: next(value for name, value in formatted.items() if f"`{name}`" in sql))
    monkeypatch.setattr(compare, "_function_names", lambda _: ({}, {}))
    compare_select = Mock(side_effect=lambda *args: not args[-1])
    monkeypatch.setattr(compare, "_select_matches", compare_select)
    upgrade = ops.UpgradeOps([])
    compare._compare_clickhouse_entities(context, upgrade, {None})
    assert compare_select.call_args.args[-1] is True
    assert [op.name for op in upgrade.ops] == ["leaf", "v"]
