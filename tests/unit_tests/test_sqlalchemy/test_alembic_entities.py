import subprocess
import sys
from dataclasses import FrozenInstanceError
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from alembic.autogenerate import render_python_code
from alembic.autogenerate.api import AutogenContext
from alembic.operations import ops
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Column, MetaData
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from clickhouse_connect.cc_sqlalchemy import ClickHouseFunction, ClickHouseView, register_entities, types
from clickhouse_connect.cc_sqlalchemy.alembic import (
    COMPARE_ENTITIES_OPT,
    DROP_UNDECLARED_FUNCTIONS_OPT,
    DROP_UNDECLARED_VIEWS_OPT,
    ENTITY_SCRATCH_VIEWS_OPT,
    CreateClickHouseViewOp,
    DropClickHouseFunctionOp,
    DropClickHouseViewOp,
    EntityComparisonError,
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
    assert compare._view_head(sql) == expected


@pytest.mark.parametrize("sql", ["SELECT 13", "CREATE VIEW v (`n` UInt32) SQL FOO NONE AS SELECT 13", "CREATE VIEW v AS"])
def test_bad_view_head(sql):
    with pytest.raises(ValueError):
        compare._view_head(sql)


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
