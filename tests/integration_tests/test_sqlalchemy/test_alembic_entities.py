import pytest
import sqlalchemy as sa
from alembic.autogenerate import compare_metadata, produce_migrations, render_python_code
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Column, MetaData, event, literal_column, text

from clickhouse_connect.cc_sqlalchemy import ClickHouseFunction, ClickHouseView, register_entities, types
from clickhouse_connect.cc_sqlalchemy.alembic import (
    DROP_UNDECLARED_FUNCTIONS_OPT,
    DROP_UNDECLARED_VIEWS_OPT,
    ENTITY_SCRATCH_VIEWS_OPT,
    CreateClickHouseFunctionOp,
    CreateClickHouseViewOp,
    DropClickHouseFunctionOp,
    DropClickHouseViewOp,
    EntityComparisonError,
    include_object,
)
from clickhouse_connect.driver.binding import quote_identifier

# ruff: noqa: F811
from tests.integration_tests.test_sqlalchemy.test_alembic import ch_name  # noqa: F401
from tests.integration_tests.test_sqlalchemy.test_view_reflection import reflection_connection  # noqa: F401

pytestmark = pytest.mark.local_only


def _context(connection, names, **options):
    return MigrationContext.configure(
        connection,
        opts={
            "include_name": lambda name, type_, parents: type_ == "schema" or name in names,
            "include_object": include_object,
            **options,
        },
    )


def _metadata(*entities):
    metadata = MetaData()
    register_entities(metadata, entities)
    return metadata


@pytest.mark.parametrize("kind", ["view", "function"])
def test_entity_round_trip(reflection_connection, test_db, ch_name, kind):
    name = ch_name("cc_entity") + ("-quoted" if kind == "function" else "")
    if kind == "view":
        old = ClickHouseView(
            name,
            "SELECT toUInt32(13) AS value, 'a' AS tag",
            test_db,
            [Column("value", types.UInt32), Column("tag", types.String, server_default=literal_column("':tag %%'"))],
            "CURRENT_USER",
            "DEFINER",
        )
        new = ClickHouseView(name, "SELECT toUInt64(79) AS value", test_db, [Column("value", types.UInt64)])
        create_type, drop_type = CreateClickHouseViewOp, DropClickHouseViewOp
    else:
        old = ClickHouseFunction(name, "x -> LOWER(toString(x))")
        new = ClickHouseFunction(name, "x -> concat(toString(x), '%% :literal')")
        create_type, drop_type = CreateClickHouseFunctionOp, DropClickHouseFunctionOp

    def workflow(connection):
        context = _context(connection, {name})
        runner = Operations(context)
        old_metadata, new_metadata = _metadata(old), _metadata(new)
        try:
            initial = produce_migrations(context, old_metadata)
            (create,) = initial.upgrade_ops.ops
            assert isinstance(create, create_type)
            assert isinstance(initial.downgrade_ops.ops[0], drop_type)
            runner.invoke(create)
            assert not compare_metadata(context, old_metadata)
            edit = produce_migrations(context, new_metadata)
            (upgrade,) = edit.upgrade_ops.ops
            (downgrade,) = edit.downgrade_ops.ops
            assert isinstance(upgrade, create_type) and upgrade.or_replace
            assert isinstance(downgrade, create_type) and downgrade.or_replace
            rendered = render_python_code(edit.upgrade_ops, migration_context=context)
            assert f"op.create_clickhouse_{kind}(" in rendered and "or_replace=True" in rendered
            assert "existing_" not in rendered
            runner.invoke(upgrade)
            assert not compare_metadata(context, new_metadata)
            if kind == "view":
                assert upgrade.definer == downgrade.definer
                assert upgrade.definer is not None and upgrade.sql_security == "DEFINER"
            downgrade_source = render_python_code(edit.downgrade_ops, migration_context=context)
            namespace = {"sa": sa, "op": runner, "UInt32": types.UInt32, "String": types.String}
            exec("def downgrade():\n" + downgrade_source, namespace)
            namespace["downgrade"]()
            assert not compare_metadata(context, old_metadata)
            if kind == "view":
                stored = connection.execute(
                    text("SELECT create_table_query FROM system.tables WHERE database = :db AND name = :name"),
                    {"db": test_db, "name": name},
                ).scalar_one()
                assert "DEFAULT ':tag %%'" in stored
            drop_context = _context(connection, {name}, **{DROP_UNDECLARED_VIEWS_OPT: True, DROP_UNDECLARED_FUNCTIONS_OPT: True})
            removal = produce_migrations(drop_context, _metadata())
            assert isinstance(removal.upgrade_ops.ops[0], drop_type)
            runner.invoke(removal.upgrade_ops.ops[0])
            runner.invoke(removal.downgrade_ops.ops[0])
            assert not compare_metadata(context, old_metadata)
        finally:
            runner.invoke(drop_type(name, if_exists=True, **({"schema": test_db} if kind == "view" else {})))

    reflection_connection(workflow)


@pytest.mark.parametrize(
    "select,scratch",
    [
        ("select n from {src}", False),
        ("select n from {db}.{src}", False),
        ("with c as (select n from {src}) select n from c", False),
        ("select n from (select n from {src})", False),
        ("select n from {src} where n in (select n from {src})", False),
        ("select n from {src} where n in {src}", True),
        ("select a.n from {src} a join {src} b on a.n=b.n", False),
        ("select number from numbers(13)", False),
        ("select {{p:UInt32}} as n", False),
        ("select n from {src} settings max_threads=1", False),
        ("select n from {src} order by n limit 13", False),
        ("select n from {src} union all select n from {src}", False),
        ("select LOWER(toString(n)) as s from {src}", False),
        ("select {udf}(n) as n from {src}", True),
    ],
)
def test_unchanged_select(reflection_connection, test_db, ch_name, select, scratch):
    view = ch_name("cc_view")
    source = ch_name("cc_src") if "{src}" in select else None
    function = ch_name("cc_udf") if "{udf}" in select else None
    select = select.format(src=source, db=quote_identifier(test_db), udf=function)

    def check(connection):
        context = _context(connection, {view}, **{ENTITY_SCRATCH_VIEWS_OPT: scratch})
        runner = Operations(context)
        try:
            if source is not None:
                connection.exec_driver_sql(f"CREATE TABLE {source} (n UInt32) ENGINE = Memory")
            if function is not None:
                runner.invoke(CreateClickHouseFunctionOp(function, "x -> x + 13"))
            runner.invoke(CreateClickHouseViewOp(view, select))
            metadata = _metadata(ClickHouseView(view, select))
            if function is not None:
                with pytest.raises(EntityComparisonError, match=ENTITY_SCRATCH_VIEWS_OPT):
                    compare_metadata(_context(connection, {view}), metadata)
            scratch_queries = []

            def count(_, __, statement, *args):
                if statement.startswith(("CREATE VIEW", "DROP VIEW")):
                    scratch_queries.append(statement)

            event.listen(connection, "before_cursor_execute", count)
            try:
                assert not compare_metadata(context, metadata)
                if not scratch:
                    enabled = _context(connection, {view}, **{ENTITY_SCRATCH_VIEWS_OPT: True})
                    assert not compare_metadata(enabled, metadata)
            finally:
                event.remove(connection, "before_cursor_execute", count)
            assert len(scratch_queries) == 2 * scratch
        finally:
            runner.invoke(DropClickHouseViewOp(view, if_exists=True))
            if function is not None:
                runner.invoke(DropClickHouseFunctionOp(function, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("readonly", [False, True])
def test_scratch_create_failure(reflection_connection, ch_name, readonly):
    name = ch_name("cc_scratch_failure")
    source = ch_name("cc_missing_source")

    def check(connection):
        context = _context(connection, {name}, **{ENTITY_SCRATCH_VIEWS_OPT: True})
        runner = Operations(context)
        attributes = connection.get_execution_options()
        try:
            runner.invoke(CreateClickHouseViewOp(name, "SELECT 13 AS n"))
            if readonly:
                read_connection = connection.execution_options(settings={"readonly": 1})
                read_context = _context(read_connection, {name}, **{ENTITY_SCRATCH_VIEWS_OPT: True})
                with pytest.raises(EntityComparisonError, match=r"\bCode: 164\b") as error:
                    compare_metadata(read_context, _metadata(ClickHouseView(name, "SELECT 79 AS n")))
                assert (error.value.kind, error.value.name) == ("view", name)
            else:
                (change,) = compare_metadata(context, _metadata(ClickHouseView(name, f"SELECT n FROM {source}")))
                assert change[0] == "replace_clickhouse_view"
        finally:
            connection.execution_options(settings=attributes.get("settings"))
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize(
    "old,new",
    [
        ("SELECT 13 AS n SETTINGS max_threads=1", "SELECT 13 AS n SETTINGS max_threads=2"),
        ("SELECT 13 AS n UNION ALL SELECT 79", "SELECT 13 AS n UNION DISTINCT SELECT 79"),
        ("SELECT number FROM numbers(13) ORDER BY number ASC", "SELECT number FROM numbers(13) ORDER BY number DESC"),
        ("SELECT DISTINCT number FROM numbers(13)", "SELECT number FROM numbers(13)"),
        ("SELECT a.n FROM {table} a LEFT JOIN {table} b USING (n)", "SELECT a.n FROM {table} a INNER JOIN {table} b USING (n)"),
        ("SELECT n FROM {table} FINAL", "SELECT n FROM {table}"),
    ],
)
def test_ast_does_not_hide_edits(reflection_connection, ch_name, old, new):
    name = ch_name("cc_ast_omissions")
    table = ch_name("cc_ast_table") if "{table}" in old else None

    def check(connection):
        context = _context(connection, {name})
        runner = Operations(context)
        try:
            if table is not None:
                connection.exec_driver_sql(f"CREATE TABLE {table} (n UInt32) ENGINE = ReplacingMergeTree ORDER BY n")
            runner.invoke(CreateClickHouseViewOp(name, old.format(table=table)))
            (diff,) = compare_metadata(context, _metadata(ClickHouseView(name, new.format(table=table))))
            assert diff[0] == "replace_clickhouse_view"
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("clause", ["FROM {ref}", "FROM {src} JOIN {ref} USING (n)", "FROM {src} WHERE n IN (SELECT n FROM {ref})"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("scratch", [False, True])
def test_cte_shadows_session_table(reflection_connection, test_db, ch_name, clause, reverse, scratch):
    name, source, shadow = (ch_name(prefix) for prefix in ("cc_view", "cc_src", "cc_shadow"))
    head = f"WITH {shadow} AS (SELECT toUInt32(13) AS n) SELECT n "
    bare = head + clause.format(ref=shadow, src=source)
    qualified = head + clause.format(ref=f"{quote_identifier(test_db)}.{shadow}", src=source)
    old, new = (qualified, bare) if reverse else (bare, qualified)

    def check(connection):
        context = _context(connection, {name}, **{ENTITY_SCRATCH_VIEWS_OPT: scratch})
        runner = Operations(context)
        try:
            for table in (source, shadow):
                connection.exec_driver_sql(f"CREATE TABLE {table} (n UInt32) ENGINE = Memory")
            runner.invoke(CreateClickHouseViewOp(name, old))
            (change,) = compare_metadata(context, _metadata(ClickHouseView(name, new)))
            assert change[0] == "replace_clickhouse_view"
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("operator", ["INTERSECT", "EXCEPT"])
def test_bare_set_operator_needs_explicit_mode(reflection_connection, ch_name, operator):
    name = ch_name("cc_set_operator")
    bare = f"SELECT 13 AS n {operator} SELECT 79 AS n"
    explicit = bare.replace(operator, f"{operator} ALL")

    def check(connection):
        context = _context(connection, {name})
        runner = Operations(context)
        try:
            runner.invoke(CreateClickHouseViewOp(name, bare))
            (change,) = compare_metadata(context, _metadata(ClickHouseView(name, bare)))
            assert change[0] == "replace_clickhouse_view"
            assert not compare_metadata(context, _metadata(ClickHouseView(name, explicit)))
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("kind", ["view", "function"])
def test_catalog_ignores_query_limit(reflection_connection, ch_name, kind):
    names = {ch_name(f"cc_limit_{kind}") for _ in range(3)}
    if kind == "view":
        entities = [ClickHouseView(name, "SELECT 13 AS n") for name in names]
        drop = DropClickHouseViewOp
    else:
        entities = [ClickHouseFunction(name, "x -> x") for name in names]
        drop = DropClickHouseFunctionOp

    def check(connection):
        runner = Operations(_context(connection, names))
        destination = connection.execution_options(settings={})
        # The query limit is a client option, independent of server settings.
        dbapi = destination.connection.dbapi_connection
        client = getattr(dbapi, "driver_connection", None) or dbapi.client
        previous = client.query_limit
        try:
            metadata = _metadata(*entities)
            for operation in produce_migrations(_context(destination, names), metadata).upgrade_ops.ops:
                runner.invoke(operation)
            client.query_limit = 2
            assert not compare_metadata(_context(destination, names), metadata)
        finally:
            client.query_limit = previous
            for name in names:
                runner.invoke(drop(name, if_exists=True))

    reflection_connection(check)


def test_parameterized_view_restores_explicit_columns(reflection_connection, ch_name):
    name = ch_name("cc_parameterized")
    view = ClickHouseView(name, "SELECT {p:UInt32} AS n", columns=[Column("n", types.UInt32, comment="stored")])

    def check(connection):
        context = _context(connection, {name}, **{DROP_UNDECLARED_VIEWS_OPT: True})
        runner = Operations(context)
        try:
            (create,) = produce_migrations(context, _metadata(view)).upgrade_ops.ops
            runner.invoke(create)
            assert not compare_metadata(context, _metadata(view))
            removal = produce_migrations(context, _metadata())
            (recreate,) = removal.downgrade_ops.ops
            assert recreate.columns[0].comment == "stored"
            runner.invoke(removal.upgrade_ops.ops[0])
            runner.invoke(recreate)
            assert not compare_metadata(context, _metadata(view))
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


def test_security_only_edit_round_trip(reflection_connection, ch_name):
    name = ch_name("cc_security_only")
    select = "SELECT 13 AS n"
    old = ClickHouseView(name, select, definer="CURRENT_USER", sql_security="INVOKER")
    new = ClickHouseView(name, select, definer="CURRENT_USER")

    def check(connection):
        context = _context(connection, {name})
        runner = Operations(context)
        try:
            runner.invoke(CreateClickHouseViewOp(name, select, definer=old.definer, sql_security=old.sql_security))
            script = produce_migrations(context, _metadata(new))
            (upgrade,) = script.upgrade_ops.ops
            runner.invoke(upgrade)
            assert not compare_metadata(context, _metadata(new))
            runner.invoke(script.downgrade_ops.ops[0])
            assert not compare_metadata(context, _metadata(old))
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("transitive", [False, True])
def test_changed_upstream_skips_scratch(reflection_connection, ch_name, transitive):
    name, function = (ch_name(prefix) for prefix in ("cc_dep_view", "cc_dep_function"))
    old_function = ClickHouseFunction(function, "x -> x + 13")
    new_function = ClickHouseFunction(function, "x -> x + 79")
    old_parent, new_parent = old_function, new_function
    if transitive:
        parent = ch_name("cc_dep_parent")
        old_parent = ClickHouseFunction(parent, f"x -> {function}(x)", depends_on=[old_function])
        new_parent = ClickHouseFunction(parent, old_parent.expression, depends_on=[new_function])
    select = f"SELECT {new_parent.name}(13) AS n"

    def check(connection):
        context = _context(connection, {name, function, new_parent.name}, **{ENTITY_SCRATCH_VIEWS_OPT: True})
        runner = Operations(context)
        statements = []

        def count(_, __, statement, *args):
            if "_cc_scratch_" in statement and statement.startswith(("CREATE", "DROP")):
                statements.append(statement)

        try:
            old_metadata = _metadata(old_function, old_parent, ClickHouseView(name, select, depends_on=[old_parent]))
            for operation in produce_migrations(context, old_metadata).upgrade_ops.ops:
                runner.invoke(operation)
            event.listen(connection, "before_cursor_execute", count)
            try:
                updated = ClickHouseView(name, select, depends_on=[new_parent])
                metadata = _metadata(updated, new_function, new_parent)
                script = produce_migrations(context, metadata)
                assert [type(op) for op in script.upgrade_ops.ops] == [CreateClickHouseFunctionOp, CreateClickHouseViewOp]
            finally:
                event.remove(connection, "before_cursor_execute", count)
            assert not statements
            for operation in script.upgrade_ops.ops:
                runner.invoke(operation)
            assert not compare_metadata(context, metadata)
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))
            if transitive:
                runner.invoke(DropClickHouseFunctionOp(new_parent.name, if_exists=True))
            runner.invoke(DropClickHouseFunctionOp(function, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize("filter_views", [True, False])
def test_undeclared_view_not_a_table_drop(reflection_connection, ch_name, filter_views):
    name = ch_name("cc_undeclared")

    def check(connection):
        managed = ch_name("cc_managed")
        names = {name, managed}
        context = _context(connection, names, include_object=include_object if filter_views else None)
        runner = Operations(context)
        try:
            runner.invoke(CreateClickHouseViewOp(name, "SELECT 13 AS n"))
            for drop in (None, False, True):
                configured = _context(
                    connection, names, include_object=include_object if filter_views else None, **{DROP_UNDECLARED_VIEWS_OPT: drop}
                )
                metadata = _metadata(ClickHouseView(managed, "SELECT 79 AS n"))
                upgrade = produce_migrations(configured, metadata).upgrade_ops.ops
                assert [type(op) for op in upgrade] == (
                    [DropClickHouseViewOp, CreateClickHouseViewOp] if drop is not False else [CreateClickHouseViewOp]
                )
        finally:
            runner.invoke(DropClickHouseViewOp(name, if_exists=True))

    reflection_connection(check)


def test_no_entities_adds_no_queries(reflection_connection):
    def check(connection):
        queries = []

        def count(_, __, statement, *args):
            queries.append(statement)

        context = _context(connection, set())
        event.listen(connection, "before_cursor_execute", count)
        try:
            compare_metadata(context, MetaData())
            baseline = list(queries)
            queries.clear()
            compare_metadata(context, _metadata())
            assert queries == baseline
            assert all("as_select" not in query and "system.functions" not in query for query in queries)
        finally:
            event.remove(connection, "before_cursor_execute", count)

    reflection_connection(check)
