from dataclasses import replace
from io import StringIO
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.autogenerate import compare_metadata, produce_migrations, render_python_code
from alembic.operations import Operations
from alembic.operations.ops import CreateTableOp, DropTableOp, ExecuteSQLOp
from alembic.runtime.migration import MigrationContext
from sqlalchemy import Column, MetaData, Table, event, literal_column, text

from clickhouse_connect.cc_sqlalchemy import (
    ClickHouseDatabase,
    ClickHouseFunction,
    ClickHouseMaterializedView,
    ClickHouseRefresh,
    ClickHouseView,
    Dictionary,
    engines,
    register_entities,
    types,
)
from clickhouse_connect.cc_sqlalchemy.alembic import (
    DROP_UNDECLARED_DATABASES_OPT,
    DROP_UNDECLARED_FUNCTIONS_OPT,
    DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT,
    DROP_UNDECLARED_VIEWS_OPT,
    ENTITY_SCRATCH_VIEWS_OPT,
    CreateClickHouseDatabaseOp,
    CreateClickHouseFunctionOp,
    CreateClickHouseMaterializedViewOp,
    CreateClickHouseViewOp,
    DropClickHouseDatabaseOp,
    DropClickHouseFunctionOp,
    DropClickHouseMaterializedViewOp,
    DropClickHouseViewOp,
    EntityComparisonError,
    ModifyClickHouseMaterializedViewQueryOp,
    include_object,
    make_include_name,
    make_include_object,
)
from clickhouse_connect.cc_sqlalchemy.alembic.entities import _ReplayDatabaseCheck
from clickhouse_connect.driver.binding import quote_identifier

# ruff: noqa: F811
from tests.integration_tests.test_sqlalchemy.conftest import skip_if_sql_security_none_denied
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


@pytest.fixture
def mv_catalog(ch_name):
    name, source, target, alternate = (ch_name(f"cc_mv_{kind}") for kind in ("view", "source", "target", "alternate"))

    def create(connection, *tables):
        for table in tables:
            connection.exec_driver_sql(f"CREATE TABLE {table} (n UInt8, tag String) ENGINE = MergeTree ORDER BY n")

    def cleanup(connection):
        connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
        for table in (source, target, alternate):
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {table} SYNC")

    return name, source, target, alternate, create, cleanup


def _run_revision(connection, context, revision, *, offline=False):
    out = StringIO()
    runner = Operations(
        MigrationContext.configure(dialect=connection.dialect, opts={"as_sql": True, "output_buffer": out}) if offline else context
    )
    source = render_python_code(revision, migration_context=context)
    namespace = {
        "op": runner,
        "sa": sa,
        "ClickHouseRefresh": ClickHouseRefresh,
        "UInt8": types.UInt8,
        "UInt16": types.UInt16,
        "UInt64": types.UInt64,
        "Nullable": types.Nullable,
        "String": types.String,
        "MergeTree": engines.MergeTree,
    }
    exec("def run():\n" + source, namespace)
    namespace["run"]()
    return out.getvalue()


def test_table_drop_dependency_order(reflection_connection, test_db, ch_name):
    tables = {ch_name(f"cc_drop_order_{index}") for index in range(4)}
    view = ch_name("cc_drop_view")
    names = tables | {view}

    def check(connection):
        context = _context(connection, names, **{DROP_UNDECLARED_VIEWS_OPT: True})
        metadata = _metadata()
        for name in tables:
            connection.exec_driver_sql(f"CREATE TABLE {name} (id UInt64, label String) ENGINE = MergeTree ORDER BY id")
        connection.exec_driver_sql(f"CREATE VIEW {view} AS SELECT toUInt64(13) AS id")
        # Assign roles in Alembic's original order so the source comes before the lookup with any hash seed.
        _, *original_tables = produce_migrations(context, metadata).upgrade_ops.ops
        _, source, lookup, consumer = [op.table_name for op in original_tables]
        connection.exec_driver_sql(f"DROP TABLE {lookup} SYNC")
        connection.exec_driver_sql(f"DROP TABLE {consumer} SYNC")
        try:
            connection.exec_driver_sql(
                f"CREATE DICTIONARY {lookup} (id UInt64, label String) PRIMARY KEY id "
                f"SOURCE(CLICKHOUSE(DB '{test_db}' TABLE '{source}')) LAYOUT(HASHED()) LIFETIME(0)"
            )
            connection.exec_driver_sql(
                f"CREATE TABLE {consumer} (id UInt64, label String DEFAULT dictGet('{test_db}.{lookup}', 'label', id)) "
                "ENGINE = MergeTree ORDER BY id"
            )
            connection.exec_driver_sql(f"CREATE OR REPLACE VIEW {view} AS SELECT id FROM {lookup}")
            revision = produce_migrations(context, metadata)
            drop_view, *drop_tables = [op for op in revision.upgrade_ops.ops if not isinstance(op, _ReplayDatabaseCheck)]
            assert isinstance(drop_view, DropClickHouseViewOp)
            assert drop_view.name == view
            order = [op.table_name for op in drop_tables]
            assert order.index(consumer) < order.index(lookup) < order.index(source)

            _run_revision(connection, context, revision.upgrade_ops)
            assert names.isdisjoint(sa.inspect(connection).get_table_names())
            _run_revision(connection, context, revision.downgrade_ops)
            assert names <= set(sa.inspect(connection).get_table_names())
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {view} SYNC")
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {consumer} SYNC")
            connection.exec_driver_sql(f"DROP DICTIONARY IF EXISTS {lookup} SYNC")

    reflection_connection(check)


@pytest.mark.http_only("Connection-level database override")
def test_table_drop_checks_active_database(reflection_connection):
    database = f"cc_drop_database_{uuid4().hex}"

    def check(connection):
        connection.exec_driver_sql(f"CREATE DATABASE {database}")
        settings = connection.get_execution_options().get("settings", {})
        try:
            active = connection.execution_options(settings={**settings, "database": database})
            names = {"relation_a", "relation_b"}
            for name in names:
                active.exec_driver_sql(f"CREATE TABLE {name} (id UInt64) ENGINE = MergeTree ORDER BY id")
            context = _context(active, names)
            metadata = MetaData()
            source, lookup = [op.table_name for op in produce_migrations(context, metadata).upgrade_ops.ops]
            active.exec_driver_sql(f"DROP TABLE {lookup} SYNC")
            active.exec_driver_sql(
                f"CREATE DICTIONARY {lookup} (id UInt64) PRIMARY KEY id "
                f"SOURCE(CLICKHOUSE(DB '{database}' TABLE '{source}')) LAYOUT(FLAT()) LIFETIME(0)"
            )
            order = [op.table_name for op in produce_migrations(context, metadata).upgrade_ops.ops]
            assert order.index(lookup) < order.index(source)
        finally:
            connection.execution_options(settings=settings)
            connection.exec_driver_sql(f"DROP DATABASE {database} SYNC")

    reflection_connection(check)


@pytest.mark.parametrize(
    "change",
    ["view", "explicit_schema", "merge", "view_drop", "view_columns", "mv_query", "mv_target", "mv_refresh", "external_target"],
)
def test_cross_database_entity_replay(test_engine, ch_name, change):
    # Two synchronous engines simulate the same revision history in different databases.
    suffix = uuid4().hex
    origin_db, destination_db, shared_db = (f"cc replay {suffix} {label}" for label in ("from", "to", "shared"))
    name = ch_name("cc_replay")
    schema = shared_db if change == "explicit_schema" else None
    source = (
        f"{quote_identifier(shared_db)}.source" if change in ("view_columns", "mv_target", "mv_refresh", "external_target") else "source"
    )
    if change == "merge":
        source = "merge(currentDatabase(), '^source$')"
    select = f"SELECT n FROM {source}"
    refresh = ClickHouseRefresh(every="1 DAY", depends_on=("upstream",)) if change == "mv_refresh" else None
    if change in ("mv_query", "mv_target", "mv_refresh", "external_target"):
        old = ClickHouseMaterializedView(
            name, select, to_table="target", to_schema=shared_db if change == "external_target" else None, refresh=refresh
        )
    else:
        columns = (
            [Column("n", types.UInt8, server_default=literal_column(f"length('{origin_db}.source')"))] if change == "view_columns" else None
        )
        old = ClickHouseView(name, select, schema=schema, columns=columns)
    if change in ("mv_target", "external_target"):
        new = replace(old, to_table="alternate")
    elif change == "mv_refresh":
        new = replace(old, refresh=replace(refresh, every="2 DAYS"))
    else:
        new = replace(old, select=select + " WHERE n > 13")
    needs_guard = change != "external_target"
    drops_view = change in ("view_drop", "view_columns")
    replay_engines = [sa.create_engine(test_engine.url.set(database=database)) for database in (origin_db, destination_db)]

    def stored(connection):
        return connection.execute(
            text("SELECT create_table_query FROM system.tables WHERE database = :database AND name = :name"),
            {"database": schema or connection.engine.url.database, "name": name},
        ).scalar_one_or_none()

    with test_engine.connect() as admin:
        try:
            for database in (origin_db, destination_db, shared_db):
                identifier = quote_identifier(database)
                admin.exec_driver_sql(f"CREATE DATABASE {identifier}")
                admin.exec_driver_sql(f"CREATE TABLE {identifier}.source (n UInt8) ENGINE Memory")
                if isinstance(old, ClickHouseMaterializedView):
                    for table in ("target", "alternate"):
                        admin.exec_driver_sql(f"CREATE TABLE {identifier}.{table} (n UInt8) ENGINE Memory")
                if refresh and database != shared_db:
                    admin.exec_driver_sql(f"CREATE MATERIALIZED VIEW {identifier}.upstream REFRESH EVERY 1 DAY ENGINE Memory AS SELECT 13")
            with replay_engines[0].connect() as origin, replay_engines[1].connect() as destination:
                names = {name, "unrelated"}
                context = _context(origin, names, **{DROP_UNDECLARED_VIEWS_OPT: drops_view})
                initial = produce_migrations(context, _metadata(old))
                _run_revision(origin, context, initial.upgrade_ops)
                before = stored(origin)
                if change == "merge":
                    # ClickHouse 26.3 keeps currentDatabase() in stored table function arguments.
                    needs_guard = "currentDatabase()" not in before
                metadata = _metadata() if drops_view else _metadata(new)
                if change == "view":
                    sa.Table("unrelated", metadata, Column("n", types.UInt8), engines.MergeTree(order_by="n"))
                edit = produce_migrations(context, metadata)
                _run_revision(origin, context, edit.upgrade_ops)
                assert stored(origin) != before
                _run_revision(origin, context, edit.downgrade_ops)
                assert stored(origin) == before
                if schema:
                    _run_revision(origin, context, initial.downgrade_ops)

                other_context = _context(destination, names)
                _run_revision(destination, other_context, initial.upgrade_ops)
                before = stored(destination)
                assert not _run_revision(destination, other_context, edit.upgrade_ops, offline=True).startswith("SELECT throwIf(")
                _run_revision(destination, other_context, edit.upgrade_ops)
                upgraded = stored(destination)
                assert upgraded != before
                if refresh:
                    assert f"DEPENDS ON {quote_identifier(destination_db)}.upstream" in upgraded
                offline = _run_revision(destination, other_context, edit.downgrade_ops, offline=True)
                assert offline.startswith("SELECT throwIf(") == needs_guard
                if not needs_guard:
                    _run_revision(destination, other_context, edit.downgrade_ops)
                    assert stored(destination) == before
                    return

                statements = []

                def collect(_, __, statement, *args):
                    statements.append(statement)

                event.listen(destination, "before_cursor_execute", collect)
                try:
                    with pytest.raises(sa.exc.DatabaseError, match="database where it was generated") as exc:
                        _run_revision(destination, other_context, edit.downgrade_ops)
                    assert origin_db in str(exc.value)
                finally:
                    event.remove(destination, "before_cursor_execute", collect)
                (statement,) = statements
                assert statement.startswith("SELECT throwIf(")
                assert stored(destination) == upgraded
        finally:
            for engine in replay_engines:
                engine.dispose()
            for database in (origin_db, destination_db, shared_db):
                admin.exec_driver_sql(f"DROP DATABASE IF EXISTS {quote_identifier(database)} SYNC")


@pytest.mark.parametrize(
    "change,expected",
    [
        ("to_query", ["modify_clickhouse_materialized_view_query"]),
        ("inner_query", ["modify_clickhouse_materialized_view_query"]),
        ("refresh_schedule", ["modify_clickhouse_materialized_view_refresh"]),
        ("refresh_settings_order", ["modify_clickhouse_materialized_view_refresh"]),
        ("refresh_replicas_spelling", ["modify_clickhouse_materialized_view_refresh"]),
        ("security", ["modify_clickhouse_view_sql_security"]),
        ("no_security", None),
        ("target", ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        ("columns", ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        ("append", ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        ("all_replicas", ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        ("regular_to_refresh", ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        ("to_inner", None),
        ("inner_to", None),
        ("inner_columns", None),
        ("ignored", []),
    ],
)
def test_materialized_view_round_trip(reflection_connection, test_db, mv_catalog, change, expected):
    name, source, target, alternate, create_tables, cleanup = mv_catalog
    select = f"SELECT n, concat(tag, ':word %% {{p:T}}') AS tag FROM {source}"
    mode = {} if change == "no_security" else {"definer": "CURRENT_USER", "sql_security": "DEFINER"}
    form = {"engine": "MergeTree ORDER BY n"} if change.startswith("inner_") else {"to_table": target}
    refresh = ClickHouseRefresh(every="1 DAY", settings={"refresh_retries": 2, "refresh_retry_initial_backoff_ms": 110})
    if change == "refresh_schedule":
        refresh = replace(refresh, depends_on=((test_db, f"{name}-:word%{{p:T}}"),))
    refreshable = change.startswith("refresh_") or change in ("append", "all_replicas")
    old = ClickHouseMaterializedView(
        name, select, **form, **mode, comment=":word %% {p:T}", refresh=refresh if refreshable else None, empty=refreshable
    )
    columns = [Column("n", types.UInt16), Column("tag", types.String)]
    edits = {
        "to_query": {"select": select.replace("concat(tag", "concat(upper(tag)")},
        "inner_query": {"select": select.replace("concat(tag", "concat(upper(tag)")},
        "refresh_schedule": {"refresh": replace(refresh, every="2 DAYS")},
        "refresh_settings_order": {"refresh": replace(refresh, settings=dict(reversed(list(refresh.settings.items()))))},
        "refresh_replicas_spelling": {"refresh": replace(refresh, settings={"all_replicas": "false"})},
        "security": {"sql_security": "NONE", "definer": None},
        "no_security": {"sql_security": "DEFINER", "definer": "CURRENT_USER"},
        "target": {"to_table": alternate},
        "columns": {"columns": columns},
        "append": {"refresh": replace(refresh, append=True)},
        "all_replicas": {"refresh": replace(refresh, settings={"all_replicas": 1})},
        "regular_to_refresh": {"refresh": refresh, "empty": True},
        "to_inner": {"to_table": None, "engine": "MergeTree ORDER BY n"},
        "inner_to": {"to_table": target, "engine": None},
        "inner_columns": {"columns": [Column("n", types.Nullable(types.UInt8)), Column("tag", types.String)]},
        "ignored": {"engine": "Memory", "comment": "changed"},
    }
    if change == "ignored":
        old = replace(old, to_table=None, engine="MergeTree ORDER BY n", refresh=replace(refresh, append=True), empty=True)
        edits[change]["empty"] = False
    new = replace(old, **edits[change])
    if expected and expected[0] == "drop_clickhouse_materialized_view":
        new = replace(new, definer=None, sql_security=None, comment=None)

    def check(connection):
        context = _context(connection, {name})
        old_metadata, new_metadata = _metadata(old), _metadata(new)

        def stored():
            return connection.execute(
                text("SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = :name"), {"name": name}
            ).scalar_one()

        try:
            create_tables(connection, source, target, *([alternate] if change == "target" else []))
            initial = produce_migrations(context, old_metadata)
            assert isinstance(initial.upgrade_ops.ops[0], CreateClickHouseMaterializedViewOp)
            assert isinstance(initial.downgrade_ops.ops[0], DropClickHouseMaterializedViewOp)
            _run_revision(connection, context, initial.upgrade_ops)
            original_sql = stored()
            assert not compare_metadata(context, old_metadata)
            if expected is None:
                with pytest.raises(EntityComparisonError, match="no security clause" if change == "no_security" else "inner-engine"):
                    produce_migrations(context, new_metadata)
                return
            assert [diff[0] for diff in compare_metadata(context, new_metadata)] == expected
            if not expected:
                return
            edit = produce_migrations(context, new_metadata)
            with skip_if_sql_security_none_denied(new.sql_security):
                _run_revision(connection, context, edit.upgrade_ops)
            assert not compare_metadata(context, new_metadata)
            if expected[0] == "drop_clickhouse_materialized_view":
                assert "DEFINER = " in stored() and "COMMENT ':word %% {p:T}'" in stored()
                replay = _run_revision(connection, context, edit.downgrade_ops, offline=True)
                expected_create = original_sql.replace(f"CREATE MATERIALIZED VIEW {test_db}.", "CREATE MATERIALIZED VIEW ", 1)
                assert replay.startswith("SELECT throwIf(") and expected_create + ";" in replay
            elif change == "refresh_schedule":
                old_refresh = original_sql[original_sql.index("REFRESH ") : original_sql.index(" TO ")]
                assert f"MODIFY {old_refresh};" in _run_revision(connection, context, edit.downgrade_ops, offline=True)
            _run_revision(connection, context, edit.downgrade_ops)
            assert not compare_metadata(context, old_metadata)
            assert stored() == original_sql
            if change == "inner_query":
                drop_context = _context(connection, {name}, **{DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT: True})
                removal = produce_migrations(drop_context, _metadata())
                _run_revision(connection, drop_context, removal.upgrade_ops)
                replay = _run_revision(connection, drop_context, removal.downgrade_ops, offline=True)
                expected_create = original_sql.replace(f"CREATE MATERIALIZED VIEW {test_db}.", "CREATE MATERIALIZED VIEW ", 1)
                assert replay.startswith("SELECT throwIf(") and expected_create + ";" in replay
                _run_revision(connection, drop_context, removal.downgrade_ops)
                assert stored() == original_sql
        finally:
            cleanup(connection)

    reflection_connection(check)


def test_refresh_dependency_uses_session_database_in_alter(reflection_connection, test_db, ch_name, mv_catalog):
    name, source, target, _, create_tables, cleanup = mv_catalog
    schema = ch_name("cc_mv_schema")
    upstream = ch_name("cc_mv_upstream")
    select = f"SELECT n, tag FROM {quote_identifier(test_db)}.{source}"
    refresh = ClickHouseRefresh(every="1 DAY")
    first = ClickHouseMaterializedView(upstream, select, to_table=target, refresh=refresh, empty=True)
    second = ClickHouseMaterializedView(
        name, select, schema=schema, to_table=target, to_schema=test_db, refresh=replace(refresh, append=True), empty=True
    )
    edited = replace(second, refresh=replace(second.refresh, depends_on=(upstream,)))

    def check(connection):
        context = _context(connection, {name, upstream})
        try:
            connection.exec_driver_sql(f"CREATE DATABASE {schema}")
            create_tables(connection, source, target)
            initial = produce_migrations(context, _metadata(first, second))
            _run_revision(connection, context, initial.upgrade_ops)
            metadata = _metadata(first, edited)
            migration = produce_migrations(context, metadata)
            (alter,) = migration.upgrade_ops.ops
            _run_revision(connection, context, migration.upgrade_ops)
            stored = connection.execute(
                text("SELECT create_table_query FROM system.tables WHERE database = :db AND name = :name"),
                {"db": schema, "name": name},
            ).scalar_one()
            assert f"DEPENDS ON {test_db}.{upstream}" in stored
            assert alter.refresh.depends_on == ((test_db, upstream),)
            assert not compare_metadata(context, metadata)
        finally:
            connection.exec_driver_sql(f"DROP DATABASE IF EXISTS {schema} SYNC")
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {upstream} SYNC")
            cleanup(connection)

    reflection_connection(check)


def test_inner_engine_materialized_view_without_object_filter(reflection_connection, ch_name):
    name = ch_name("cc_inner_mv")
    select = "SELECT toUInt8(13) AS n"
    declaration = ClickHouseMaterializedView(name, select, engine="Memory")

    def check(connection):
        context = _context(
            connection,
            {name},
            include_name=lambda candidate, kind, _: kind == "schema" or candidate == name or (candidate or "").startswith(".inner"),
            include_object=None,
        )
        runner = Operations(context)
        try:
            runner.invoke(CreateClickHouseMaterializedViewOp(name, None, select, engine="Memory"))
            assert not compare_metadata(context, _metadata(declaration))
        finally:
            runner.invoke(DropClickHouseMaterializedViewOp(name, if_exists=True))

    reflection_connection(check)


@pytest.mark.parametrize(
    "option,registered,bundled,filtered,expected",
    [
        (None, False, True, None, []),
        (None, True, True, None, ["drop_clickhouse_materialized_view", "create_clickhouse_materialized_view"]),
        (True, False, False, None, ["drop_clickhouse_materialized_view"]),
        (False, True, False, None, ["create_clickhouse_materialized_view"]),
        (True, False, True, "name", []),
        (True, False, True, "object", []),
    ],
)
def test_undeclared_materialized_view(reflection_connection, ch_name, mv_catalog, option, registered, bundled, filtered, expected):
    name, _, target, _, create_tables, cleanup = mv_catalog
    new_name = ch_name("cc_mv_new")
    select = "SELECT toUInt8(13) AS n, 'new' AS tag"
    calls = []

    def name_filter(name_, kind, parents):
        if kind == "materialized_view":
            calls.append((kind, name_, parents["schema_name"]))
            return filtered != "name"
        return kind == "schema" or (name_ == name and kind == "table")

    def object_filter(entity, name_, kind, reflected, compare_to):
        if kind == "materialized_view":
            assert isinstance(entity, ClickHouseMaterializedView)
            calls.append((reflected, name_, entity.to_table, compare_to))
            return filtered != "object"
        return include_object(entity, name_, kind, reflected, compare_to) if bundled else True

    def check(connection):
        try:
            create_tables(connection, target)
            context = _context(connection, {name, new_name})
            Operations(context).invoke(CreateClickHouseMaterializedViewOp(name, target, select))
            context = _context(
                connection,
                {name, new_name},
                include_name=name_filter,
                include_object=object_filter,
                **({DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT: option} if option is not None else {}),
            )
            metadata = _metadata(*([ClickHouseMaterializedView(new_name, select, to_table=target)] if registered else []))
            assert [diff[0] for diff in compare_metadata(context, metadata)] == expected
            if filtered == "name":
                assert calls == [("materialized_view", name, None)]
            elif filtered == "object":
                assert calls == [("materialized_view", name, None), (True, name, target, None)]
        finally:
            cleanup(connection)

    reflection_connection(check)


@pytest.mark.parametrize("upstream_first_by_name", [False, True])
def test_materialized_view_refresh_dependency_round_trip(reflection_connection, test_db, ch_name, mv_catalog, upstream_first_by_name):
    name, source, target, alternate, create_tables, cleanup = mv_catalog
    upstream = ch_name("aa_mv_upstream" if upstream_first_by_name else "zz_mv_upstream")
    select = f"SELECT n, tag FROM {source}"
    first = ClickHouseMaterializedView(upstream, select, to_table=target, refresh=ClickHouseRefresh(every="1 DAY"), empty=True)
    second = ClickHouseMaterializedView(
        name, select, to_table=target, refresh=ClickHouseRefresh(every="1 DAY", depends_on=(upstream,), append=True), empty=True
    )

    def check(connection):
        context = _context(connection, {name, upstream})
        old = _metadata(second, first)
        try:
            create_tables(connection, source, target, alternate)
            initial = produce_migrations(context, old)
            assert [op.name for op in initial.upgrade_ops.ops] == [upstream, name]
            _run_revision(connection, context, initial.upgrade_ops)
            for spelling in (f"{test_db}.{upstream}", (test_db, upstream)):
                equivalent = replace(second, refresh=replace(second.refresh, depends_on=(spelling,)))
                assert not compare_metadata(context, _metadata(equivalent, first))
            edited = _metadata(replace(second, to_table=alternate), replace(first, to_table=alternate))
            edit = produce_migrations(context, edited)
            assert [
                op.name
                for op in edit.upgrade_ops.ops
                if isinstance(op, (DropClickHouseMaterializedViewOp, CreateClickHouseMaterializedViewOp))
            ] == [name, upstream, upstream, name]
            _run_revision(connection, context, edit.upgrade_ops)
            assert not compare_metadata(context, edited)
            _run_revision(connection, context, edit.downgrade_ops)
            assert not compare_metadata(context, old)
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {upstream} SYNC")
            cleanup(connection)

    reflection_connection(check)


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


@pytest.mark.parametrize("stored_kind", ["view", "materialized_view"])
def test_declared_kind_differs_from_stored_kind(reflection_connection, ch_name, stored_kind):
    name, target = ch_name("cc_kind"), ch_name("cc_kind_target")

    def check(connection):
        context = _context(connection, {name, target})
        runner = Operations(context)
        try:
            connection.exec_driver_sql(f"CREATE TABLE {target} (n UInt8) ENGINE = MergeTree ORDER BY n")
            if stored_kind == "view":
                runner.invoke(CreateClickHouseViewOp(name, "SELECT 13 AS n"))
                declared = ClickHouseMaterializedView(name, "SELECT 13 AS n", to_table=target)
            else:
                runner.invoke(CreateClickHouseMaterializedViewOp(name, target, "SELECT 13 AS n"))
                declared = ClickHouseView(name, "SELECT 13 AS n")
            with pytest.raises(EntityComparisonError, match=f"stored object with this name is a {stored_kind.replace('_', ' ')}"):
                produce_migrations(context, _metadata(declared))
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {target} SYNC")

    reflection_connection(check)


@pytest.mark.parametrize("kind,strict", [("materialized_view", False), ("materialized_view", True), ("view", True)])
def test_move_view_to_new_source(reflection_connection, ch_name, kind, strict):
    name, old_source, new_source, target = (ch_name(f"move_{role}") for role in ("view", "old", "new", "target"))
    select = f"SELECT n FROM {quote_identifier(old_source)} AS original"
    old_view = ClickHouseMaterializedView(name, select, to_table=target) if kind == "materialized_view" else ClickHouseView(name, select)
    new_view = replace(old_view, select=f"SELECT n FROM {new_source}")
    old_metadata, new_metadata = _metadata(old_view), _metadata(new_view)
    for metadata, source in ((old_metadata, old_source), (new_metadata, new_source)):
        Table(source, metadata, Column("n", types.UInt8, primary_key=True), engines.MergeTree(order_by="n"))

    def check(connection):
        context = _context(connection, {name, old_source, new_source})
        statement = text("SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = :name")
        connection.exec_driver_sql(f"SET check_referential_table_dependencies = {int(strict)}")
        try:
            if kind == "materialized_view":
                connection.exec_driver_sql(f"CREATE TABLE {target} (n UInt8) ENGINE MergeTree ORDER BY n")
            initial = produce_migrations(context, old_metadata)
            _run_revision(connection, context, initial.upgrade_ops)
            original_select = connection.execute(statement, {"name": name}).scalar_one()
            edit = produce_migrations(context, new_metadata)
            _run_revision(connection, context, edit.upgrade_ops)
            assert new_source in connection.execute(statement, {"name": name}).scalar_one()
            _run_revision(connection, context, edit.downgrade_ops)
            assert connection.execute(statement, {"name": name}).scalar_one() == original_select
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
            for table in (old_source, new_source, target):
                connection.exec_driver_sql(f"DROP TABLE IF EXISTS {table} SYNC")

    reflection_connection(check)


@pytest.mark.parametrize("lookup", ["dictGet", "joinGet"])
def test_defer_lookup_source_drop_until_after_materialized_view_edit(reflection_connection, test_db, ch_name, lookup):
    name, source, target, lookup_table, dictionary_source = (
        ch_name(f"cc_lookup_{kind}") for kind in ("mv", "src", "tgt", "lkp", "dictsrc")
    )
    new = ClickHouseMaterializedView(name, f"SELECT n, 'user_1' AS label FROM {source}", to_table=target)
    old = replace(new, select=f"SELECT n, {lookup}('{lookup_table}', 'label', toUInt64(n)) AS label FROM {source}")
    create_join = f"CREATE TABLE {lookup_table} (k UInt64, label String) ENGINE Join(ANY, LEFT, k)"

    def check(connection):
        context = _context(connection, {name, lookup_table, "k", "label"})
        statement = text("SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = :name")
        connection.exec_driver_sql("SET check_referential_table_dependencies = 1")
        try:
            connection.exec_driver_sql(f"CREATE TABLE {source} (n UInt8) ENGINE Memory")
            connection.exec_driver_sql(f"CREATE TABLE {target} (n UInt8, label String) ENGINE Memory")
            if lookup == "dictGet":
                connection.exec_driver_sql(f"CREATE TABLE {dictionary_source} (k UInt64, label String) ENGINE Memory")
                connection.exec_driver_sql(
                    f"CREATE DICTIONARY {lookup_table} (k UInt64, label String) PRIMARY KEY k "
                    f"SOURCE(CLICKHOUSE(TABLE '{dictionary_source}' DB '{test_db}')) LAYOUT(HASHED()) LIFETIME(0)"
                )
            else:
                connection.exec_driver_sql(create_join)
            initial = _context(connection, {name})
            _run_revision(connection, initial, produce_migrations(initial, _metadata(old)).upgrade_ops)
            original_select = connection.execute(statement, {"name": name}).scalar_one()
            edit = produce_migrations(context, _metadata(new))
            assert isinstance(edit.upgrade_ops.ops[0], ModifyClickHouseMaterializedViewQueryOp)
            assert isinstance(edit.upgrade_ops.ops[1], DropTableOp)
            _run_revision(connection, context, edit.upgrade_ops)
            assert connection.exec_driver_sql(f"EXISTS TABLE {lookup_table}").scalar_one() == 0
            if lookup == "joinGet":
                # Join engine reflection requires explicit CREATE SQL.
                _, create, _ = edit.downgrade_ops.ops
                assert isinstance(create, CreateTableOp) and create.table_name == lookup_table
                edit.downgrade_ops.ops[1] = ExecuteSQLOp(create_join)
            _run_revision(connection, context, edit.downgrade_ops)
            assert connection.exec_driver_sql(f"EXISTS TABLE {lookup_table}").scalar_one() == 1
            assert connection.execute(statement, {"name": name}).scalar_one() == original_select
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
            if lookup == "dictGet":
                connection.exec_driver_sql(f"DROP DICTIONARY IF EXISTS {lookup_table} SYNC")
            for table in (lookup_table, source, target, dictionary_source):
                connection.exec_driver_sql(f"DROP TABLE IF EXISTS {table} SYNC")

    reflection_connection(check)


@pytest.mark.parametrize("reuse_kind", ["view", "materialized_view"])
def test_defer_unrelated_table_drops_but_free_reused_names_first(reflection_connection, ch_name, reuse_kind):
    name, reused, first, second = (ch_name(f"cc_defer_{kind}") for kind in ("view", "reused", "first", "second"))
    old = ClickHouseView(name, f"SELECT n FROM {reused}")
    new = replace(old, select="SELECT toUInt8(number) AS n FROM numbers(79)")
    reused_view = (
        ClickHouseView(reused, "SELECT 13 AS n")
        if reuse_kind == "view"
        else ClickHouseMaterializedView(reused, "SELECT 13 AS n", engine="Memory")
    )
    old_metadata = _metadata(old)
    for table in (reused, first, second):
        Table(table, old_metadata, Column("n", types.UInt8, primary_key=True), engines.MergeTree(order_by="n"))

    def check(connection):
        context = _context(connection, {name, reused, first, second, "n"})
        connection.exec_driver_sql("SET check_referential_table_dependencies = 1")
        try:
            _run_revision(connection, context, produce_migrations(context, old_metadata).upgrade_ops)
            edit = produce_migrations(context, _metadata(new, reused_view))
            edit_view, collision_drop, create_reused, drop_first, drop_second, guard = edit.upgrade_ops.ops
            assert isinstance(guard, _ReplayDatabaseCheck)
            assert edit_view.name == name
            assert isinstance(collision_drop, DropTableOp) and collision_drop.table_name == reused
            assert create_reused.name == reused
            assert {drop_first.table_name, drop_second.table_name} == {first, second}
            _run_revision(connection, context, edit.upgrade_ops)
            assert connection.exec_driver_sql(f"SELECT count() FROM {name}").scalar_one() == 79
            _run_revision(connection, context, edit.downgrade_ops)
            assert not compare_metadata(context, old_metadata)
        finally:
            connection.exec_driver_sql(f"DROP VIEW IF EXISTS {name} SYNC")
            for table in (reused, first, second):
                connection.exec_driver_sql(f"DROP TABLE IF EXISTS {table} SYNC")

    reflection_connection(check)


@pytest.mark.parametrize("filter_kind", ["name", "object"])
def test_database_allowlist_prevents_view_changes_in_excluded_database(reflection_connection, test_db, filter_kind):
    outside = f"cc_outside_{uuid4().hex}"
    included = f"cc_included_{uuid4().hex}_mv"
    names = {"unmanaged", "declared", included}
    schemas = frozenset({test_db})
    scoped = make_include_name(include_schemas=schemas, default_schema=test_db)
    select = "SELECT 13 AS n"
    metadata = MetaData()
    register_entities(metadata, [ClickHouseView("declared", select, schema=outside), ClickHouseView(included, select)])

    def check(connection):
        connection.exec_driver_sql(f"CREATE DATABASE {outside}")
        try:
            connection.exec_driver_sql(f"CREATE VIEW {outside}.unmanaged AS {select}")
            context = MigrationContext.configure(
                connection,
                opts={
                    "include_schemas": filter_kind == "name",
                    "include_name": lambda name, kind, parents: (
                        (kind == "schema" or name in names) and (filter_kind == "object" or scoped(name, kind, parents))
                    ),
                    "include_object": make_include_object(include_schemas=schemas) if filter_kind == "object" else include_object,
                    DROP_UNDECLARED_VIEWS_OPT: True,
                },
            )
            migration = produce_migrations(context, metadata)
            (create,) = migration.upgrade_ops.ops
            assert isinstance(create, CreateClickHouseViewOp)
            assert create.name == included
        finally:
            connection.exec_driver_sql(f"DROP DATABASE {outside} SYNC")

    reflection_connection(check)


@pytest.fixture
def database_entities(reflection_connection, test_db):
    databases = tuple(f"{test_db}_entities_{uuid4().hex}" for _ in range(2))
    try:
        yield databases
    finally:

        def cleanup(connection):
            for name in databases:
                connection.exec_driver_sql(f"DROP DATABASE IF EXISTS {quote_identifier(name)} SYNC")

        reflection_connection(cleanup)


def test_database_entity_round_trip(reflection_connection, database_entities, test_db):
    first, second = database_entities
    comment = "team's \\ path and 100%% :value"
    view = ClickHouseView(
        "managed_view", f"SELECT id, '{test_db}' AS migration_database FROM {quote_identifier(first)}.source", schema=first
    )
    mv = ClickHouseMaterializedView("owned_mv", f"SELECT id FROM {quote_identifier(first)}.source", schema=first, engine="Memory")
    metadata = _metadata(ClickHouseDatabase(first, comment=comment), ClickHouseDatabase(second, engine="Memory"), view, mv)
    Table("source", metadata, Column("id", types.UInt64), engines.MergeTree(order_by="id"), schema=first)
    Dictionary(
        "managed_dict",
        metadata,
        Column("id", types.UInt64),
        Column("value", types.String),
        schema=first,
        source="CLICKHOUSE(QUERY 'SELECT toUInt64(dummy) AS id, toString(dummy) AS value FROM system.one')",
        layout="FLAT",
        lifetime="0",
        primary_key="id",
    )
    selected = frozenset(database_entities)

    def check(connection):
        context = MigrationContext.configure(
            connection,
            opts={
                "include_schemas": True,
                "include_name": make_include_name(selected, default_schema=test_db),
                "include_object": make_include_object(include_schemas=selected),
                DROP_UNDECLARED_DATABASES_OPT: True,
                DROP_UNDECLARED_VIEWS_OPT: True,
                DROP_UNDECLARED_MATERIALIZED_VIEWS_OPT: True,
            },
        )

        def stored():
            return dict(
                connection.execute(
                    text("SELECT name, comment FROM system.databases WHERE name IN (:first, :second)"),
                    {"first": first, "second": second},
                ).all()
            )

        revision = produce_migrations(context, metadata)
        assert [type(op) for op in revision.upgrade_ops.ops] == [
            CreateClickHouseDatabaseOp,
            CreateClickHouseDatabaseOp,
            CreateTableOp,
            CreateTableOp,
            CreateClickHouseMaterializedViewOp,
            CreateClickHouseViewOp,
        ]
        _run_revision(connection, context, revision.upgrade_ops)
        assert stored() == {first: comment, second: ""}
        assert compare_metadata(context, metadata) == []

        dropping = produce_migrations(context, _metadata())
        assert [type(op) for op in dropping.upgrade_ops.ops] == [
            DropClickHouseMaterializedViewOp,
            DropClickHouseViewOp,
            DropTableOp,
            DropTableOp,
            DropClickHouseDatabaseOp,
            DropClickHouseDatabaseOp,
            _ReplayDatabaseCheck,
        ]
        assert any(
            op.table_kw.get("clickhousedb_table_type") == "dictionary" for op in dropping.upgrade_ops.ops if isinstance(op, DropTableOp)
        )
        _run_revision(connection, context, dropping.upgrade_ops)
        assert stored() == {}
        assert isinstance(dropping.downgrade_ops.ops[0], _ReplayDatabaseCheck)
        _run_revision(connection, context, dropping.downgrade_ops)
        assert stored() == {first: comment, second: ""}
        assert compare_metadata(context, metadata) == []
        _run_revision(connection, context, revision.downgrade_ops)
        assert stored() == {}

    reflection_connection(check)


def test_database_entity_comment_and_leftovers(reflection_connection, database_entities, test_db):
    first, second = database_entities
    quoted = quote_identifier(first)

    def check(connection):
        connection.exec_driver_sql(f"CREATE DATABASE {quoted} ENGINE = Memory COMMENT 'previous'")
        connection.exec_driver_sql(f"CREATE TABLE {quoted}.kept (id UInt64) ENGINE Memory")
        connection.exec_driver_sql(f"CREATE VIEW {quoted}.unmanaged AS SELECT toUInt64(13) AS id")
        connection.exec_driver_sql(f"CREATE DATABASE {quote_identifier(second)}")
        selected = frozenset((*database_entities, test_db, "system", "information_schema", "INFORMATION_SCHEMA"))
        opts = {
            "include_name": lambda name, type_, parents: type_ == "schema" and name in selected,
            "include_object": make_include_object(include_schemas=selected),
        }
        metadata = _metadata(ClickHouseDatabase(first), ClickHouseDatabase(test_db, "invalid"), ClickHouseDatabase("system", "invalid"))
        context = MigrationContext.configure(connection, opts=opts)
        revision = produce_migrations(context, metadata)
        assert [op.to_diff_tuple() for op in revision.upgrade_ops.ops] == [("modify_clickhouse_database_comment", first, "previous", None)]
        _run_revision(connection, context, revision.upgrade_ops)
        assert compare_metadata(context, metadata) == []
        _run_revision(connection, context, revision.downgrade_ops)
        assert compare_metadata(context, metadata) == [("modify_clickhouse_database_comment", first, "previous", None)]
        with pytest.raises(EntityComparisonError, match="declared engine 'Atomic' differs from stored engine 'Memory'"):
            produce_migrations(context, _metadata(ClickHouseDatabase(first, "Atomic")))

        drop_context = MigrationContext.configure(connection, opts={**opts, DROP_UNDECLARED_DATABASES_OPT: True})
        with pytest.raises(EntityComparisonError, match="objects remain in this revision") as raised:
            produce_migrations(drop_context, _metadata())
        assert raised.value.reason == f"objects remain in this revision: {quoted}.`kept`, {quoted}.`unmanaged`"
        revision = produce_migrations(drop_context, metadata)
        assert [op.to_diff_tuple() for op in revision.upgrade_ops.ops][-1] == ("drop_clickhouse_database", second)

    reflection_connection(check)
