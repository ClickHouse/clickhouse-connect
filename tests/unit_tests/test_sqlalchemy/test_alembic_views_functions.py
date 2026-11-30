from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from alembic.autogenerate.api import render_python_code
from alembic.operations import Operations, ops
from alembic.runtime.migration import MigrationContext
from alembic.util import CommandError
from sqlalchemy.exc import NoResultFound, SQLAlchemyError

from clickhouse_connect.cc_sqlalchemy.alembic.operations import (
    ModifyClickHouseViewSQLSecurityOp,
    _CreateClickHouseFunctionOp,
    _CreateClickHouseMaterializedViewOp,
    _CreateClickHouseViewOp,
    _DropClickHouseFunctionOp,
    _DropClickHouseViewOp,
)
from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import UInt32
from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect
from clickhouse_connect.cc_sqlalchemy.inspector import get_clickhouse_function_definition, get_clickhouse_function_names


@pytest.mark.parametrize("kind", ["view", "function"])
@pytest.mark.parametrize("guard", [{}, {"if_not_exists": True}, {"or_replace": True}])
def test_create_offline_and_renderer_round_trip(kind, guard):
    buffer = StringIO()
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": buffer})
    cls = _CreateClickHouseViewOp if kind == "view" else _CreateClickHouseFunctionOp
    body = "SELECT 'user_1\\n100%%' AS label" if kind == "view" else "(value) -> concat(value, '100%%')"
    kwargs = {**guard, **({"schema": "db`quoted"} if kind == "view" else {})}
    operation = cls("quoted`name.100%%", body, **kwargs)
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=MigrationContext.configure(dialect=ClickHouseDialect()))
    assert f"op.create_clickhouse_{kind}(" in code
    # Execute rendered code through Alembic's proxy-shaped namespace.
    exec("\n".join(line[4:] for line in code.splitlines() if line.startswith("    ")), {"op": Operations(context)})
    prefix = "CREATE OR REPLACE" if guard.get("or_replace") else "CREATE"
    exists = " IF NOT EXISTS" if guard.get("if_not_exists") else ""
    name = "`db\\`quoted`.`quoted\\`name.100%%`" if kind == "view" else "`quoted\\`name.100%%`"
    assert buffer.getvalue().strip() == f"{prefix} {kind.upper()}{exists} {name} AS {body};"


@pytest.mark.parametrize("cls", [_CreateClickHouseViewOp, _CreateClickHouseFunctionOp])
def test_creation_validation_and_reverse_safety(cls):
    with pytest.raises(ValueError, match="mutually exclusive"):
        cls("managed", "body", if_not_exists=True, or_replace=True)
    for guard in ({"if_not_exists": True}, {"or_replace": True}):
        with pytest.raises(NotImplementedError, match="explicit downgrade"):
            cls("managed", "body", **guard).reverse()
    reverse = cls("managed", "body").reverse()
    assert isinstance(reverse, _DropClickHouseViewOp if cls is _CreateClickHouseViewOp else _DropClickHouseFunctionOp)
    assert reverse.name == "managed" and reverse.if_exists


@pytest.mark.parametrize("cls", [_DropClickHouseViewOp, _DropClickHouseFunctionOp])
@pytest.mark.parametrize("if_exists", [False, True])
def test_drop_sql_renderer_and_irreversibility(cls, if_exists):
    buffer = StringIO()
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": buffer})
    kwargs = {"schema": "warehouse"} if cls is _DropClickHouseViewOp else {}
    operation = cls("managed", if_exists=if_exists, **kwargs)
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=MigrationContext.configure(dialect=ClickHouseDialect()))
    exec("\n".join(line[4:] for line in code.splitlines() if line.startswith("    ")), {"op": Operations(context)})
    kind = "VIEW" if kwargs else "FUNCTION"
    name = "`warehouse`.`managed`" if kwargs else "`managed`"
    assert buffer.getvalue().strip() == f"DROP {kind}{' IF EXISTS' if if_exists else ''} {name};"
    with pytest.raises(NotImplementedError):
        operation.reverse()


@pytest.mark.parametrize(
    "operation",
    [
        _CreateClickHouseViewOp("v", "SELECT 13"),
        _CreateClickHouseFunctionOp("f", "x -> x + 13"),
        _DropClickHouseViewOp("v"),
        _DropClickHouseFunctionOp("f"),
    ],
)
def test_batch_rendering_refused(operation):
    with pytest.raises(CommandError, match="render_as_batch=False"):
        render_python_code(
            ops.UpgradeOps([ops.ModifyTableOps("table", [operation])]),
            render_as_batch=True,
            migration_context=MigrationContext.configure(dialect=ClickHouseDialect()),
        )


def test_function_catalog_bound_names_and_raw_definition():
    connection = Mock()
    connection.execute.return_value = [SimpleNamespace(name="user_1"), SimpleNamespace(name="user_2")]
    assert get_clickhouse_function_names(connection) == ["user_1", "user_2"]
    statement = connection.execute.call_args.args[0]
    assert "origin = 'SQLUserDefined'" in str(statement) and "ORDER BY name" in str(statement)
    definition = "CREATE FUNCTION user_1 AS x -> concat(x, '100%')\n"
    connection.execute.return_value = Mock(first=lambda: SimpleNamespace(create_query=definition))
    assert get_clickhouse_function_definition(connection, "name'quoted") == definition
    statement, parameters = connection.execute.call_args.args
    assert "origin = 'SQLUserDefined'" in str(statement)
    assert parameters == {"function_name": "name'quoted"}
    assert "name'quoted" not in str(statement)
    connection.execute.return_value.first = lambda: None
    with pytest.raises(NoResultFound, match="SQL function"):
        get_clickhouse_function_definition(connection, "missing")
    connection.execute.side_effect = SQLAlchemyError("catalog denied")
    with pytest.raises(SQLAlchemyError, match="catalog denied"):
        get_clickhouse_function_names(connection)


def test_parenthesized_view_name_preserves_schema():
    buffer = StringIO()
    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"as_sql": True, "output_buffer": buffer})
    migration = Operations(context)
    migration.create_clickhouse_view("(managed)", "SELECT 13", schema="warehouse")
    migration.drop_clickhouse_view("(managed)", schema="warehouse")
    assert buffer.getvalue().splitlines() == [
        "CREATE VIEW `warehouse`.`(managed)` AS SELECT 13;",
        "",
        "DROP VIEW `warehouse`.`(managed)`;",
        "",
    ]


@pytest.mark.parametrize(
    ("options", "clause"),
    [
        ({"sql_security": "invoker"}, "SQL SECURITY INVOKER"),
        ({"sql_security": "none"}, "SQL SECURITY NONE"),
        ({"definer": "Current_User"}, "DEFINER = CURRENT_USER"),
        (
            {"columns": [sa.Column("value`%%", UInt32, server_default=sa.text("13"), comment="id")]},
            "(`value\\`%%` UInt32 DEFAULT 13 COMMENT 'id')",
        ),
        (
            {
                "columns": [
                    sa.Column("remainder", UInt32, server_default=sa.literal(79) % 13),
                    sa.Column("bucket", UInt32, clickhousedb_alias=sa.column("remainder") % 13),
                ]
            },
            "(`remainder` UInt32 DEFAULT 79 % 13, `bucket` UInt32 ALIAS `remainder` % 13)",
        ),
        (
            {
                "columns": [sa.Column("id", UInt32), sa.Column("other", UInt32, nullable=True)],
                "definer": "user`1",
                "sql_security": "definer",
            },
            "(`id` UInt32, `other` Nullable(UInt32)) DEFINER = `user\\`1` SQL SECURITY DEFINER",
        ),
    ],
)
def test_view_options_revision_sql(options, clause):
    operation = _CreateClickHouseViewOp("v", "SELECT 13 AS id", **options)
    buffer = StringIO()
    dialect = ClickHouseDialect(paramstyle="pyformat")
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=MigrationContext.configure(dialect=dialect))
    migration = Operations(MigrationContext.configure(dialect=dialect, opts={"as_sql": True, "output_buffer": buffer}))
    exec(
        "\n".join(line[4:] for line in code.splitlines() if line.startswith("    ")),
        {"op": migration, "sa": sa, "UInt32": UInt32},
    )
    assert buffer.getvalue().strip() == f"CREATE VIEW `v` {clause} AS SELECT 13 AS id;"


@pytest.mark.parametrize(
    "operation",
    [
        _CreateClickHouseViewOp("v", "SELECT 1 AS id", columns=[sa.Column("id", UInt32), sa.Column("skip", UInt32)]),
        _CreateClickHouseMaterializedViewOp("mv", "t", "SELECT 1 AS id", columns=[sa.Column("id", UInt32), sa.Column("skip", UInt32)]),
    ],
)
def test_view_columns_render_item_omits_column(operation):
    def render_item(type_, obj, autogen_context):
        return None if type_ == "column" and obj.name == "skip" else False

    context = MigrationContext.configure(dialect=ClickHouseDialect(), opts={"render_item": render_item})
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=context, render_item=render_item)
    assert "columns=[sa.Column('id'" in code
    assert "skip" not in code


@pytest.mark.parametrize(
    ("options", "clause"),
    [
        ({"sql_security": "none"}, "SQL SECURITY NONE"),
        ({"definer": "CURRENT_USER"}, "DEFINER = CURRENT_USER"),
        ({"sql_security": "dEfInEr", "definer": "user`1"}, "DEFINER = `user\\`1` SQL SECURITY DEFINER"),
    ],
)
def test_modify_view_security_revision_and_reverse(options, clause):
    operation = ModifyClickHouseViewSQLSecurityOp("(v)", schema="db", existing_sql_security="invoker", **options)
    reverse = operation.reverse()
    assert (reverse.name, reverse.schema, reverse.sql_security, reverse.definer) == ("(v)", "db", "INVOKER", None)
    assert vars(reverse.reverse()) == vars(operation)
    buffer = StringIO()
    dialect = ClickHouseDialect()
    code = render_python_code(ops.UpgradeOps([operation]), migration_context=MigrationContext.configure(dialect=dialect))
    assert "existing_" not in code
    migration = Operations(MigrationContext.configure(dialect=dialect, opts={"as_sql": True, "output_buffer": buffer}))
    exec("\n".join(line[4:] for line in code.splitlines() if line.startswith("    ")), {"op": migration})
    assert buffer.getvalue().strip() == f"ALTER TABLE `db`.`(v)` MODIFY {clause};"


@pytest.mark.parametrize(
    ("kwargs", "error", "match"),
    [
        ({"sql_security": "unknown"}, ValueError, "sql_security must be"),
        ({"columns": []}, ValueError, "columns must contain at least one Column"),
        ({"columns": "value UInt32"}, TypeError, "columns must contain SQLAlchemy Column objects"),
    ],
)
def test_view_security_validation(kwargs, error, match):
    with pytest.raises(error, match=match):
        _CreateClickHouseViewOp("v", "SELECT 13", **kwargs)


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({}, "requires sql_security or definer"),
        ({"sql_security": "unknown"}, "sql_security must be"),
        ({"sql_security": "DEFINER", "existing_sql_security": "unknown"}, "sql_security must be"),
    ],
)
def test_modify_view_security_validation(kwargs, match):
    with pytest.raises(ValueError, match=match):
        ModifyClickHouseViewSQLSecurityOp("v", **kwargs)


@pytest.mark.parametrize(
    ("prior", "match"),
    [({}, "needs existing_sql_security"), ({"existing_sql_security": "DEFINER"}, "requires existing_definer")],
)
def test_modify_view_security_reverse_requires_prior_definition(prior, match):
    with pytest.raises(NotImplementedError, match=match):
        ModifyClickHouseViewSQLSecurityOp("v", "INVOKER", **prior).reverse()
