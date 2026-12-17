from sqlalchemy import Column, MetaData, Table, func
from sqlalchemy.dialects import registry

# Import sql module so the Select.final / Select.sample monkey-patches are installed.
import clickhouse_connect.cc_sqlalchemy.sql  # noqa: F401
from clickhouse_connect.cc_sqlalchemy import dialect_name, select
from clickhouse_connect.cc_sqlalchemy.datatypes.sqltypes import Float64, UInt32

dialect = registry.load(dialect_name)()
metadata = MetaData()

events = Table(
    "events",
    metadata,
    Column("id", UInt32),
    Column("score", Float64),
)


def compile_sql(stmt):
    return " ".join(str(stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True})).split())


def test_sample_does_not_leak_into_scalar_subquery_on_same_table():
    avg_score = select(func.avg(events.c.score)).scalar_subquery()
    sql = compile_sql(select(events.c.score).where(events.c.score > avg_score).sample(0.1))
    assert sql == (
        "SELECT `events`.`score` FROM `events` SAMPLE 0.1 WHERE `events`.`score` > (SELECT avg(`events`.`score`) AS `avg_1` FROM `events`)"
    )


def test_final_does_not_leak_into_scalar_subquery_on_same_table():
    avg_score = select(func.avg(events.c.score)).scalar_subquery()
    sql = compile_sql(select(events.c.score).where(events.c.score > avg_score).final())
    assert sql == (
        "SELECT `events`.`score` FROM `events` FINAL WHERE `events`.`score` > (SELECT avg(`events`.`score`) AS `avg_1` FROM `events`)"
    )


def test_final_does_not_leak_into_in_subquery_on_same_table():
    ids = select(events.c.id).where(events.c.score > 10)
    sql = compile_sql(select(events.c.score).where(events.c.id.in_(ids)).final())
    assert sql.count("FINAL") == 1
    assert sql.startswith("SELECT `events`.`score` FROM `events` FINAL WHERE")


def test_sample_does_not_leak_into_cte_on_same_table():
    top = select(events.c.id).where(events.c.score > 10).cte("top")
    sql = compile_sql(select(events.c.score).where(events.c.id.in_(select(top.c.id))).sample(0.5))
    assert sql.count("SAMPLE") == 1
    assert "FROM `events` SAMPLE 0.5 WHERE" in sql


def test_subquery_keeps_its_own_modifier():
    avg_score = select(func.avg(events.c.score)).sample(0.5).scalar_subquery()
    sql = compile_sql(select(events.c.score).where(events.c.score > avg_score).final())
    assert sql == (
        "SELECT `events`.`score` FROM `events` FINAL "
        "WHERE `events`.`score` > (SELECT avg(`events`.`score`) AS `avg_1` FROM `events` SAMPLE 0.5)"
    )
