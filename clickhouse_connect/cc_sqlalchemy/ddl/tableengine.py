import logging
import threading
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from sqlalchemy import Column
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.exc import ArgumentError, SQLAlchemyError
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ClauseElement, ColumnElement, TextClause
from sqlalchemy.sql.schema import SchemaItem

from clickhouse_connect.cc_sqlalchemy._schema import validate_setting_name
from clickhouse_connect.cc_sqlalchemy.sql.sqlparse import _ASCII_UPPER, split_top_level, walk_sql
from clickhouse_connect.driver.binding import _decode_ch_string_literal, _format_identifier, format_str, quote_identifier
from clickhouse_connect.driver.common import unescape_identifier
from clickhouse_connect.driver.parser import parse_callable

logger = logging.getLogger(__name__)

engine_map: dict[str, type["TableEngine"]] = {}
if TYPE_CHECKING:
    EngineExpr = str | TextClause | ColumnElement[Any] | InstrumentedAttribute[Any]
    _SummingColumn = str | Column[Any] | InstrumentedAttribute[Any]
else:
    EngineExpr = str | TextClause | ColumnElement | InstrumentedAttribute
    _SummingColumn = str | Column | InstrumentedAttribute
EngineParam = EngineExpr | Sequence[EngineExpr] | None
_SummingColumns = _SummingColumn | Sequence[_SummingColumn]
ENGINE_CLAUSES = ("ORDER BY", "PARTITION BY", "PRIMARY KEY", "SAMPLE BY", "TTL", "SETTINGS")

_engine_render_dialect: DefaultDialect | None = None
_engine_render_lock = threading.Lock()


def _get_engine_render_dialect() -> DefaultDialect:
    global _engine_render_dialect
    with _engine_render_lock:
        if _engine_render_dialect is None:
            from clickhouse_connect.cc_sqlalchemy.dialect import ClickHouseDialect  # local import avoids cycle

            _engine_render_dialect = ClickHouseDialect()
        return _engine_render_dialect


def _compile_engine_clause(value: ColumnElement) -> str:
    dialect = _get_engine_render_dialect()
    from clickhouse_connect.cc_sqlalchemy.sql.compiler import EngineExprCompiler  # local import avoids cycle

    compiler = EngineExprCompiler(dialect, None)
    return compiler.process(value, include_table=False, literal_binds=True)


def _coerce_clause_element(value: Any) -> Any:
    """Resolve ORM-mapped attributes and other column-like objects to their clause element."""
    if not isinstance(value, ClauseElement) and hasattr(value, "__clause_element__"):
        return value.__clause_element__()
    return value


def _render_engine_expr(value: EngineExpr) -> str:
    value = _coerce_clause_element(value)
    if isinstance(value, str):
        return value
    if isinstance(value, TextClause):
        return value.text
    if isinstance(value, Column):
        return quote_identifier(value.name)
    if isinstance(value, ColumnElement):
        return _compile_engine_clause(value)
    raise ArgumentError(None, f"Engine clause expression must be a column or scalar expression, got {type(value).__name__}")


def _render_setting_value(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    return format_str(str(value))


def _render_summing_column(value: _SummingColumn) -> str:
    value = _coerce_clause_element(value)
    if isinstance(value, Column):
        if not value.name:
            raise ArgumentError("Summing columns must be named columns")
        value = value.name
    if isinstance(value, str):
        return _format_identifier(value)
    raise ArgumentError(f"Summing columns must be column names or mapped columns, got {type(value).__name__}")


def _render_summing_columns(value: _SummingColumns | None) -> str | None:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, Sequence):
        if not value:
            raise ArgumentError("Summing columns must not be empty")
        return f"({', '.join(_render_summing_column(column) for column in value)})"
    return _render_summing_column(value)


def tuple_expr(expr_name: str, value: EngineParam) -> str:
    """
    Create a table parameter with a tuple or list correctly formatted
    :param expr_name: parameter
    :param value: string or tuple of strings to format
    :return: formatted parameter string
    """
    if value is None:
        return ""
    v = f"{expr_name.strip()}"
    if isinstance(value, (tuple, list)):
        return f" {v} ({','.join(_render_engine_expr(item) for item in value)})"
    return f"{v} {_render_engine_expr(value)}"  # type: ignore[arg-type]


def repr_engine_value(value: Any) -> str:
    value = _coerce_clause_element(value)
    if isinstance(value, str):
        return repr(value)
    if isinstance(value, TextClause):
        return f"sa.text({value.text!r})"
    if isinstance(value, Column):
        return repr(quote_identifier(value.name))
    if isinstance(value, tuple):
        items = ", ".join(repr_engine_value(item) for item in value)
        if len(value) == 1:
            items += ","
        return f"({items})"
    if isinstance(value, list):
        return f"[{', '.join(repr_engine_value(item) for item in value)}]"
    if isinstance(value, ColumnElement):
        return f"sa.text({_compile_engine_clause(value)!r})"
    return repr(value)


class TableEngine(SchemaItem):
    """
    SqlAlchemy Schema element to support ClickHouse table engines.  At the moment provides no real
    functionality other than the CREATE TABLE argument string
    """

    arg_names: Sequence[str] = ()
    quoted_args: set[str] = set()
    optional_args: set[str] = set()
    eng_params: Sequence[str] = ()

    def __init_subclass__(cls, **kwargs: Any) -> None:
        engine_map[cls.__name__] = cls

    def __init__(self, kwargs: dict[str, Any] | None = None, *, settings: dict[str, Any] | None = None) -> None:
        super().__init__()
        if kwargs is None:
            kwargs = {}
        if settings is not None:
            kwargs["settings"] = settings
        for key in kwargs.get("settings") or {}:
            validate_setting_name(key)
        self.name: str = self.__class__.__name__
        te_name = f"{self.name} Table Engine"
        self._orig_kwargs = kwargs.copy()
        engine_args = []
        for arg_name in self.arg_names:
            v = kwargs.pop(arg_name, None)
            if v is None:
                if arg_name in self.optional_args:
                    continue
                raise ValueError(f"Required engine parameter {arg_name} not provided for {te_name}")
            if arg_name in self.quoted_args:
                engine_args.append(format_str(str(v)))
            else:
                engine_args.append(v)
        if engine_args:
            self.arg_str = f"({', '.join(engine_args)})"
        params = []
        for param_name in self.eng_params:
            v = kwargs.pop(param_name, None)
            if v is not None:
                params.append(tuple_expr(param_name.upper().replace("_", " "), v))
        settings = kwargs.pop("settings", None)
        self.settings: dict[str, Any] = settings or {}

        self.full_engine: str = "Engine " + self.name
        if engine_args:
            self.full_engine += f"({', '.join(engine_args)})"
        if params:
            self.full_engine += " " + " ".join(params)
        if self.settings:
            settings_expr = ", ".join(f"{k} = {_render_setting_value(v)}" for k, v in self.settings.items())
            self.full_engine += f" SETTINGS {settings_expr}"

    def __repr__(self) -> str:
        """Produce Python code representation of the engine for Alembic autogeneration."""
        args = []
        for k, v in self._orig_kwargs.items():
            if k in {"self", "__class__"}:
                continue
            if v is None:
                continue
            args.append(f"{k}={repr_engine_value(v)}")
        return f"{self.name}({', '.join(args)})"

    def compile(self) -> str:
        return self.full_engine

    def check_primary_keys(self, primary_keys: Sequence[Any]) -> None:
        raise SQLAlchemyError(f"Table Engine {self.name} does not support primary keys")

    def _set_parent(self, parent, **_kwargs):
        parent.engine = self
        if dict(parent.kwargs).get("clickhouse_engine") is None and parent.kwargs.get("clickhousedb_engine") is None:
            parent.kwargs["clickhousedb_engine"] = self


class Memory(TableEngine):
    pass


class Log(TableEngine):
    pass


class StripeLog(TableEngine):
    pass


class TinyLog(TableEngine):
    pass


class Null(TableEngine):
    pass


class Set(TableEngine):
    pass


class Dictionary(TableEngine):
    arg_names = ["dictionary"]

    def __init__(self, dictionary: str | None = None):
        super().__init__(locals())


class Merge(TableEngine):
    arg_names = ["db_name, tables_regexp"]

    def __init__(self, db_name: str | None = None, tables_regexp: str | None = None):
        super().__init__(locals())


class File(TableEngine):
    arg_names = ["fmt"]

    def __init__(self, fmt: str | None = None):
        super().__init__(locals())


class Distributed(TableEngine):
    arg_names = ["cluster", "database", "table", "sharding_key", "policy_name"]
    optional_args = {"sharding_key", "policy_name"}

    def __init__(
        self,
        cluster: str | None = None,
        database: str | None = None,
        table=None,
        sharding_key: str | None = None,
        policy_name: str | None = None,
    ):
        super().__init__(locals())


class MergeTree(TableEngine):
    eng_params = ["order_by", "partition_by", "primary_key", "sample_by", "ttl"]

    def __init__(
        self,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class SharedMergeTree(MergeTree):
    pass


class SummingMergeTree(MergeTree):
    arg_names: Sequence[str] = ["columns"]
    optional_args: set[str] = set(arg_names)

    def __init__(
        self,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
        *,
        columns: _SummingColumns | None = None,
    ) -> None:
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        columns = _render_summing_columns(columns)
        # Bypasses MergeTree.__init__, which has no columns parameter.
        TableEngine.__init__(self, locals())


class AggregatingMergeTree(MergeTree):
    pass


class ReplacingMergeTree(TableEngine):
    arg_names = ["version", "is_deleted"]
    optional_args = set(arg_names)
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        ver: str | None = None,
        version: str | None = None,
        is_deleted: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        kwargs = {
            "version": version or ver,
            "is_deleted": is_deleted,
            "order_by": order_by,
            "primary_key": primary_key,
            "partition_by": partition_by,
            "sample_by": sample_by,
            "ttl": ttl,
            "settings": settings,
        }
        super().__init__(kwargs)


class CollapsingMergeTree(TableEngine):
    arg_names = ["sign"]
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        sign: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class VersionedCollapsingMergeTree(TableEngine):
    arg_names = ["sign", "version"]
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        sign: str | None = None,
        version: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class GraphiteMergeTree(TableEngine):
    arg_names = ["config_section"]
    quoted_args = set(arg_names)
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        config_section: str | None = None,
        version: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class ReplicatedMergeTree(TableEngine):
    arg_names = ["zk_path", "replica"]
    quoted_args = set(arg_names)
    optional_args = quoted_args
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class ReplicatedAggregatingMergeTree(ReplicatedMergeTree):
    pass


class ReplicatedSummingMergeTree(ReplicatedMergeTree):
    arg_names: list[str] = ["zk_path", "replica", "columns"]
    optional_args: set[str] = set(arg_names)

    def __init__(
        self,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
        *,
        columns: _SummingColumns | None = None,
    ) -> None:
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        columns = _render_summing_columns(columns)
        # Bypasses ReplicatedMergeTree.__init__, which has no columns parameter.
        TableEngine.__init__(self, locals())


class ReplicatedReplacingMergeTree(TableEngine):
    arg_names = ["zk_path", "replica", "ver"]
    quoted_args = {"zk_path", "replica"}
    optional_args = {"zk_path", "replica", "ver"}
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        ver: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class ReplicatedCollapsingMergeTree(TableEngine):
    arg_names = ["zk_path", "replica", "sign"]
    quoted_args = {"zk_path", "replica"}
    optional_args = {"zk_path", "replica"}
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        sign: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class ReplicatedVersionedCollapsingMergeTree(TableEngine):
    arg_names = ["zk_path", "replica", "sign", "version"]
    quoted_args = {"zk_path", "replica"}
    optional_args = {"zk_path", "replica"}
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        sign: str | None = None,
        version: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class ReplicatedGraphiteMergeTree(TableEngine):
    arg_names = ["zk_path", "replica", "config_section"]
    quoted_args = {"zk_path", "replica", "config_section"}
    optional_args = {"zk_path", "replica"}
    eng_params = MergeTree.eng_params

    def __init__(
        self,
        config_section: str | None = None,
        order_by: EngineParam = None,
        primary_key: EngineParam = None,
        partition_by: EngineParam = None,
        sample_by: EngineParam = None,
        zk_path: str | None = None,
        replica: str | None = None,
        ttl: EngineExpr | None = None,
        settings: dict[str, Any] | None = None,
    ):
        if order_by is None and primary_key is None:
            raise ArgumentError(None, "Either PRIMARY KEY or ORDER BY must be specified")
        super().__init__(locals())


class SharedReplacingMergeTree(ReplacingMergeTree):
    pass


class SharedAggregatingMergeTree(AggregatingMergeTree):
    pass


class SharedSummingMergeTree(SummingMergeTree):
    pass


class SharedVersionedCollapsingMergeTree(VersionedCollapsingMergeTree):
    pass


class SharedGraphiteMergeTree(GraphiteMergeTree):
    pass


def _strip_string_quotes(value: Any) -> Any:
    if isinstance(value, str) and len(value) > 1 and value[0] == value[-1] == "'":
        return value[1:-1]
    return value


def _parse_positional_engine_args(full_engine: str, engine_cls: type["TableEngine"]) -> dict[str, Any]:
    if not engine_cls.arg_names:
        return {}
    _, arg_values, _ = parse_callable(full_engine)
    params = {}
    for arg_name, arg_value in zip(engine_cls.arg_names, arg_values):
        if arg_value == "":
            continue
        value = _strip_string_quotes(arg_value)
        if arg_name in engine_cls.quoted_args and isinstance(arg_value, str) and value != arg_value:
            value = _decode_ch_string_literal(arg_value)
        params[arg_name] = value
    return params


def _find_clause_markers(sql: str) -> list[tuple[int, str]]:
    markers = []
    upper_sql = sql.translate(_ASCII_UPPER)
    for i, _char, depth in walk_sql(sql):
        if depth != 0 or (i > 0 and not sql[i - 1].isspace()):
            continue
        for clause in ENGINE_CLAUSES:
            end = i + len(clause)
            # Match whole keywords only, so a setting such as ttl_only_drop_parts is not a TTL clause.
            if upper_sql.startswith(clause, i) and (end == len(sql) or not (sql[end].isalnum() or sql[end] == "_")):
                markers.append((i, clause))
                break
    return markers


def _parse_settings_clause(raw_settings: str) -> dict[str, Any]:
    settings: dict[str, Any] = {}
    for pair in split_top_level(raw_settings):
        if "=" not in pair:
            continue
        key, value = pair.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == "'" and value[-1] == "'":
            settings[key] = _decode_ch_string_literal(value)
            continue
        try:
            settings[key] = int(value)
            continue
        except ValueError:
            pass
        try:
            settings[key] = float(value)
            continue
        except ValueError:
            settings[key] = value
    return settings


def _parse_keyword_engine_clauses(clause_sql: str) -> dict[str, Any]:
    params: dict[str, Any] = {}
    markers = _find_clause_markers(clause_sql)
    for index, (start, clause) in enumerate(markers):
        value_start = start + len(clause)
        value_end = markers[index + 1][0] if index + 1 < len(markers) else len(clause_sql)
        value = clause_sql[value_start:value_end].strip()
        if not value:
            continue
        if clause == "SETTINGS":
            settings = _parse_settings_clause(value)
            if settings:
                params["settings"] = settings
            continue
        params[clause.lower().replace(" ", "_")] = value
    return params


def _parse_engine_params(full_engine: str, engine_cls: type["TableEngine"]) -> dict[str, Any]:
    """Extract engine parameters from a full_engine expression for repr().

    Parses both positional constructor args (e.g. the ``version`` in
    ``ReplacingMergeTree(version)``) and keyword clauses (``ORDER BY``,
    ``PARTITION BY``, etc.) so that reflected engines round-trip through
    ``repr()`` correctly.
    """
    params = _parse_positional_engine_args(full_engine, engine_cls)
    _, _, clause_sql = parse_callable(full_engine)
    params.update(_parse_keyword_engine_clauses(clause_sql))
    return params


def build_engine(full_engine: str) -> TableEngine | None:
    """
    Factory function to create TableEngine class from ClickHouse full_engine expression.

    ClickHouse Cloud transparently rewrites user-facing engines (e.g. MergeTree)
    to Shared* variants (e.g. SharedMergeTree) with Cloud-internal positional
    args for replication paths. When reflecting, we map back to the base engine
    class and drop those args so that repr() produces valid user-level DDL.
    """
    if not full_engine:
        return None
    name, _, _ = parse_callable(full_engine)
    name = unescape_identifier(name)
    try:
        engine_cls = engine_map[name]
    except KeyError:
        if not name.startswith("System"):
            logger.warning("Engine %s not found", name)
        return None

    # Map Shared* back to the base engine and discard Cloud-internal positional args.
    # Cloud prepends replication path args (zk_path, replica) before the base engine's
    # own positional args, e.g. SharedReplacingMergeTree('/path', '{replica}', ver).
    base_name = name
    if name.startswith("Shared"):
        base_name = name[len("Shared") :]
        base_cls = engine_map.get(base_name)
        if base_cls is not None:
            engine_cls = base_cls
            _, all_args, clause_tail = parse_callable(full_engine)
            # Cloud prepends exactly 2 args (zk_path, replica) — skip them
            base_args = all_args[2:] if len(all_args) > 2 else ()
            args_str = f"({','.join(str(a) for a in base_args)})" if base_args else ""
            full_engine = base_name + args_str + (" " + clause_tail if clause_tail.strip() else "")

    engine = engine_cls.__new__(engine_cls)
    engine.name = base_name
    engine.full_engine = full_engine
    engine._orig_kwargs = _parse_engine_params(full_engine, engine_cls)
    engine.settings = dict(engine._orig_kwargs.get("settings") or {})
    return engine


__all__ = sorted(engine_map) + ["build_engine", "engine_map"]
