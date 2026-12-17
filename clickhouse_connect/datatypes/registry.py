import logging
from contextvars import ContextVar
from functools import cache
from typing import Any

from clickhouse_connect.datatypes.base import ClickHouseType, TypeDef, _TypeArgs, type_map
from clickhouse_connect.driver.exceptions import InternalError
from clickhouse_connect.driver.parser import parse_callable, parse_columns, parse_enum

logger = logging.getLogger(__name__)
type_cache: dict[str, ClickHouseType] = {}
_building_server_type_name: ContextVar[str | None] = ContextVar("_building_server_type_name", default=None)
_WRAPPER_TYPE_ARGS = {
    "LowCardinality": _TypeArgs(1, 1, nested=(0,)),
    "Nullable": _TypeArgs(1, 1, nested=(0,)),
}


def _canonicalize_variant_name(type_name: str, ch_type: ClickHouseType) -> str:
    """Use the parsed name when a descendant Variant needs canonical ordering."""
    return ch_type.name if _contains_variant_name(type_name) else type_name


def _contains_variant_name(type_name: str) -> bool:
    if "Variant" not in type_name:
        return False
    quote: str | None = None
    pos = 0
    while pos < len(type_name):
        char = type_name[pos]
        if quote:
            if char == "\\":
                pos += 2
                continue
            if char == quote and pos + 1 < len(type_name) and type_name[pos + 1] == quote:
                pos += 2
                continue
            if char == quote:
                quote = None
            pos += 1
            continue
        if char in ('"', "'", "`"):
            quote = char
            pos += 1
            continue
        if char.isalpha():
            end = pos + 1
            while end < len(type_name) and (type_name[end].isalnum() or type_name[end] == "_"):
                end += 1
            next_pos = end
            while next_pos < len(type_name) and type_name[next_pos].isspace():
                next_pos += 1
            if type_name[pos:end] == "Variant" and next_pos < len(type_name) and type_name[next_pos] == "(":
                return True
            pos = end
            continue
        pos += 1
    return False


def _parse_error(name: str) -> InternalError:
    return InternalError(f"Can not parse ClickHouse data type: {name}")


def _unwrap_wrapper(base: str, wrapper: str, name: str) -> str | None:
    if base != wrapper and not base.startswith(f"{wrapper}("):
        return None
    parsed, args, rest = parse_callable(base)
    if parsed != wrapper:
        return None
    if rest or len(args) != 1 or not isinstance(args[0], str) or not args[0]:
        raise _parse_error(name)
    return args[0]


def parse_name(name: str) -> tuple[str, str, TypeDef]:
    """
    Converts a ClickHouse type name into the base class and the definition (TypeDef) needed for any
    additional instantiation
    :param name: ClickHouse type name as returned by clickhouse
    :return: The original base name (before arguments), the full name as passed in and the TypeDef object that
     captures any additional arguments
    """
    if not isinstance(name, str):
        raise _parse_error(name)
    try:
        return _parse_name(name)
    except InternalError:
        raise
    except (IndexError, ValueError, TypeError):
        raise _parse_error(name) from None


def _parse_name(name: str) -> tuple[str, str, TypeDef]:
    base = name
    wrappers = []
    keys: tuple[Any, ...] = ()
    values: tuple[Any, ...] = ()
    inner = _unwrap_wrapper(base, "LowCardinality", name)
    if inner is not None:
        wrappers.append("LowCardinality")
        base = inner
    inner = _unwrap_wrapper(base, "Nullable", name)
    if inner is not None:
        wrappers.append("Nullable")
        base = inner
    if base.startswith("Enum"):
        keys, values = parse_enum(base)
        base = base[: base.find("(")]
        if base == "Enum":
            if all(-128 <= value <= 127 for value in values):
                base = "Enum8"
            elif all(-32768 <= value <= 32767 for value in values):
                base = "Enum16"
            else:
                raise InternalError("Generic Enum values must fit in Enum16")
    elif base.startswith("Nested"):
        keys, values = parse_columns(base[6:], allow_equals=False)
        if not values:
            raise InternalError("Nested must contain at least one type")
        if len(keys) != len(values):
            raise _parse_error(name)
        base = "Nested"
    elif base.startswith("Tuple"):
        if base != "Tuple":
            keys, values = parse_columns(base[5:], allow_equals=False)
            if keys and len(keys) != len(values):
                raise _parse_error(name)
        base = "Tuple"
    elif base.startswith("Variant"):
        keys, values = parse_columns(base[7:], allow_equals=False)
        if not values:
            raise InternalError("Variant must contain at least one type")
        if keys:
            raise _parse_error(name)
        base = "Variant"
    elif base.startswith("Dynamic") and len(base) > 7 and base[7] == "(":
        keys, values = parse_columns(base[7:])
        base = "Dynamic"
    elif base[:4].lower() == "json" and (len(base) == 4 or base[4] == "("):
        if len(base) > 4:
            keys, values = parse_columns(base[4:], preserve_names=True)
        base = "JSON"
    elif base == "GEOMETRY":
        base = "Geometry"
    else:
        base, values, rest = parse_callable(base)
        if rest:
            raise _parse_error(name)
    return base, name, TypeDef(tuple(wrappers), keys, values)


def get_from_name(name: str) -> ClickHouseType:
    """
    Parse and cache a ClickHouse type name.
    :param name: ClickHouse type name
    """
    if "Variant" in name and _building_server_type_name.get() is not None:
        return _build_server_type(name)
    return _get_client_type(name)


def _get_client_type(name: str) -> ClickHouseType:
    ch_type = type_cache.get(name, None)
    if not ch_type:
        if "Variant" in name and _building_server_type_name.get() is not None:
            token = _building_server_type_name.set(None)
            try:
                ch_type = _build_type(name)
            finally:
                _building_server_type_name.reset(token)
        else:
            ch_type = _build_type(name)
        type_cache[name] = ch_type
    return ch_type


def _build_type(name: str) -> ClickHouseType:
    base, name, type_def = parse_name(name)
    try:
        type_cls = type_map[base]
    except KeyError:
        err_str = f"Unrecognized ClickHouse type base: {base} name: {name}"
        logger.error(err_str)
        raise InternalError(err_str) from None
    if not type_cls._type_args.has_valid_arity(len(type_def.values)):
        raise InternalError(f"Can not parse ClickHouse data type: {name}")
    return type_cls.build(type_def)


def _get_from_server_name(name: str) -> ClickHouseType:
    # The core binding calls this helper to preserve the printed Variant order.
    if "Variant" in name:
        return _build_server_type(name)
    return _get_client_type(name)


@cache
def _build_server_type(name: str) -> ClickHouseType:
    if not _contains_variant_name(name):
        return _get_client_type(name)
    # Constructors use the same origin when they parse their children.
    token = _building_server_type_name.set(name)
    try:
        ch_type = _build_type(name)
        ch_type._server_type_name = name
        return ch_type
    finally:
        _building_server_type_name.reset(token)
