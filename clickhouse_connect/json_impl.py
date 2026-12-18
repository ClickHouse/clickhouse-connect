import json as py_json
import logging
from collections import OrderedDict
from math import isfinite
from typing import Any

from clickhouse_connect.driver import options


def _numpy_json_default(obj: Any) -> Any:
    np = options.np
    if np is not None:
        if isinstance(obj, np.integer) and obj.dtype.kind in "iu":
            return int(obj)
        if isinstance(obj, np.floating):
            val = float(obj)
            return val if isfinite(val) else None
        if isinstance(obj, np.bool_):
            return bool(obj)
        if isinstance(obj, np.ndarray) and obj.dtype.kind in "biufUO":
            return obj.tolist()
    pd = options.pd
    if pd is not None and obj is pd.NA:
        return None
    raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")


def _sanitize_non_finite(obj: Any, _seen: set[int] | None = None) -> Any:
    if isinstance(obj, float):
        return obj if isfinite(obj) else None
    if isinstance(obj, (dict, list, tuple)):
        obj_id = id(obj)
        if _seen is None:
            _seen = {obj_id}
        elif obj_id in _seen:
            raise ValueError("Circular reference detected")
        else:
            _seen.add(obj_id)
        try:
            if isinstance(obj, dict):
                return {k: _sanitize_non_finite(v, _seen) for k, v in obj.items()}
            return [_sanitize_non_finite(v, _seen) for v in obj]
        finally:
            _seen.remove(obj_id)
    np = options.np
    if np is not None:
        if isinstance(obj, np.floating):
            val = float(obj)
            return val if isfinite(val) else None
        if isinstance(obj, np.ndarray) and obj.dtype.kind in "biufUO":
            return _sanitize_non_finite(obj.tolist(), _seen)
    return obj


try:
    import orjson

    def _orjson_to_json(obj: Any) -> bytes:
        return orjson.dumps(obj, default=_numpy_json_default)
except ImportError:
    orjson = None
    _orjson_to_json = None

try:
    import ujson

    try:
        ujson.dumps(0.0, allow_nan=False)
        _ujson_has_allow_nan = True
    except TypeError:
        _ujson_has_allow_nan = False

    def _ujson_dumps(obj: Any) -> bytes:
        kwargs: dict[str, Any] = {"allow_nan": False} if _ujson_has_allow_nan else {}
        try:
            return ujson.dumps(obj, **kwargs).encode()
        except TypeError:
            return ujson.dumps(obj, **kwargs, default=_numpy_json_default).encode()

    def _ujson_to_json(obj: Any) -> bytes:
        if not _ujson_has_allow_nan:
            return _ujson_dumps(_sanitize_non_finite(obj))
        try:
            return _ujson_dumps(obj)
        except OverflowError as ex:
            if "double" not in str(ex).lower() and "float" not in str(ex).lower():
                raise
            return _ujson_dumps(_sanitize_non_finite(obj))
        except ValueError as ex:
            if "Out of range float" not in str(ex):
                raise
            return _ujson_dumps(_sanitize_non_finite(obj))
except ImportError:
    ujson = None
    _ujson_to_json = None


_json_encoder = py_json.JSONEncoder(separators=(",", ":"), allow_nan=False, default=_numpy_json_default)


def _pyjson_to_json(obj: Any) -> bytes:
    try:
        return _json_encoder.encode(obj).encode()
    except ValueError as ex:
        if "Out of range float" not in str(ex):
            raise
        return _json_encoder.encode(_sanitize_non_finite(obj)).encode()


logger = logging.getLogger(__name__)
_to_json = OrderedDict()
_to_json["orjson"] = _orjson_to_json if orjson else None
_to_json["ujson"] = _ujson_to_json if ujson else None
_to_json["python"] = _pyjson_to_json

any_to_json = _pyjson_to_json


def set_json_library(impl: str = None):
    global any_to_json
    if impl:
        func = _to_json.get(impl)
        if func:
            any_to_json = func
            return
        raise NotImplementedError(f"JSON library {impl} is not supported")
    for library, func in _to_json.items():
        if func:
            logger.debug("Using %s library for writing JSON byte strings", library)
            any_to_json = func
            break


set_json_library()
