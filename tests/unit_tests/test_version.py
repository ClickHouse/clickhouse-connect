import importlib
import sys
import warnings

import pytest

import clickhouse_connect
from clickhouse_connect.common import version


def test_version_is_string():
    """Verify that clickhouse_connect.__version__ is a string."""
    assert isinstance(clickhouse_connect.__version__, str)


def test_version_matches_common_version():
    """Verify that __version__ and common.version() return the same value."""
    assert clickhouse_connect.__version__ == version()


def test_version_not_empty():
    """Verify that version is not empty."""
    assert len(clickhouse_connect.__version__) > 0


@pytest.mark.parametrize("py_version, expect_warning", [((3, 10, 0), True), ((3, 11, 0), False)])
def test_python_310_future_warning(monkeypatch, py_version, expect_warning):
    monkeypatch.setattr(sys, "version_info", py_version)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        importlib.reload(clickhouse_connect)
    monkeypatch.undo()
    importlib.reload(clickhouse_connect)
    hits = [w for w in caught if issubclass(w.category, FutureWarning) and "Python 3.10" in str(w.message)]
    assert bool(hits) == expect_warning
