import os
import re

from setuptools import Extension, setup

SKIP_CYTHON_ENV = "CLICKHOUSE_CONNECT_SKIP_CYTHON"
REQUIRE_C_ENV = "CLICKHOUSE_CONNECT_REQUIRE_C"

skip_cython = os.environ.get(SKIP_CYTHON_ENV) == "1"
require_c = os.environ.get(REQUIRE_C_ENV) == "1"

if skip_cython and require_c:
    raise RuntimeError(
        f"{SKIP_CYTHON_ENV}=1 and {REQUIRE_C_ENV}=1 are mutually exclusive. "
        f"Set {SKIP_CYTHON_ENV}=1 for a pure Python build, or {REQUIRE_C_ENV}=1 to require the C extensions."
    )

c_modules: list[Extension] = []
pure_hint = "" if require_c else f" Set {SKIP_CYTHON_ENV}=1 to request a pure Python build explicitly."

if skip_cython:
    print(f"{SKIP_CYTHON_ENV} set, not building C extensions")
else:
    try:
        from Cython import __version__ as cython_version
        from Cython.Build import cythonize
    except ImportError as ex:
        raise RuntimeError(
            f"Cython is required to build the C extensions ({type(ex).__name__}: {ex}). Fix the build environment.{pure_hint}"
        ) from ex

    print(f"Using Cython {cython_version} to build cython modules")
    try:
        c_modules = cythonize(
            [
                Extension(
                    "clickhouse_connect.driverc.*",
                    ["clickhouse_connect/driverc/*.pyx"],
                    optional=not require_c,
                )
            ],
            language_level="3str",
        )
    except Exception as ex:
        raise RuntimeError(
            f"Preparing the Cython extensions failed ({type(ex).__name__}: {ex}). Fix the build environment.{pure_hint}"
        ) from ex

    # `cythonize()` regenerates the extension objects, so reassert the flag that decides whether a
    # compiler or linker failure is fatal (`CLICKHOUSE_CONNECT_REQUIRE_C=1`) or falls back to pure Python.
    for c_module in c_modules:
        c_module.optional = not require_c


def read_version() -> str:
    project_dir = os.path.abspath(os.path.dirname(__file__))
    dev_version_path = os.path.join(project_dir, ".dev_version")
    if os.path.isfile(dev_version_path):
        with open(dev_version_path, encoding="utf-8") as version_file:
            return version_file.readline()
    with open(os.path.join(project_dir, "clickhouse_connect", "_version.py"), encoding="utf-8") as version_file:
        file_version = version_file.read().strip()
    match = re.search(r"version\s*=\s*['\"](.+)['\"]", file_version)
    if match is None:
        raise ValueError(f"invalid version {file_version} in clickhouse_connect/_version.py")
    return match.group(1)


# The project metadata is in `pyproject.toml`. This file only adds what needs code: the version and the Cython extensions.
setup(version=read_version(), ext_modules=c_modules)
