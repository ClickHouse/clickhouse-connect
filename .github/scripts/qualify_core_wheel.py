"""Qualify a core wheel with the portable driver wheel outside the checkout."""

import argparse
import hashlib
import importlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import shutil
import subprocess
import sys
import sysconfig
import zipfile
from pathlib import Path
from uuid import uuid4


def check_install(profile: str, output: Path, allow_source_lz4: bool = False, unreleased_tcp: bool = False) -> None:
    # These imports must run inside the fresh qualification environment.
    import _ch_core
    from packaging.requirements import Requirement

    import clickhouse_connect
    from clickhouse_connect.driver import rustcodec

    modules = {"driver": clickhouse_connect, "core": _ch_core}
    for name, module in modules.items():
        assert Path(module.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), (name, module.__file__)
    core = importlib.metadata.distribution("clickhouse-connect-core")
    core_specs = [
        requirement
        for requirement in map(Requirement, importlib.metadata.requires("clickhouse-connect") or ())
        if requirement.name == "clickhouse-connect-core"
    ]
    assert core_specs, "clickhouse-connect declares no clickhouse-connect-core requirement"
    driver_extras = importlib.metadata.metadata("clickhouse-connect").get_all("Provides-Extra") or []
    tcp_capable = hasattr(_ch_core, "TCP_API_VERSION")
    leaf_materializer_api = getattr(_ch_core, "LEAF_MATERIALIZER_API_VERSION", 0)
    assert not unreleased_tcp or tcp_capable, "--unreleased-tcp requires a TCP-capable core wheel"
    if tcp_capable:
        assert _ch_core.TCP_API_VERSION == 1, _ch_core.TCP_API_VERSION
        assert isinstance(getattr(_ch_core, "TcpConnection", None), type), "TCP core has no TcpConnection class"
        assert leaf_materializer_api >= rustcodec.LEAF_MATERIALIZER_API_VERSION, "TCP core has no compatible leaf materializer"
    skipped_tcp = False
    for requirement in core_specs:
        marker = requirement.marker
        extras = {extra for extra in driver_extras if marker is not None and marker.evaluate({"extra": extra})}
        satisfied = requirement.specifier.contains(core.version, prereleases=True)
        if extras == {"tcp"}:
            # A TCP core keeps its pre-release version until release prep.
            if unreleased_tcp and tcp_capable and not satisfied:
                skipped_tcp = True
                print("unreleased TCP core, skipping:", requirement, core.version, flush=True)
                continue
            assert satisfied == tcp_capable, (str(requirement), core.version, tcp_capable)
        else:
            assert extras <= {"rust"}, (str(requirement), sorted(extras))
            assert satisfied, (str(requirement), core.version)
    assert not tcp_capable or "tcp" in driver_extras, "TCP core but clickhouse-connect has no tcp extra"
    wheel_tags = [line.split(":", 1)[1].strip() for line in (core.read_text("WHEEL") or "").splitlines() if line.startswith("Tag:")]
    assert rustcodec.resolve_native_codec("rust_strict") == "rust_strict"
    assert _ch_core.BINDING_API_VERSION >= rustcodec.REQUIRED_BINDING_API_VERSION
    assert _ch_core.COLUMN_BUFFER_API_VERSION >= rustcodec.REQUIRED_COLUMN_BUFFER_API_VERSION
    assert _ch_core.DEFAULT_TIMEZONE_API_VERSION >= rustcodec.DEFAULT_TIMEZONE_API_VERSION
    for name, expected in (
        ("numpy", profile != "bare"),
        ("pandas", profile in ("pandas", "arrow")),
        ("pyarrow", profile == "arrow"),
        ("nanoarrow", False),
    ):
        assert (importlib.util.find_spec(name) is not None) == expected, (profile, name, expected)
        if expected:
            module = importlib.import_module(name)
            assert Path(module.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()), (name, module.__file__)
    free_threaded = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if free_threaded:
        assert not sys._is_gil_enabled(), "Qualification must run with the GIL disabled"
        # PYTHON_GIL=0 hides a module that re-enables the GIL.
        env = {key: value for key, value in os.environ.items() if key != "PYTHON_GIL"}
        subprocess.run(
            [sys.executable, "-W", "error::RuntimeWarning", "-c", "import sys, _ch_core\nassert not sys._is_gil_enabled()"],
            check=True,
            env=env,
        )
    wire = _ch_core.encode_native_block(["value"], ["Int32"], [[13, 79]], 2, None)
    descriptor = _ch_core.ColBatch.decode_native(wire).column_buffers(0)[0]
    assert descriptor.length == 2 and descriptor.kind == "int32"
    assert memoryview(descriptor.values).readonly
    result = {
        "profile": profile,
        "python": sys.version,
        "platform": platform.platform(),
        "machine": platform.machine(),
        "byteorder": sys.byteorder,
        "free_threaded": free_threaded,
        "source_builds": ["lz4"] if allow_source_lz4 else [],
        "tcp_api": getattr(_ch_core, "TCP_API_VERSION", None),
        "skipped_requirements": ["tcp"] if skipped_tcp else [],
        "binding_api": _ch_core.BINDING_API_VERSION,
        "column_buffer_api": _ch_core.COLUMN_BUFFER_API_VERSION,
        "default_timezone_api": _ch_core.DEFAULT_TIMEZONE_API_VERSION,
        "leaf_materializer_api": leaf_materializer_api,
        "core_version": core.version,
        "core_wheel_tags": wheel_tags,
        "module_paths": {name: module.__file__ for name, module in modules.items()},
        "core_files": {
            module.__file__: hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
            for name, module in sys.modules.items()
            if name == "_ch_core" or name.startswith("_ch_core.")
        },
        "packages": {dist.metadata["Name"]: dist.version for dist in importlib.metadata.distributions()},
    }
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2), flush=True)


def check_provenance(record: Path, wheels: list[Path]) -> None:
    installed = json.loads(record.read_text(encoding="utf-8"))["core_files"]
    assert installed, "No installed core files recorded"
    sources = []
    for wheel in wheels:
        with zipfile.ZipFile(wheel) as archive:
            members = {hashlib.sha256(archive.read(name)).hexdigest() for name in archive.namelist()}
        if all(digest in members for digest in installed.values()):
            sources.append(wheel.name)
    assert len(sources) == 1, f"Installed core files {installed} match supplied wheels {sources}"
    print("installed core wheel:", sources[0], flush=True)


def check_live_tcp(host: str, port: int, tls_port: int | None, output: Path) -> None:
    import _ch_core
    import pytest

    from clickhouse_connect import get_client
    from clickhouse_connect.driver.exceptions import DatabaseError

    result = {"tcp_api": _ch_core.TCP_API_VERSION}
    with get_client(interface="tcp", host=host, port=port, send_receive_timeout=15) as client:
        assert client.protocol_version > 0
        result["protocol_version"] = client.protocol_version
        assert client.ping()
        assert client.query("SELECT 13").result_rows == [(13,)]
        with client.query_row_block_stream("SELECT number FROM numbers(79)", settings={"max_block_size": 13, "max_threads": 1}) as stream:
            blocks = list(stream)
        assert len(blocks) > 1
        assert [row for block in blocks for row in block] == [(n,) for n in range(79)]

        table = f"core_qualification_{uuid4().hex}"
        try:
            client.command(f"CREATE TABLE {table} (id UInt64) ENGINE = Memory")
            context = client.create_insert_context(table, column_names=["id"], data=[(13,), (79,)])
            context.block_row_count = 1
            assert client.insert(context=context).written_rows == 2
            assert client.query(f"SELECT id FROM {table} ORDER BY id").result_rows == [(13,), (79,)]
            context = client.create_insert_context(
                table,
                column_names=["id"],
                column_type_names=["String"],
                data=[("13",), ("invalid",)] + [("79",)] * 10_000,
            )
            context.block_row_count = 1
            with pytest.raises(DatabaseError) as error:
                client.insert(context=context)
            assert error.value.code == 6
            assert client.query("SELECT 79").result_rows == [(79,)]
        finally:
            check_failed = sys.exc_info()[0] is not None
            try:
                client.command(f"DROP TABLE IF EXISTS {table}")
            except Exception as error:
                if not check_failed:
                    raise
                print(f"Could not drop {table}: {error}", file=sys.stderr)
    with get_client(interface="tcp", host=host, port=port, compress="zstd", send_receive_timeout=15) as client:
        assert client.query("SELECT repeat('x', 65536)").result_rows == [("x" * 65536,)]
    if tls_port is not None:
        with get_client(
            interface="tcp",
            secure=True,
            host=host,
            port=tls_port,
            ca_cert=str(output.with_name("ca.crt")),
            server_host_name="server1.clickhouse.test",
            send_receive_timeout=15,
        ) as client:
            assert client.protocol_version > 0
            result["tls_protocol_version"] = client.protocol_version
            assert client.ping()
            assert client.query("SELECT 13").result_rows == [(13,)]
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2), flush=True)


def qualify(args: argparse.Namespace) -> None:
    repo = Path(__file__).resolve().parents[2]
    output = args.output.resolve()
    assert not output.is_relative_to(repo), "Qualification must run outside the checkout"
    output.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CLICKHOUSE_CONNECT_USE_C="0", TZ="UTC")
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        env["PYTHON_GIL"] = "0"

    def run(*command: str) -> None:
        print("+", " ".join(command), flush=True)
        subprocess.run(command, check=True, cwd=output, env=env)

    environment = output / "venv"
    run(args.uv, "venv", "--python", sys.executable, str(environment))
    python = str(environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python"))
    install = (args.uv, "pip", "install", "--python", python, "--only-binary=:all:")
    wheels = sorted(args.core_wheels.resolve().glob("*.whl"))
    assert wheels, "No core wheels supplied"
    driver = args.driver_wheel.resolve()
    assert driver.name.endswith("-py3-none-any.whl"), "Platform qualification uses the portable driver wheel"
    manifest = {wheel.name: hashlib.sha256(wheel.read_bytes()).hexdigest() for wheel in [driver, *wheels]}
    (output / "wheel-sha256.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    # uv can reuse cached contents for a same-version wheel installed by name.
    run(*install, "--no-cache", "--no-deps", "--no-index", "--find-links", str(args.core_wheels.resolve()), "clickhouse-connect-core")
    if args.allow_source_lz4:
        # lz4 has no musllinux, free-threaded, or CPython 3.15 wheels. Keep other installs binary-only.
        run(args.uv, "pip", "install", "--python", python, "--no-deps", "--no-binary=lz4", "lz4>=4.4.5")
    run(*install, str(driver), "pytest", "tzdata", "packaging")

    tests = output / "tests"
    tests.mkdir()
    shutil.copy2(repo / "tests/conftest.py", tests / "conftest.py")
    binding = tests / "binding"
    binding.mkdir()
    for name in ("helpers.py", "test_buffers.py", "test_array_buffers.py", "test_dictionary_buffers.py", "test_insert_concurrency.py"):
        shutil.copy2(repo / "rust/ch-core-py/tests" / name, binding / name)
    for name in ("test_rustnumpy.py", "test_rustnumpy_buffers.py"):
        shutil.copy2(repo / "tests/unit_tests/test_driver" / name, tests / name)
    checker = output / "qualify_core_wheel.py"
    shutil.copy2(__file__, checker)
    check_flags = [
        flag for flag, enabled in (("--allow-source-lz4", args.allow_source_lz4), ("--unreleased-tcp", args.unreleased_tcp)) if enabled
    ]
    tcp_capable = False
    for profile, packages in (("bare", ()), ("numpy", ("numpy",)), ("pandas", ("pandas>=2,<4",)), ("arrow", ("pyarrow",))):
        if profile == "arrow" and not args.arrow:
            break
        if packages:
            run(*install, *packages)
        record = output / f"{profile}.json"
        run(python, str(checker), "--check-installed", profile, "--output", str(record), *check_flags)
        if profile == "bare":
            check_provenance(record, wheels)
            tcp_capable = json.loads(record.read_text(encoding="utf-8"))["tcp_api"] is not None
            if args.live_tcp:
                assert tcp_capable, "--live-tcp requires a TCP-capable core wheel"
                flags = []
                if args.live_tls_port is not None:
                    shutil.copy2(repo / ".docker/clickhouse/single_node_tls/certificates/ca.crt", output / "ca.crt")
                    flags = ["--live-tls-port", str(args.live_tls_port)]
                run(
                    python,
                    str(checker),
                    "--check-live",
                    "--live-tcp",
                    args.live_tcp,
                    "--output",
                    str(output / "live-tcp.json"),
                    *flags,
                )
        else:
            run(python, "-m", "pytest", str(tests), "-q", f"--junitxml={output / (profile + '.xml')}")
    if tcp_capable:
        tcp_tests = [binding / name for name in ("test_tcp.py", "test_tcp_revision.py")]
        for test in tcp_tests:
            shutil.copy2(repo / "rust/ch-core-py/tests" / test.name, test)
        shutil.copytree(repo / "rust/ch-core-py/tests/fixtures/tcp", binding / "fixtures/tcp")
        run(python, "-m", "pytest", "-q", f"--junitxml={output / 'tcp.xml'}", *(str(test) for test in tcp_tests))


def tcp_port(value: str) -> int:
    try:
        port = int(value)
    except ValueError:
        port = 0
    if not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("port must be an integer from 1 to 65535")
    return port


def tcp_address(value: str) -> tuple[str, int]:
    host, separator, port = value.rpartition(":")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    elif ":" in host or "[" in host or "]" in host:
        raise argparse.ArgumentTypeError("expected HOST:PORT or [IPv6]:PORT")
    if not separator or not host:
        raise argparse.ArgumentTypeError("expected HOST:PORT")
    return host, tcp_port(port)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--core-wheels", type=Path)
    parser.add_argument("--driver-wheel", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--uv", default="uv")
    parser.add_argument("--arrow", action="store_true")
    parser.add_argument(
        "--allow-source-lz4",
        action="store_true",
        help="Build lz4 from source for musllinux, free-threaded, or CPython 3.15",
    )
    parser.add_argument(
        "--unreleased-tcp",
        action="store_true",
        help="Accept a TCP core whose version is below the tcp extra, for builds that are not published",
    )
    parser.add_argument("--check-installed", choices=("bare", "numpy", "pandas", "arrow"))
    parser.add_argument("--live-tcp", metavar="HOST:PORT", help="Test TCP against a running ClickHouse server")
    parser.add_argument("--live-tls-port", type=tcp_port, metavar="PORT", help="Also test TLS using the test server CA")
    parser.add_argument("--check-live", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if (args.live_tls_port is not None or args.check_live) and args.live_tcp is None:
        parser.error("--live-tcp is required")
    address = None
    if args.live_tcp is not None:
        try:
            address = tcp_address(args.live_tcp)
        except argparse.ArgumentTypeError as error:
            parser.error(f"--live-tcp: {error}")
    if args.check_installed:
        check_install(args.check_installed, args.output, args.allow_source_lz4, args.unreleased_tcp)
    elif args.check_live:
        assert address is not None
        check_live_tcp(*address, args.live_tls_port, args.output)
    else:
        if args.core_wheels is None or args.driver_wheel is None:
            parser.error("--core-wheels and --driver-wheel are required")
        qualify(args)


if __name__ == "__main__":
    main()
