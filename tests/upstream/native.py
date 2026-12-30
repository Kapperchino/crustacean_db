import hashlib
import os
import re
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import xml.etree.ElementTree as ElementTree
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from clusters import LIBRARY, ROOT

HERE = Path(__file__).resolve().parent
EXTERNAL = LIBRARY.replace("fdb_c", "fdb_c_external")
BUILD = ROOT / "target" / "upstream-native"
DOWNLOADS = {
    "doctest.h": (
        "https://raw.githubusercontent.com/doctest/doctest/v2.4.8/doctest/doctest.h",
        "0450933db6234878b98edc31f8b988d0d213300135889310419e2c453e3c7a51",
    ),
    "toml11-3.4.0.tar.gz": (
        "https://github.com/ToruNiina/toml11/archive/v3.4.0.tar.gz",
        "bc6d733efd9216af8c119d8ac64a805578c79cc82b813e4d1d880ca128bd154d",
    ),
    "asio-1-22-1.tar.gz": (
        "https://github.com/chriskohlhoff/asio/archive/refs/tags/asio-1-22-1.tar.gz",
        "30cb54a5de5e465d10ec0c2026d6b5917f5e89fffabdbabeb1475846fc9a2cf0",
    ),
}
PREFIXES = {
    "NetworkOption": ("FDBNetworkOption", "FDB_NET_OPTION"),
    "DatabaseOption": ("FDBDatabaseOption", "FDB_DB_OPTION"),
    "TransactionOption": ("FDBTransactionOption", "FDB_TR_OPTION"),
    "StreamingMode": ("FDBStreamingMode", "FDB_STREAMING_MODE"),
    "MutationType": ("FDBMutationType", "FDB_MUTATION_TYPE"),
    "ConflictRangeType": ("FDBConflictRangeType", "FDB_CONFLICT_RANGE_TYPE"),
    "ErrorPredicate": ("FDBErrorPredicate", "FDB_ERROR_PREDICATE"),
}
OPTION_NAMES = """#pragma once
#include <map>
#include <string>
struct FDBNetworkOptions {
	struct Info {
		std::string name;
	};
	static inline const std::map<int, Info> optionInfo = { %s };
};
"""
UNIT = "bindings/c/test/unit"
TUPLE = ["fdbclient/Tuple.cpp", "fdbclient/TupleVersionstamp.cpp"]
PROGRAMS = {
    "c90": ["bindings/c/test/fdb_c90_test.c"],
    "setup": [f"{UNIT}/setup_tests.cpp"],
    "unit": [f"{UNIT}/unit_tests.cpp", f"{UNIT}/fdb_api.cpp", *TUPLE],
    "unit-510": [f"{UNIT}/unit_tests_version_510.cpp"],
    "trace-suffix": [f"{UNIT}/trace_partial_file_suffix_test.cpp"],
    "disconnected": [f"{UNIT}/disconnected_timeout_tests.cpp", f"{UNIT}/fdb_api.cpp"],
    "memory": ["bindings/c/test/client_memory_test.cpp", f"{UNIT}/fdb_api.cpp"],
    "txn-size": ["bindings/c/test/txn_size_test.c"],
    "ryw-benchmark": ["bindings/c/test/ryw_benchmark.c"],
    "performance": ["bindings/c/test/performance_test.c"],
    "config-tester": ["bindings/c/test/client_config_tester.cpp", "contrib/fmt-8.1.1/src/*.cc"],
    "api-tester": ["bindings/c/test/apitester/*.cpp", "contrib/fmt-8.1.1/src/*.cc"],
}
WORKLOADS = "bindings/c/test/apitester/tests"


def download(name):
    target = BUILD / "downloads" / name
    address, digest = DOWNLOADS[name]
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(address, timeout=60) as response:
            content = response.read()
        if hashlib.sha256(content).hexdigest() != digest:
            raise RuntimeError(f"{address} does not have the expected SHA-256")
        target.write_bytes(content)
    return target


def unpack(name, member):
    archive = download(name)
    target = BUILD / "downloads" / name.removesuffix(".tar.gz")
    if not target.exists():
        with tarfile.open(archive) as contents:
            contents.extractall(target)
    return next(target.iterdir()) / member


def generate_headers(source, directory):
    directory.mkdir(parents=True, exist_ok=True)
    scopes = ElementTree.parse(source / "fdbclient/vexillographer/fdb.options").getroot()
    enums = [
        "typedef enum {\n%s\n} %s;\n"
        % (
            ",\n".join(
                f"    {prefix}_{option.get('name').upper()}={option.get('code')}"
                for option in scope.findall("Option")
                if option.get("hidden") != "true"
            ),
            name,
        )
        for scope in scopes.findall("Scope")
        for name, prefix in [PREFIXES[scope.get("name")]]
    ]
    versions = dict(re.findall(r'set\((\w+)\s+"(\d+)"\)', (source / "flow/ApiVersions.cmake").read_text()))
    template = (source / "bindings/c/foundationdb/fdb_c_apiversion.h.cmake").read_text()
    names = ", ".join(
        f'{{ {option.get("code")}, {{ "{option.get("name").upper()}" }} }}'
        for option in scopes.find("Scope[@name='NetworkOption']").findall("Option")
    )
    contents = {
        "FDBOptions.g.h": OPTION_NAMES % names,
        "fdb_c_options.g.h": "#pragma once\n\n" + "\n".join(enums),
        "fdb_c_apiversion.g.h": re.sub(r"@(\w+)@", lambda name: versions[name.group(1)], template),
    }
    for name, content in contents.items():
        path = directory / name
        if not path.exists() or path.read_text() != content:
            path.write_text(content)


def newest(paths):
    return max((path.stat().st_mtime for path in paths), default=0)


def compile_object(source, unit, flags, dependencies):
    target = BUILD / "objects" / unit.relative_to(source).with_suffix(unit.suffix + ".o")
    if not target.exists() or target.stat().st_mtime < max(dependencies, unit.stat().st_mtime):
        target.parent.mkdir(parents=True, exist_ok=True)
        compiler = ["clang", "-std=gnu99", "-U_FORTIFY_SOURCE", "-D_FORTIFY_SOURCE=0"] if unit.suffix == ".c" else ["clang++", "-std=c++20"]
        outcome = subprocess.run(
            [*compiler, "-O1", "-w", *flags, "-c", str(unit), "-o", str(target)],
            capture_output=True,
            text=True,
        )
        if outcome.returncode != 0:
            raise RuntimeError(f"{unit} did not compile\n{outcome.stderr[:6000]}")
    return target


def stage_library(library, name):
    directory = BUILD / "libraries" / name
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / LIBRARY
    replacement = target.with_suffix(".new")
    shutil.copy2(library, replacement)
    if sys.platform == "darwin":
        for command in [["install_name_tool", "-id", f"@rpath/{LIBRARY}"], ["codesign", "-f", "-s", "-"]]:
            subprocess.run([*command, str(replacement)], check=True, capture_output=True)
    shutil.copy2(replacement, directory / EXTERNAL)
    replacement.replace(target)
    return directory


def build(source, library_directory, programs):
    source = source.resolve()
    generated = BUILD / "generated"
    generate_headers(source, generated / "foundationdb")
    includes = [
        HERE / "include",
        generated,
        generated / "foundationdb",
        source / "bindings/c",
        source / "bindings/c/test",
        source / "fdbclient/include",
        source / "flow/include",
        source / "contrib/rapidjson",
        source / "contrib/fmt-8.1.1/include",
        source / "contrib/SimpleOpt/include",
        download("doctest.h").parent,
        unpack("toml11-3.4.0.tar.gz", "."),
        unpack("asio-1-22-1.tar.gz", "asio/include"),
    ]
    flags = [
        "-include",
        str(HERE / "include/compatibility.h"),
        *(f"-I{include}" for include in includes),
        "-DASIO_STANDALONE",
        "-DFMT_CONSTEVAL=",
    ]
    dependencies = newest([*(HERE / "include").rglob("*.h*"), *generated.rglob("*.h")])
    units = {
        name: [unit for pattern in PROGRAMS[name] for unit in sorted(source.glob(pattern))]
        for name in programs
    }
    everything = sorted({unit for group in units.values() for unit in group if unit.name != "fmt.cc"})
    with ThreadPoolExecutor(max_workers=max(1, (os.cpu_count() or 2) // 2)) as pool:
        jobs = {
            unit: pool.submit(compile_object, source, unit, flags, dependencies) for unit in everything
        }
        objects = {unit: job.result() for unit, job in jobs.items()}

        def link(name):
            target = BUILD / "bin" / name
            inputs = [objects[unit] for unit in units[name] if unit in objects]
            if not target.exists() or target.stat().st_mtime < newest(inputs):
                target.parent.mkdir(parents=True, exist_ok=True)
                command = ["clang++", *map(str, inputs), f"-L{library_directory}", "-lfdb_c", "-o", str(target)]
                outcome = subprocess.run(command, capture_output=True, text=True)
                if outcome.returncode != 0:
                    raise RuntimeError(f"{name} did not link\n{outcome.stderr[:6000]}")
            return name, target

        return dict(pool.map(link, units))
