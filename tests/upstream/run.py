import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ElementTree
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import certificates
import clusters
import native
import upgrade

STAGE = clusters.ROOT / "target" / "upstream"
PARAMETER_TYPES = {"String": "type('')", "Bytes": "type(b'')", "Int": "type(0)", None: "type(None)"}


@dataclass(frozen=True)
class Suite:
    command: tuple
    seeded: bool = False
    program: str = None
    connected: bool = True
    fault: str = None
    timeout: int = 0
    town: clusters.Town = clusters.PLAIN
    upgraded: bool = False


def tester(name, *arguments):
    script = "bindings/bindingtester/bindingtester.py"
    return Suite(
        (sys.executable, "-u", script, "python3", "--cluster-file", "{cluster}", "--test-name", name, *arguments),
        seeded=True,
    )


def program(name, *arguments, connected=True, town=clusters.PLAIN):
    return Suite(("{bin}/" + name, *arguments), program=name, connected=connected, town=town)


def benchmark(name, timeout=0):
    return Suite(("{bin}/" + name,), program=name, fault="Error in ", timeout=timeout)


SUITES = {
    "python-unit": Suite(
        (sys.executable, "-u", "bindings/python/tests/unit_tests.py", "--cluster-file", "{cluster}", "--verbose")
    ),
    "scripted": tester("scripted"),
    "api": tester("api", "--compare", "python3", "--num-ops", "{ops}"),
    "api-concurrent": tester("api", "--concurrency", "5", "--num-ops", "{ops}"),
    "directory": tester("directory", "--compare", "python3", "--num-ops", "{ops}"),
    "directory-hca": tester("directory_hca", "--concurrency", "5", "--num-ops", "100"),
    "tuple": tester("tuple", "--compare", "python3", "--num-ops", "{ops}"),
    "c-c90": program("c90"),
    "c-setup": program("setup"),
    "c-unit": program("unit", "{cluster}", "fdb"),
    "c-unit-external": program("unit", "{cluster}", "fdb", "{external}"),
    "c-unit-510": program("unit-510", "{cluster}", "fdb"),
    "c-trace-suffix": program("trace-suffix", "{cluster}"),
    "c-disconnected": program("disconnected", "{cluster}", connected=False),
    "c-disconnected-external": program("disconnected", "{cluster}", "{external}", connected=False),
    "c-memory": program("memory", "{cluster}"),
    "c-txn-size": benchmark("txn-size"),
    "c-ryw-benchmark": benchmark("ryw-benchmark"),
    "c-performance": benchmark("performance", timeout=600),
}

def workloads(source):
    return sorted(path.resolve() for path in (source / native.WORKLOADS).glob("*.toml"))


def town_of(workload):
    text = workload.read_text()
    return clusters.Town(
        sealed="tls_enabled = true" in text,
        granules="blob_granules_enabled = true" in text,
        encrypted="enable_encryption_at_rest = true" in text,
    )


def all_suites(source):
    api_tests = {
        f"api-tester:{workload.stem.removeprefix('CApi')}": program(
            "api-tester", "--cluster-file", "{cluster}", "--test-file", str(workload), "--tmp-dir", "{tmp}",
            "--log", "--log-dir", "{tmp}", "--external-client-library", "{external}", "--retain-client-lib-copies",
            town=town_of(workload),
        )
        for workload in workloads(source)
    }
    upgrades = {
        f"upgrade:{workload.stem}": Suite(
            (
                "{bin}/api-tester", "--cluster-file", "{cluster}", "--test-file", str(workload), "--tmp-dir", "{tmp}",
                "--log", "--log-dir", "{tmp}", "--disable-local-client", "--retain-client-lib-copies",
                "--transaction-retry-limit", "100",
            ),
            program="api-tester",
            town=clusters.Town(granules="Granule" in workload.stem),
            upgraded=True,
        )
        for workload in sorted((source / native.WORKLOADS / "upgrade").resolve().glob("*.toml"))
    }
    return {**SUITES, **api_tests, **upgrades}


def client_options(town, cluster):
    seal = certificates.CLIENT.flags("--tls-cert-file") if town.sealed else []
    granules = ["--blob-granule-local-file-path", f"{clusters.granule_folder(cluster)}/"] if town.granules else []
    return [str(part) for part in (*seal, *granules)]


def generate_options(source):
    scopes = ElementTree.parse(source / "fdbclient/vexillographer/fdb.options").getroot()
    lines = []
    for scope in scopes.findall("Scope"):
        lines.append(f"{scope.get('name')} = {{")
        for option in scope.findall("Option"):
            if option.get("hidden") != "true":
                kind = PARAMETER_TYPES[option.get("paramType")]
                lines.append(
                    f"    {option.get('name').lower()!r}: ({option.get('code')}, "
                    f"{option.get('description', '')!r}, {kind}, {option.get('paramDescription')!r}),"
                )
        lines.append("}")
    return "\n".join(lines) + "\n"


def stage(source, library, target=STAGE):
    shutil.rmtree(target, ignore_errors=True)
    for part in ["bindings/python", "bindings/bindingtester"]:
        shutil.copytree(source / part, target / part)
    package = target / "bindings/python/fdb"
    latest = re.search(
        r'FDB_AV_LATEST_BINDINGS_VERSION\s+"(\d+)"', (source / "flow/ApiVersions.cmake").read_text()
    ).group(1)
    (package / "fdboptions.py").write_text(generate_options(source))
    (package / "apiversion.py").write_text(f"LATEST_API_VERSION = {latest}\n")
    for pointer in package.glob("*.pth"):
        pointer.unlink()
    shutil.copy2(library, package / library.name)


def execute(suite, log, cluster, server, arguments, libraries):
    with tempfile.TemporaryDirectory(prefix="crustacean-client-") as directory:
        fill = {
            "cluster": cluster,
            "ops": arguments.ops,
            "bin": native.BUILD / "bin",
            "tmp": directory,
            "external": libraries / native.EXTERNAL,
        }
        command = [part.format(**fill) for part in suite.command]
        command += client_options(suite.town, cluster)
        options = {"--seed": arguments.seed, "--api-version": arguments.api_version} if suite.seeded else {}
        command += [str(part) for name, value in options.items() if value for part in (name, value)]
        path = None
        if suite.upgraded:
            older = arguments.older / clusters.LIBRARY if arguments.older else None
            steps = upgrade.from_older(arguments.official.resolve()) if older else upgrade.TO_THE_FUTURE
            path = upgrade.Path(Path(directory), arguments.other_clients or libraries / native.EXTERNAL, older, steps)
            command += path.options()
            command += ["--api-version", str(arguments.api_version)] if arguments.api_version else []
        with log.open("w") as output:
            client = subprocess.Popen(
                command,
                cwd=cluster.parent if suite.program else STAGE,
                env=clusters.environment(libraries, STAGE / "bindings/python"),
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            try:
                troubles = path.follow(server, client) if path else None
                if troubles:
                    os.killpg(client.pid, signal.SIGKILL)
                    client.wait()
                    return troubles
                code = client.wait(timeout=max(suite.timeout, arguments.timeout))
            except subprocess.TimeoutExpired:
                os.killpg(client.pid, signal.SIGKILL)
                client.wait()
                return "timeout"
        return "reported-errors" if code == 0 and suite.fault and suite.fault in log.read_text() else code


def run_suite(name, suite, attempt, arguments, implementation, libraries):
    log = STAGE / f"{name.replace(':', '-')}-{attempt}.log"
    if not suite.connected:
        with clusters.unavailable() as cluster:
            started = time.monotonic()
            code = execute(suite, log, cluster, None, arguments, libraries)
            return name, code, time.monotonic() - started, log
    with clusters.running(implementation, suite.town) as (cluster, server):
        started = time.monotonic()
        code = execute(suite, log, cluster, server, arguments, libraries)
        crashed = server.has_crashed()
        return name, "server-crashed" if crashed else code, time.monotonic() - started, log


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("suites", nargs="*")
    parser.add_argument("--official", type=Path)
    parser.add_argument("--client", type=Path)
    parser.add_argument("--other-clients", type=Path, help="library that the upgrade suites load for both versions")
    parser.add_argument("--older", type=Path, help="release that the upgrade suites start with, for example 7.2.9")
    parser.add_argument("--ops", type=int, default=500)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--api-version", type=int)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=100)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--profile", default="release", choices=["debug", "release"])
    arguments = parser.parse_args()
    available = all_suites(arguments.source)
    chosen = {
        name: suite
        for name, suite in available.items()
        if not arguments.suites or any(name.startswith(wanted) for wanted in arguments.suites)
    }
    implementation = (
        clusters.Official(arguments.older or arguments.official, arguments.client or arguments.official)
        if arguments.official
        else clusters.Rust(arguments.profile, arguments.client)
    )
    stage(arguments.source, implementation.library)
    library_name = "official" if arguments.official and not arguments.client else "own" if arguments.official else "rust"
    libraries = native.stage_library(implementation.library, library_name)
    programs = sorted({suite.program for suite in chosen.values() if suite.program})
    if any(suite.town.sealed for suite in chosen.values()):
        certificates.forged()
    native.build(arguments.source, libraries, programs)
    with ThreadPoolExecutor(max_workers=arguments.workers) as pool:
        runs = [
            pool.submit(run_suite, name, suite, attempt, arguments, implementation, libraries)
            for name, suite in chosen.items()
            for attempt in range(arguments.repeat)
        ]
        results = [run.result() for run in runs]
    for name, code, seconds, log in results:
        print(f"{'PASS' if code == 0 else 'FAIL'} {name:40} {seconds:6.1f}s exit={code} {log}")
    failures = sum(code != 0 for _, code, _, _ in results)
    print(f"{len(results) - failures} of {len(results)} runs passed")
    sys.exit(failures > 0)


if __name__ == "__main__":
    main()
