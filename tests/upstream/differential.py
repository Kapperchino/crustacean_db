import argparse
import difflib
import itertools
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import clusters
import differences
import run

STAGE = clusters.ROOT / "target" / "differential"
LOGS = STAGE / "logs"
HERE = Path(__file__).resolve().parent


def environment(side):
    bindings = STAGE / side / "bindings"
    return clusters.environment(
        bindings / "python/fdb", bindings, bindings / "python", bindings / "bindingtester"
    )


def record(side, path, case, arguments):
    test, version, seed = case
    name = f"{test}-{version}-{seed}-{side}"
    output = LOGS / f"{name}.pickle"
    command = [
        HERE / "record.py",
        output,
        "python3",
        "--cluster-file",
        path,
        "--test-name",
        test,
        "--num-ops",
        arguments.ops,
        "--seed",
        seed,
        "--api-version",
        version,
        "--timeout",
        arguments.timeout,
    ]
    with (LOGS / f"{name}.log").open("w") as log:
        code = subprocess.run(
            [sys.executable, "-u", *map(str, command)],
            env=environment(side),
            cwd=STAGE / side,
            stdout=log,
            stderr=subprocess.STDOUT,
        ).returncode
    return code, output


def probe(case, paths, arguments):
    started = time.monotonic()
    _, version, _ = case

    def run_side(side):
        output = LOGS / f"probe-{version}-{side}.log"
        with output.open("w") as log, output.with_suffix(".err").open("w") as errors:
            code = subprocess.run(
                [
                    sys.executable,
                    "-uXfaulthandler",
                    str(HERE / "probe.py"),
                    str(version),
                    str(paths[side]),
                    *arguments.probes,
                ],
                env=environment(side),
                cwd=STAGE / side,
                stdout=log,
                stderr=errors,
            ).returncode
        return code, output.read_text().splitlines()

    with ThreadPoolExecutor(max_workers=2) as pool:
        (official_code, official), (rust_code, rust) = pool.map(run_side, ("official", "rust"))
    changed = list(difflib.unified_diff(official, rust, "official", "rust", n=0, lineterm=""))
    (LOGS / f"probe-{version}.diff").write_text("\n".join(changed) + "\n")
    missing = [line[1:] for line in changed[2:] if line.startswith("-")]
    accepted = [line for line in missing if differences.reason(line)]
    stopped = sum("stopped at line" in line for line in [*official, *rust])
    incorrect = len(missing) - len(accepted) + abs(len(official) - len(rust)) + stopped
    crashed = f" exit codes {official_code}/{rust_code}" if official_code or rust_code else ""
    summary = f"compared={len(official)} incorrect={incorrect} accepted={len(accepted)}{crashed}"
    return case, summary, time.monotonic() - started


def compare(case, paths, arguments):
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(record, side, path, case, arguments) for side, path in paths.items()]
        codes, outputs = zip(*(job.result() for job in jobs))
    if any(codes):
        return case, f"tester exit codes {dict(zip(paths, codes))}", time.monotonic() - started
    log = LOGS / f"{'-'.join(map(str, case))}.diff"
    outcome = subprocess.run(
        [sys.executable, HERE / "compare.py", *outputs],
        env=environment("rust"),
        capture_output=True,
        text=True,
    )
    log.write_text(outcome.stdout + outcome.stderr)
    summary = re.search(r"SUMMARY (.*)", outcome.stdout)
    return case, summary.group(1) if summary else "comparison crashed", time.monotonic() - started


def work(cases, implementations, arguments):
    official, rust = (clusters.running(implementations[side]) for side in ("official", "rust"))
    with official as (official_path, _), rust as (rust_path, _):
        paths = {"official": official_path, "rust": rust_path}
        return [
            (probe if case[0] == "probe" else compare)(case, paths, arguments) for case in cases
        ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("official", type=Path)
    parser.add_argument("--client", type=Path)
    parser.add_argument("--tests", nargs="+", default=["probe", "api", "directory", "tuple"])
    parser.add_argument(
        "--versions", nargs="+", type=int, default=[23, 200, 300, 400, 500, 510, 520, 610, 630, 710, 730]
    )
    parser.add_argument("--probes", nargs="+", default=[])
    parser.add_argument("--seeds", nargs="+", type=int, default=[1])
    parser.add_argument("--ops", type=int, default=300)
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    arguments = parser.parse_args()
    implementations = {"official": clusters.Official(arguments.official), "rust": clusters.Rust(client=arguments.client)}
    for side, implementation in implementations.items():
        run.stage(arguments.source, implementation.library, STAGE / side)
    LOGS.mkdir(exist_ok=True)
    for stale in LOGS.iterdir():
        stale.unlink()
    cases = list(itertools.product(arguments.tests, arguments.versions, arguments.seeds))
    with ThreadPoolExecutor(max_workers=arguments.workers) as pool:
        shards = [cases[index :: arguments.workers] for index in range(arguments.workers)]
        results = [
            result
            for shard in pool.map(
                lambda shard: work(shard, implementations, arguments), filter(None, shards)
            )
            for result in shard
        ]
    failures = 0
    for (test, version, seed), outcome, seconds in sorted(results):
        same = "incorrect=0" in outcome and "exit" not in outcome
        failures += not same
        print(f"{'SAME' if same else 'DIFF'} {test:10} api={version} seed={seed} {seconds:5.1f}s {outcome}")
    print(f"{len(results) - failures} of {len(results)} cases match the official release")
    sys.exit(failures > 0)


if __name__ == "__main__":
    main()
