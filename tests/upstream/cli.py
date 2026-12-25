import argparse
import difflib
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import clusters

SESSIONS = [
    "writemode on; set a 1; set b 2; get a; getrange a c; getrangekeys a c 1; clear a; get a; clearrange a z",
    "begin; set a 1; get a; rollback; get a",
    "writemode on; begin; set a 1; get a; commit; get a; clear a",
    "tenant create one; tenant create one; tenant create two tenant_group=pair; tenant list; tenant get two",
    "usetenant one; writemode on; set a b; get a; getrange a z; defaulttenant; get a",
    "tenant delete one",
    "tenant rename one three; tenant list; usetenant three; writemode on; clear a",
    "defaulttenant; tenant delete three; tenant list; tenantgroup list; tenantgroup get pair",
    "configure tenant_mode=required_experimental",
    "configure tenant_mode=disabled",
    "configure single",
    "configure double",
    "configure proxies=4",
    "configure new single memory",
    "coordinators",
    "exclude",
    "include all",
    "setclass",
    "throttle list",
    "maintenance",
    "consistencycheck",
    "consistencycheck off; consistencycheck; consistencycheck on",
    "profile client get",
    "lock",
    "writemode on; set a 1",
    "getversion",
    "unlock 0123456789abcdef0123456789abcdef",
    "option on ACCESS_SYSTEM_KEYS; writemode on; clear \\xff/dbLocked; get a",
    "getlocation a",
    "quota get tag total_throughput",
    "versionepoch",
    "tssq list",
]
VOLATILE = [
    (r"127\.0\.0\.1:\d+", "ADDRESS"),
    (r"\b[0-9a-f]{32}\b", "ID"),
    (r"Committed \(\d+\)", "Committed (VERSION)"),
    (r"(?m)^\d{6,}$", "VERSION"),
    (r"(?m)^\w{10}$", "PASSPHRASE"),
]


def normalized(output):
    lines = "\n".join(line for line in output.splitlines() if not line.startswith("Using cluster file"))
    for pattern, name in VOLATILE:
        lines = re.sub(pattern, name, lines)
    return lines.splitlines()


def record(implementation, fdbcli, sessions):
    def run(cluster, session):
        outcome = subprocess.run(
            [fdbcli, "-C", cluster, "--timeout", "20", "--exec", session], capture_output=True, text=True
        )
        return [*normalized(outcome.stdout + outcome.stderr), f"exit {outcome.returncode}"]

    with clusters.running(implementation) as (cluster, _):
        return [run(cluster, session) for session in sessions]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("official", type=Path)
    parser.add_argument("sessions", nargs="*", default=SESSIONS)
    arguments = parser.parse_args()
    implementations = clusters.Official(arguments.official), clusters.Rust()
    fdbcli = implementations[0].binaries / "fdbcli"
    with ThreadPoolExecutor(max_workers=2) as pool:
        official, rust = pool.map(
            lambda implementation: record(implementation, fdbcli, arguments.sessions), implementations
        )
    different = 0
    for session, expected, actual in zip(arguments.sessions, official, rust):
        same = expected == actual
        different += not same
        print(f"{'SAME' if same else 'DIFF'} {session}")
        print("".join(f"    {line}\n" for line in difflib.unified_diff(expected, actual, "official", "rust", lineterm="")), end="")
    print(f"{len(official) - different} of {len(official)} sessions match the official server")
    sys.exit(different > 0)


if __name__ == "__main__":
    main()
