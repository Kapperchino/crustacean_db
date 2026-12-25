import argparse
import concurrent.futures
import contextlib
import fcntl
import functools
import hashlib
import itertools
import json
import os
import re
import shutil
import subprocess
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

REGISTRATION = re.compile(r"add_fdb_test\(([^)]*)\)", re.S)
SEVERE = re.compile(r'Severity="40".*? Type="(\w+)"')
UNSEED = re.compile(r"^Unseed: (\d+)", re.M)
ELAPSED = re.compile(r"^Elapsed: ([\d.]+) simsec", re.M)
BOUNDS = re.compile(r"/(from|to)_([\d.]+)_until_([\d.]+)/")
UNTRACKED = "0"
DETECTION = 'Type="NegativeTestSuccess"'
UNSETTLED = {"DIVERGED", "PASS-CLOCK-DIFFERS"}
REPEATS = 3


@dataclass(frozen=True)
class Spec:
    files: tuple

    @property
    def name(self):
        return re.sub(r"(-\d)?\.(toml|txt)$", "", self.files[0])

    @property
    def group(self):
        return self.name.split("/")[0]

    def pairings(self, first, second, releases):
        bounds = BOUNDS.search(self.name)
        if not bounds:
            return [(first, second)]
        direction, oldest, newest = bounds.groups()
        eligible = [
            release
            for release in releases
            if ordinal(oldest) <= ordinal(release.name.split("-")[1]) < ordinal(newest)
        ]
        return [(release, second) if direction == "from" else (first, release) for release in eligible[-1:]]

    def accepts(self, codes, errors, detections):
        expected = {
            "negative": bool(errors) and detections > 0 and codes <= {0, 1},
        }
        return expected.get(self.group, codes == {0} and not errors)


@dataclass(frozen=True)
class Case:
    spec: Spec
    seed: int
    buggify: str


@dataclass(frozen=True)
class Result:
    passed: bool
    unseeds: tuple
    clocks: tuple
    detail: str

    @property
    def deterministic(self):
        return bool(self.unseeds) and UNTRACKED not in self.unseeds

    def matches(self, other):
        return (self.unseeds, self.clocks) == (other.unseeds, other.clocks)


UNCOMPARED = Result(True, (), (), "not needed")


def ordinal(version):
    return tuple(int(part) for part in version.split("."))


def registered(tests):
    listing = re.sub(r"#.*", "", (tests / "CMakeLists.txt").read_text())
    entries = [entry.split() for entry in REGISTRATION.findall(listing)]
    return [
        Spec(tuple(word for word in words if word.endswith((".toml", ".txt"))))
        for words in entries
        if "IGNORE" not in words and "UNIT" not in words
    ]


def severe(home):
    kinds, detections = Counter(), 0
    for trace in home.glob("trace*"):
        with trace.open(errors="replace") as lines:
            for line in lines:
                kinds.update(SEVERE.findall(line))
                detections += DETECTION in line
        trace.unlink()
    return kinds, detections


@contextlib.contextmanager
def slot():
    folder = os.environ.get("SIMULATION_SLOTS")
    if folder is None:
        yield
        return
    for path in itertools.cycle(sorted(Path(folder).glob("slot-*"))):
        with path.open("w") as claim:
            with contextlib.suppress(BlockingIOError):
                fcntl.flock(claim, fcntl.LOCK_EX | fcntl.LOCK_NB)
                yield
                return
        time.sleep(0.05)


def simulate(binaries, tests, case, home, limit):
    shutil.rmtree(home, ignore_errors=True)
    home.mkdir(parents=True)
    started = time.monotonic()
    codes, unseeds, clocks, errors, detections, tail = [], [], [], Counter(), 0, ""
    for index, (binary, file) in enumerate(zip(binaries, case.spec.files)):
        command = [str(binary), "-r", "simulation", "-f", str(tests / file), "-s", str(case.seed + index), "-b", case.buggify]
        log = home / f"output-{index}.txt"
        with log.open("w") as output:
            try:
                restart = ["--restarting"] if index else []
                with slot():
                    codes.append(subprocess.run(command + restart, cwd=home, stdout=output, stderr=output, timeout=limit).returncode)
            except subprocess.TimeoutExpired:
                codes.append("timeout")
        text = log.read_text(errors="replace")
        unseeds += UNSEED.findall(text)
        clocks += ELAPSED.findall(text)
        kinds, detected = severe(home)
        errors += kinds
        detections += detected
        tail = (text.strip().splitlines() or [""])[-1][:120]
    shutil.rmtree(home / "simfdb", ignore_errors=True)
    passed = case.spec.accepts(set(codes), errors, detections)
    detail = f"{time.monotonic() - started:.0f}s exit={codes} errors={dict(errors)}" + ("" if passed else f" {tail}")
    return Result(passed, tuple(unseeds), tuple(clocks), detail)


@functools.lru_cache(maxsize=None)
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def signature(binaries, tests, case):
    files = [*binaries, *(tests / file for file in case.spec.files)]
    parts = [*map(digest, files), str(case.seed), case.buggify]
    return hashlib.sha256(" ".join(parts).encode()).hexdigest()


def remember(entry, result):
    draft = entry.with_name(f"{entry.name}.{os.getpid()}.{threading.get_ident()}")
    draft.write_text(json.dumps(asdict(result)))
    draft.rename(entry)


def recall(entry):
    known = json.loads(entry.read_text())
    return Result(known["passed"], tuple(known["unseeds"]), tuple(known["clocks"]), f"recorded {known['detail']}")


def reference(ledger, binaries, tests, case, home, limit):
    entry = Path(ledger) / signature(binaries, tests, case)
    known = entry.exists()
    result = recall(entry) if known else simulate(binaries, tests, case, home, limit)
    if not known and result.passed:
        remember(entry, result)
    return result


def agreement(control, candidate):
    outcomes = {
        (True, True): "IDENTICAL",
        (True, False): "DIVERGED",
        (False, True): "PASS",
        (False, False): "PASS-CLOCK-DIFFERS",
    }
    return outcomes[control.deterministic, control is UNCOMPARED or control.matches(candidate)]


def verdict(control, candidate):
    outcomes = {
        (True, True): agreement(control, candidate),
        (True, False): "FAIL",
        (False, True): "PASS-CONTROL-FAILS",
        (False, False): "BOTH-FAIL",
    }
    return outcomes[control.passed, candidate.passed]


def settled(outcome, control, candidate, repeat):
    repeats = [repeat() for _ in range(REPEATS if outcome in UNSETTLED else 0)]
    outcomes = {
        (True, True): "MATCHES-ANOTHER-CONTROL",
        (True, False): "MATCHES-ANOTHER-CONTROL",
        (False, True): "CONTROL-VARIES",
        (False, False): outcome,
    }
    matched = any(other.matches(candidate) for other in repeats)
    return outcomes[matched, not all(other.matches(control) for other in repeats)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--candidate", default="shadow")
    parser.add_argument("--origin")
    parser.add_argument("--releases", type=Path)
    parser.add_argument("--groups", nargs="*", default=["fast"])
    parser.add_argument("--only", default="")
    parser.add_argument("--seeds", nargs="*", type=int, default=[1])
    parser.add_argument("--buggify", nargs="*", default=["off"])
    parser.add_argument("--control", choices=["always", "on-failure"], default="always")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--limit", type=int, default=300)
    options = parser.parse_args()
    work = options.work.resolve()
    tests = work / "source/tests"
    releases = sorted(options.releases.glob("fdbserver-*"), key=lambda path: ordinal(path.name.split("-")[1])) if options.releases else []
    sides = {
        "expected": (work / "bin/control", work / "bin/control"),
        "observed": (work / "bin" / (options.origin or options.candidate), work / "bin" / options.candidate),
    }
    selected = [spec for spec in registered(tests) if spec.group in options.groups and re.search(options.only, spec.name)]
    specs = [spec for spec in selected if spec.pairings(*sides["observed"], releases)]
    print("SKIPPED", sorted(spec.name for spec in selected if spec not in specs))
    cases = [Case(spec, seed, buggify) for spec in specs for seed in options.seeds for buggify in options.buggify]

    rooms = work / "runs" / options.candidate.ljust(10, "_")
    ledger = os.environ.get("SIMULATION_LEDGER")
    recorded = functools.partial(reference, ledger) if ledger else simulate

    def compare(case):
        label = f"{case.spec.name.replace('/', '_')}-{case.seed}-{case.buggify}"

        def side(name, runner):
            (binaries,) = case.spec.pairings(*sides[name], releases)
            return runner(binaries, tests, case, rooms / name / label, options.limit)

        candidate = side("observed", simulate)
        compared = options.control == "always" or not candidate.passed
        control = side("expected", recorded) if compared else UNCOMPARED
        outcome = settled(verdict(control, candidate), control, candidate, lambda: side("expected", simulate))
        print(f"{outcome:23} {label:50} control[{control.detail}] {options.candidate}[{candidate.detail}]", flush=True)
        return outcome

    with concurrent.futures.ThreadPoolExecutor(options.workers) as pool:
        tally = Counter(pool.map(compare, cases))
    print("TOTAL", len(cases), dict(tally))
    raise SystemExit(tally["FAIL"] + tally["DIVERGED"] > 0)


if __name__ == "__main__":
    main()
