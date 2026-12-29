import argparse
import re
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
TESTS = ROOT / "crates/wire/tests"
OUTPUT = ROOT / "target/wire"
ENCODED = ROOT / "target/tmp"
JOBS = 4


def variables(ninja, target):
    block = ninja[ninja.index(f"build {target}:") :].split("\n\n", 1)[0]
    return dict(re.findall(r"^  (\w+) = (.*)$", block, re.MULTILINE))


class Clients:
    sources = [HERE / "golden.cpp"]
    sample = "fdbclient/CMakeFiles/fdbclient.dir/CommitProxyInterface.cpp.o"
    program = "bin/linktest/fdbclientlinktest"
    objects = []
    encoded = "encoded.txt"

    @staticmethod
    def record(lines):
        (TESTS / "golden.txt").write_text("".join(lines))


class Servers:
    sources = sorted((HERE / "servers").glob("*.cpp"))
    sample = "fdbserver/CMakeFiles/fdbserver.dir/LogSystemConfig.cpp.o"
    program = "bin/fdbserver"
    objects = ["fdbserver/CMakeFiles/fdbserver.dir/LatencyBandConfig.cpp.o"]
    encoded = "servers/*.txt"

    @staticmethod
    def record(lines):
        areas = {}
        for line in lines:
            area, message = line.split("/", 1)
            areas.setdefault(area, []).append(message)
        folder = TESTS / "servers/recorded"
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)
        for area, messages in areas.items():
            (folder / f"{area}.txt").write_text("".join(messages))


SUITES = {"clients": Clients, "servers": Servers}


def compiled(tree, flags, source):
    target = OUTPUT / f"{source.parent.name}-{source.stem}.o"
    known = target.with_suffix(".d")
    inputs = re.split(r"\s+", known.read_text().split(":", 1)[1].replace("\\\n", " ")) if known.exists() else []
    fresh = target.exists() and all(
        Path(path).stat().st_mtime < target.stat().st_mtime for path in inputs if path.startswith(str(HERE))
    )
    if not (fresh and inputs):
        subprocess.run(
            ["clang++", *flags, "-O1", "-g0", "-w", "-MD", "-MF", str(known), "-c", str(source), "-o", str(target)],
            cwd=tree,
            check=True,
        )
    return target


def build(tree, suite, output):
    ninja = (tree / "build.ninja").read_text()
    compiling, linking = variables(ninja, suite.sample), variables(ninja, suite.program)
    defines = [word for word in compiling["DEFINES"].split() if "COMPILATION_UNIT" not in word]
    flags = [*defines, *compiling["INCLUDES"].split(), *compiling["FLAGS"].split()]
    libraries = [word for word in linking["LINK_LIBRARIES"].split() if "libcrustacean" not in word]
    with ThreadPoolExecutor(JOBS) as pool:
        objects = list(pool.map(lambda source: compiled(tree, flags, source), suite.sources))
    subprocess.run(
        ["clang++", *linking["FLAGS"].split(), *map(str, objects), *suite.objects, "-o", str(output)]
        + linking["LINK_FLAGS"].split()
        + libraries,
        cwd=tree,
        check=True,
    )
    return output


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["record", "verify"])
    parser.add_argument("--suite", choices=SUITES, required=True)
    parser.add_argument("--build", type=Path, required=True, help="CMake build directory of FoundationDB 7.3.63")
    options = parser.parse_args()
    suite = SUITES[options.suite]
    OUTPUT.mkdir(parents=True, exist_ok=True)
    program = build(options.build.resolve(), suite, OUTPUT / options.suite)
    if options.mode == "record":
        recorded = subprocess.run([program], check=True, stdout=subprocess.PIPE, text=True).stdout
        suite.record(recorded.splitlines(keepends=True))
    else:
        sys.exit(subprocess.run([program, *sorted(ENCODED.glob(suite.encoded))]).returncode)


if __name__ == "__main__":
    main()
