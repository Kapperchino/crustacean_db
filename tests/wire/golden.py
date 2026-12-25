import argparse
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
GOLDEN = ROOT / "crates/wire/tests/golden.txt"
ENCODED = ROOT / "target/tmp/encoded.txt"
OBJECT = "fdbclient/CMakeFiles/fdbclient.dir/CommitProxyInterface.cpp.o"
PROGRAM = "bin/linktest/fdbclientlinktest"


def variables(ninja, target):
    block = ninja[ninja.index(f"build {target}:") :].split("\n\n", 1)[0]
    return dict(re.findall(r"^  (\w+) = (.*)$", block, re.MULTILINE))


def build(tree, output):
    ninja = (tree / "build.ninja").read_text()
    compiling, linking = variables(ninja, OBJECT), variables(ninja, PROGRAM)
    defines = [word for word in compiling["DEFINES"].split() if "COMPILATION_UNIT" not in word]
    subprocess.run(
        ["clang++", *defines, *compiling["INCLUDES"].split(), *compiling["FLAGS"].split()]
        + ["-O1", "-w", str(HERE / "golden.cpp"), "-o", str(output)]
        + linking["LINK_FLAGS"].split()
        + linking["LINK_LIBRARIES"].split(),
        cwd=tree,
        check=True,
    )
    return output


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["record", "verify"])
    parser.add_argument("--build", type=Path, required=True, help="CMake build directory of FoundationDB 7.3.63")
    options = parser.parse_args()
    output = ROOT / "target/wire/golden"
    output.parent.mkdir(parents=True, exist_ok=True)
    program = build(options.build.resolve(), output)
    if options.mode == "record":
        GOLDEN.write_bytes(subprocess.run([program], check=True, stdout=subprocess.PIPE).stdout)
    else:
        sys.exit(subprocess.run([program, ENCODED]).returncode)


if __name__ == "__main__":
    main()
