import argparse
import os
import shutil
import subprocess
from pathlib import Path

from tree import COMPONENTS, FIXES, apply

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
LIBRARY = ROOT / "target/release/libcrustacean_simulation.a"
VARIANTS = {
    "control": {"CRUSTACEAN_LIBRARY": "", "CRUSTACEAN_SHADOW": "OFF"},
    "shadow": {"CRUSTACEAN_LIBRARY": LIBRARY, "CRUSTACEAN_SHADOW": "ON"},
    "rust": {"CRUSTACEAN_LIBRARY": LIBRARY, "CRUSTACEAN_SHADOW": "OFF"},
}
PROGRAMS = {"fdbserver": "", "fdbbackup": "-backup", "fdbconvert": "-convert", "fdbdecode": "-decode", "fdbcli": "-cli"}
BUILDS = {"control": "build-control", "shadow": "build", "rust": "build-rust"}
OPTIONS = {
    "CMAKE_BUILD_TYPE": "Release",
    "CMAKE_C_COMPILER": "/usr/bin/clang",
    "CMAKE_CXX_COMPILER": "/usr/bin/clang++",
    "CMAKE_CXX_FLAGS": "-DFMT_CONSTEVAL= -D_LIBCPP_ENABLE_CXX17_REMOVED_UNARY_BINARY_FUNCTION",
    "CMAKE_EXE_LINKER_FLAGS": "-Wl,-no_fixup_chains",
    "CMAKE_SHARED_LINKER_FLAGS": "-Wl,-no_fixup_chains",
    "BUILD_JAVA_BINDING": "OFF",
    "BUILD_GO_BINDING": "OFF",
    "BUILD_RUBY_BINDING": "OFF",
    "BUILD_DOCUMENTATION": "OFF",
    "USE_CCACHE": "OFF",
    "USE_DTRACE": "OFF",
}


def patched(checkout, tree):
    if not tree.exists():
        shutil.copytree(checkout, tree, symlinks=True)
        apply(FIXES, tree)
        apply(COMPONENTS, tree)
    return tree


def compiled(name, tree, work, environment, jobs, extra):
    build = work / BUILDS[name]
    build.mkdir(exist_ok=True)
    settings = {**OPTIONS, **extra}
    flags = [f"-D{key}={value}" for key, value in settings.items()]
    log = work / f"{name}.txt"
    with log.open("w") as output:
        for command in (["cmake", "-G", "Ninja", *flags, str(tree)], ["ninja", "-k", "0", "-j", str(jobs), *PROGRAMS, "c_workloads"]):
            subprocess.run(command, cwd=build, env=environment, stdout=output, stderr=output, check=True)
    (work / "bin").mkdir(exist_ok=True)
    for program, suffix in PROGRAMS.items():
        binary = work / "bin" / f"{name}{suffix}"
        fresh = binary.with_suffix(".new")
        shutil.copy2(build / "bin" / program, fresh)
        fresh.replace(binary)
    shutil.copytree(build / "share", work / "share", dirs_exist_ok=True)
    print(f"{name}: {work / 'bin' / name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("checkout", type=Path)
    parser.add_argument("work", type=Path)
    parser.add_argument("--dotnet", type=Path, required=True)
    parser.add_argument("--openssl", default="/opt/homebrew/opt/openssl@3")
    parser.add_argument("--jobs", type=int, default=9)
    parser.add_argument("--variants", nargs="*", choices=VARIANTS, default=list(VARIANTS))
    options = parser.parse_args()
    work = options.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    tree = patched(options.checkout.resolve(), work / "source")
    environment = dict(
        os.environ,
        DOTNET_ROOT=str(options.dotnet.resolve()),
        PATH=f"{HERE / 'tools'}:{os.environ['PATH']}",
    )
    common = {"OPENSSL_ROOT_DIR": options.openssl, "CRUSTACEAN_INCLUDE": HERE / "include"}
    subprocess.run(["cargo", "build", "--release", "-p", "crustacean-simulation"], cwd=ROOT, check=True)
    for name in options.variants:
        compiled(name, tree, work, environment, options.jobs, {**common, **VARIANTS[name]})


if __name__ == "__main__":
    main()
