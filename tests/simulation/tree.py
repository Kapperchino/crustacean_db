import argparse
import filecmp
import shutil
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXES = HERE / "patches"
COMPONENTS = HERE / "components"
PORTED = ("fdbserver", "fdbclient", "fdbbackup", "fdbcli", "fdbrpc", "flow", "metacluster", "bindings/c")


def apply(folder, tree):
    for patch in sorted(folder.glob("*.patch")):
        subprocess.run(["patch", "-s", "-p1", "-i", str(patch)], cwd=tree, check=True)


def sources(tree):
    return {path.relative_to(tree) for part in PORTED for path in (tree / part).rglob("*") if path.is_file()}


def differing(before, after):
    names = sources(before) | sources(after)
    return sorted(
        name
        for name in names
        if name.suffix not in (".orig", ".rej")
        and not ((before / name).is_file() and (after / name).is_file() and filecmp.cmp(before / name, after / name, shallow=False))
    )


def difference(before, after, name):
    labels = ["--label", f"x/{name}", "--label", f"x/{name}"]
    done = subprocess.run(["diff", "-uN", *labels, str(before / name), str(after / name)], capture_output=True, text=True)
    return done.stdout


def fixed(checkout, scratch):
    tree = Path(scratch) / "tree"
    shutil.copytree(checkout, tree, symlinks=True)
    apply(FIXES, tree)
    return tree


def capture(checkout, tree):
    with tempfile.TemporaryDirectory() as scratch:
        base = fixed(checkout, scratch)
        patches = {}
        for name in differing(base, tree):
            patch = f"{name.name.split('.')[0]}.patch"
            patches[patch] = patches.get(patch, "") + difference(base, tree, name)
    COMPONENTS.mkdir(exist_ok=True)
    for stale in {path.name for path in COMPONENTS.glob("*.patch")} - set(patches):
        (COMPONENTS / stale).unlink()
    for name, text in patches.items():
        (COMPONENTS / name).write_text(text)
    print("captured", sorted(patches))


def refresh(checkout, tree):
    with tempfile.TemporaryDirectory() as scratch:
        wanted = fixed(checkout, scratch)
        apply(COMPONENTS, wanted)
        changed = differing(wanted, tree)
        for name in changed:
            if (wanted / name).exists():
                shutil.copy(wanted / name, tree / name)
            else:
                (tree / name).unlink()
    print("refreshed", [str(name) for name in changed])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["capture", "refresh"])
    parser.add_argument("checkout", type=Path)
    parser.add_argument("work", type=Path)
    options = parser.parse_args()
    action = {"capture": capture, "refresh": refresh}[options.action]
    action(options.checkout.resolve(), options.work.resolve() / "source")


if __name__ == "__main__":
    main()
