import contextlib
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LIBRARY = f"libfdb_c.{'dylib' if sys.platform == 'darwin' else 'so'}"
LIBRARY_PATH = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def wait_until_listening(port):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.02)
    raise RuntimeError(f"server did not listen on port {port}")


class Official:
    def __init__(self, binaries):
        self.binaries = binaries.resolve()
        self.library = self.binaries / LIBRARY

    def server(self, address, cluster, directory):
        return [
            self.binaries / "fdbserver", "-p", address, "-C", cluster, "-d", directory, "-L", directory
        ]

    def configure(self, cluster):
        command = "configure new single memory tenant_mode=optional_experimental"
        subprocess.run(
            [self.binaries / "fdbcli", "-C", cluster, "--timeout", "30", "--exec", command],
            check=True,
            stdout=subprocess.DEVNULL,
        )


class Rust:
    def __init__(self, profile="release", client=None):
        self.binaries = ROOT / "target" / profile
        self.library = (client.resolve() if client else self.binaries) / LIBRARY
        flags = ["--release"] if profile == "release" else []
        subprocess.run(["cargo", "build", "--workspace", *flags], cwd=ROOT, check=True)

    def server(self, address, cluster, directory):
        return [self.binaries / "crustacean-db", "--listen", address, "--data", directory]

    def configure(self, cluster):
        pass


@contextlib.contextmanager
def running(implementation):
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="crustacean-") as directory:
        cluster = Path(directory) / "fdb.cluster"
        cluster.write_text(f"test:test@127.0.0.1:{port}\n")
        command = implementation.server(f"127.0.0.1:{port}", cluster, directory)
        with (Path(directory) / "server.log").open("w") as log:
            server = subprocess.Popen(list(map(str, command)), stdout=log, stderr=log)
        try:
            wait_until_listening(port)
            implementation.configure(cluster)
            yield cluster, server
        finally:
            server.kill()
            server.wait()


@contextlib.contextmanager
def unavailable():
    with tempfile.TemporaryDirectory(prefix="crustacean-") as directory:
        cluster = Path(directory) / "fdb.cluster"
        cluster.write_text(f"test:test@127.0.0.1:{free_port()}\n")
        yield cluster


def environment(library_directory, *python_paths):
    return {
        **os.environ,
        LIBRARY_PATH: str(library_directory),
        "PYTHONPATH": os.pathsep.join(map(str, python_paths)),
    }
