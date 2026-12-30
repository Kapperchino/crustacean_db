import contextlib
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import certificates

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


ON_A_FULL_DISK = ["--knob_min_available_space", "1000000", "--knob_min_available_space_ratio", "0.0001"]
SMALL_GRANULES = [
    "--knob_bg_snapshot_file_target_bytes", "200000", "--knob_bg_delta_file_target_bytes", "10000",
    "--knob_bg_delta_bytes_before_compact", "100000",
]
ENCRYPTED = ["--knob_kms_connector_type", "FDBPerfKmsConnector", "--knob_enable_configurable_encryption", "true"]


@dataclass(frozen=True)
class Town:
    sealed: bool = False
    granules: bool = False
    encrypted: bool = False

    def address(self, port):
        return f"127.0.0.1:{port}{':tls' if self.sealed else ''}"

    def classes(self):
        return ["unset", "blob_worker"] if self.granules else ["unset"]

    def settings(self):
        storage = "ssd-redwood-1 encryption_at_rest_mode=cluster_aware" if self.encrypted else "memory"
        granules = " blob_granules_enabled:=1" if self.granules else ""
        return f"single {storage} tenant_mode=optional_experimental{granules}"


PLAIN = Town()


def granule_folder(cluster):
    return cluster.parent / "fdbblob"


class Official:
    def __init__(self, binaries, client=None):
        self.binaries = binaries.resolve()
        self.library = (client.resolve() if client else self.binaries) / LIBRARY

    def server(self, address, cluster, directory, town, role):
        granules = ["--knob_bg_url", f"file://{granule_folder(cluster)}/", *SMALL_GRANULES] if town.granules else []
        return [
            self.binaries / "fdbserver", "-p", address, "-C", cluster, "-d", directory, "-L", cluster.parent,
            "-c", role, *ON_A_FULL_DISK, *granules, *(ENCRYPTED if town.encrypted else []),
            *(certificates.SERVER.flags() if town.sealed else []),
        ]

    def configure(self, cluster, town):
        seal = certificates.CLIENT.flags() if town.sealed else []
        command = f"configure new {town.settings()}"
        subprocess.run(
            [self.binaries / "fdbcli", "-C", cluster, "--timeout", "30", *seal, "--exec", command],
            check=True,
            stdout=subprocess.DEVNULL,
            env={name: value for name, value in os.environ.items() if not name.startswith("FDB_NETWORK_OPTION_")},
        )


class Rust:
    def __init__(self, profile="release", client=None):
        self.binaries = ROOT / "target" / profile
        self.library = (client.resolve() if client else self.binaries) / LIBRARY
        flags = ["--release"] if profile == "release" else []
        subprocess.run(["cargo", "build", "--workspace", *flags], cwd=ROOT, check=True)

    def server(self, address, cluster, directory, town, role):
        return [self.binaries / "crustacean-db", "--listen", address, "--data", directory]

    def configure(self, cluster, town):
        pass


class Supervised:
    def __init__(self, command, log):
        self.usual = command
        self.log = log
        self.codes = []
        self.run(None, [])

    def run(self, program, flags):
        self.command = [program or self.usual[0], *self.usual[1:], *flags]
        self.stopping = threading.Event()
        self.start()
        self.thread = threading.Thread(target=self.watch, daemon=True)
        self.thread.start()

    def start(self):
        self.process = subprocess.Popen(self.command, stdout=self.log, stderr=self.log)

    def watch(self):
        while not self.stopping.wait(0.2):
            code = self.process.poll()
            if code is not None:
                self.codes.append(code)
                self.start()

    def has_crashed(self):
        return any(code < 0 for code in self.codes)

    def stop(self):
        self.stopping.set()
        self.thread.join()
        self.process.kill()
        self.process.wait()


class Servers:
    def __init__(self, servers):
        self.servers = servers

    def has_crashed(self):
        return any(server.has_crashed() for server in self.servers)

    def stop(self):
        for server in self.servers:
            server.stop()

    def restart(self, program, flags):
        self.stop()
        for server in self.servers:
            server.run(program, flags)


@contextlib.contextmanager
def running(implementation, town=PLAIN):
    ports = [free_port() for _ in town.classes()]
    with tempfile.TemporaryDirectory(prefix="crustacean-") as directory:
        cluster = Path(directory).resolve() / "fdb.cluster"
        cluster.write_text(f"test:test@{town.address(ports[0])}\n")
        granule_folder(cluster).mkdir()
        log = (Path(directory) / "server.log").open("w")
        servers = Servers([])
        try:
            for port, role in zip(ports, town.classes()):
                data = Path(directory) / f"data-{port}"
                data.mkdir()
                command = implementation.server(town.address(port), cluster, data, town, role)
                servers.servers.append(Supervised(list(map(str, command)), log))
            for port in ports:
                wait_until_listening(port)
            implementation.configure(cluster, town)
            yield cluster, servers
        finally:
            servers.stop()
            log.close()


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
