import argparse
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import clusters
import run

STAGE = clusters.ROOT / "target" / "restarts"
API_VERSION = 730


def work(cluster, workers):
    import fdb

    fdb.api_version(API_VERSION)
    database = fdb.open(str(cluster))
    database.options.set_transaction_automatic_idempotency()
    stopping = threading.Event()
    confirmed = [0] * workers

    @fdb.transactional
    def increment(tr, worker):
        count = tr[b"count"]
        tr[b"count"] = str(int(count.value or b"0") + 1).encode()
        tr.set_versionstamped_key(b"log" + bytes(10) + (3).to_bytes(4, "little"), b"%d" % worker)

    def repeat(worker):
        while not stopping.is_set():
            increment(database, worker)
            confirmed[worker] += 1

    threads = [threading.Thread(target=repeat, args=(worker,)) for worker in range(workers)]
    for thread in threads:
        thread.start()
    print("running", flush=True)
    sys.stdin.readline()
    stopping.set()
    for thread in threads:
        thread.join()
    counted = int(database[b"count"])
    logged = [int(row.value) for row in database[b"log":b"loh"]]
    print(f"confirmed={sum(confirmed)} counted={counted} logged={len(logged)}")
    same = [logged.count(worker) for worker in range(workers)] == confirmed
    sys.exit(not (same and counted == sum(confirmed)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("client", type=Path)
    parser.add_argument("--kills", type=int, default=5)
    parser.add_argument("--workers", type=int, default=4)
    arguments = parser.parse_args()
    implementation = clusters.Rust(client=arguments.client)
    run.stage(arguments.source, implementation.library, STAGE)
    package = STAGE / "bindings/python"
    address = f"127.0.0.1:{clusters.free_port()}"
    with tempfile.TemporaryDirectory(prefix="crustacean-") as directory:
        cluster = Path(directory) / "fdb.cluster"
        cluster.write_text(f"test:test@{address}\n")
        command = list(map(str, implementation.server(address, cluster, directory, clusters.PLAIN, "unset")))

        def start():
            server = subprocess.Popen(command, stdout=subprocess.DEVNULL)
            clusters.wait_until_listening(int(address.split(":")[1]))
            return server

        server = start()
        client = subprocess.Popen(
            [sys.executable, __file__, "--work", str(cluster), str(arguments.workers)],
            env=clusters.environment(package / "fdb", package),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        client.stdout.readline()
        for _ in range(arguments.kills):
            time.sleep(1.5)
            server.kill()
            server.wait()
            server = start()
        time.sleep(1.5)
        output, _ = client.communicate("stop\n", timeout=60)
        server.kill()
        server.wait()
    print(f"{'PASS' if client.returncode == 0 else 'FAIL'} {arguments.kills} kills {output.strip()}")
    sys.exit(client.returncode)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--work"]:
        work(Path(sys.argv[2]), int(sys.argv[3]))
    main()
