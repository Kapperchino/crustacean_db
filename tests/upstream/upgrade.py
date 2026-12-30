import os
import shutil
import threading

PATIENCE = 60
TO_THE_FUTURE = [
    ("the future version", None, ["--use-future-protocol-version", "true"]),
    ("the usual version again", None, []),
]


def from_older(newer):
    return [("the newer release", str(newer / "fdbserver"), []), ("the older release again", None, [])]


class Path:
    def __init__(self, directory, library, older, steps):
        self.steps = steps
        self.usual = directory / "client_libs"
        self.usual.mkdir()
        self.future = directory / f"future-{library.name}"
        shutil.copy2(library, self.usual / f"usual-{library.name}")
        shutil.copy2(library, self.future)
        if older:
            shutil.copy2(older, self.usual / f"older-{library.name}")
        self.orders = directory / "orders"
        self.answers = directory / "answers"
        for pipe in (self.orders, self.answers):
            os.mkfifo(pipe)
        self.progress = threading.Semaphore(0)

    def options(self):
        return [
            "--external-client-dir", str(self.usual), "--future-version-client-library", str(self.future),
            "--input-pipe", str(self.orders), "--output-pipe", str(self.answers),
        ]

    def listen(self):
        with open(self.answers) as answers:
            for answer in answers:
                if answer.strip() == "CHECK_OK":
                    self.progress.release()

    def opened(self, client):
        found = []
        opening = threading.Thread(target=lambda: found.append(os.open(self.orders, os.O_WRONLY)), daemon=True)
        opening.start()
        while opening.is_alive() and client.poll() is None:
            opening.join(0.1)
        return found[0] if found else None

    def advances(self, orders):
        os.write(orders, b"CHECK\n")
        return self.progress.acquire(timeout=PATIENCE)

    def follow(self, servers, client):
        troubles = self.travel(servers, client)
        return troubles if client.poll() is None else None

    def travel(self, servers, client):
        threading.Thread(target=self.listen, daemon=True).start()
        orders = self.opened(client)
        if orders is None:
            return None
        try:
            if not self.advances(orders):
                return "no-progress-at-first"
            for name, program, flags in self.steps:
                servers.restart(program, flags)
                if not self.advances(orders):
                    return f"no-progress-on-{name.replace(' ', '-')}"
            os.write(orders, b"STOP\n")
        except BrokenPipeError:
            return None
        finally:
            os.close(orders)
        return None
