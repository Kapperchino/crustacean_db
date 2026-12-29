import functools
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

AUTHORITY = "basicConstraints=critical,CA:TRUE"
LEAF = "basicConstraints=critical,CA:FALSE"


@dataclass(frozen=True)
class Seal:
    certificate: str
    key: str

    def flags(self, certificate_flag="--tls-certificate-file"):
        folder = Path(forged().name)
        return [
            certificate_flag, folder / self.certificate, "--tls-key-file", folder / self.key,
            "--tls-ca-file", folder / "root.pem",
        ]


SERVER = Seal("chain.pem", "server.key")
CLIENT = Seal("client.pem", "client.key")


def openssl(folder, *arguments):
    subprocess.run(["openssl", *arguments], cwd=folder, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def issue(folder, name, extension, issuer=None):
    request = ["req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{name}.key", "-subj", f"/O=Example/CN={name}"]
    if issuer is None:
        openssl(folder, *request, "-x509", "-days", "2", "-addext", extension, "-out", f"{name}.pem")
    else:
        (folder / f"{name}.ext").write_text(extension + "\n")
        openssl(folder, *request, "-out", f"{name}.csr")
        openssl(
            folder, "x509", "-req", "-in", f"{name}.csr", "-CA", f"{issuer}.pem", "-CAkey", f"{issuer}.key",
            "-CAcreateserial", "-days", "2", "-extfile", f"{name}.ext", "-out", f"{name}.pem",
        )


@functools.cache
def forged():
    directory = tempfile.TemporaryDirectory(prefix="crustacean-certificates-")
    folder = Path(directory.name)
    issue(folder, "root", AUTHORITY)
    issue(folder, "middle", AUTHORITY, "root")
    issue(folder, "server", LEAF, "middle")
    issue(folder, "client", LEAF, "root")
    (folder / "chain.pem").write_text((folder / "server.pem").read_text() + (folder / "middle.pem").read_text())
    return directory
