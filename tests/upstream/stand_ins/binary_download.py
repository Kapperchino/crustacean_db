import os
from pathlib import Path


class FdbBinaryDownloader:
    def __init__(self, build_dir):
        self.releases = Path(os.environ["CRUSTACEAN_RELEASES"])

    def lib_dir(self, version):
        return self.releases / version

    def binary_path(self, version, name):
        return self.lib_dir(version) / name

    def lib_path(self, version):
        return next(self.lib_dir(version).glob("libfdb_c.*"))

    def download_old_binaries(self, version):
        assert self.lib_dir(version).is_dir(), f"release {version} is not in {self.releases}"
