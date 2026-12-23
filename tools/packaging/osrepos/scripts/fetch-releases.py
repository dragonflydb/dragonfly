import dataclasses
import enum
import os.path
import time

import requests

"""
Fetches the latest five releases for RPM and the single latest release for DEB.
RPM files are placed in the destination folder where the DNF repo will expect them.
DEB files are placed in a temporary location from where they will be copied by the
reprepro tool.
"""

RELEASE_URL = "https://api.github.com/repos/dragonflydb/dragonfly/releases"

RPM_MAGIC = b"\xed\xab\xee\xdb"
DEB_MAGIC = b"!<arch>\n"


class AssetKind(enum.Enum):
    RPM = 1
    DEB = 2


@dataclasses.dataclass
class Package:
    kind: AssetKind
    download_url: str
    version: str
    filename: str
    arch: str

    @staticmethod
    def from_url(url: str) -> "Package":
        tokens = url.split("/")
        filename = tokens[-1]
        kind = AssetKind.RPM if filename.endswith(".rpm") else AssetKind.DEB
        if kind == AssetKind.DEB:
            arch = filename.split(".")[0].split("_")[1]
        else:
            arch = filename.split(".")[1]
        return Package(
            kind=kind, download_url=url, version=tokens[-2], filename=filename, arch=arch
        )

    def storage_path(self, root: str) -> str:
        match self.kind:
            case AssetKind.RPM:
                return os.path.join(root, "rpm", self.version)
            case AssetKind.DEB:
                # Debian packages are stored in a temporary path.
                # The reprepro tool will copy them later to the final path.
                return os.path.join("deb_tmp", self.arch, self.version)


def collect_download_urls() -> list[Package]:
    packages = []
    headers = {}
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    response = requests.get(RELEASE_URL, headers=headers)
    response.raise_for_status()

    releases = [r for r in response.json() if not r["draft"] and not r["prerelease"]]
    for release in releases[:5]:
        for asset in release["assets"]:
            if asset["name"].endswith(".rpm") or asset["name"].endswith(".deb"):
                packages.append(Package.from_url(asset["browser_download_url"]))
    return packages


def download_packages(root: str, packages: list[Package]):
    # The debian repository building tool, reprepo, only supports a single package per version by default.
    # The ability to support multiple versions has been added but is not present in ubuntu-latest on
    # github action runners yet. So we only download one package per architecture, the latest, for ubuntu.
    # The rest of the scripts work on a set of packages, so that when the Limit parameter is supported,
    # we can remove this flag and start hosting more than the latest versions.
    # Another alternative would be to use the components feature of reprepo, but it would involve updating
    # the repository definition itself for each release, which is a bad experience for end users.
    deb_done = 0
    for package in packages:
        # Download the latest arm and amd64 package for .deb format
        if package.kind == AssetKind.DEB and deb_done == 2:
            continue

        print(f"Downloading {package.download_url}")
        path = package.storage_path(root)
        target = os.path.join(path, package.filename)

        if os.path.exists(target) and package.kind == AssetKind.RPM:
            print(f"Skipping download of already existing RPM: {target}")
            continue

        if not os.path.exists(path):
            os.makedirs(path)

        # TODO retry logic
        response = requests.get(package.download_url)
        response.raise_for_status()

        magic = RPM_MAGIC if package.kind == AssetKind.RPM else DEB_MAGIC
        if not response.content.startswith(magic):
            raise ValueError(
                f"{package.download_url} is not a valid {package.kind.name} package, "
                f"starts with {response.content[:16]!r}"
            )

        with open(target, "wb") as f:
            f.write(response.content)
        print(f"Downloaded {package.download_url}")
        time.sleep(0.5)
        if package.kind == AssetKind.DEB:
            deb_done += 1


def main(root: str):
    packages = collect_download_urls()
    download_packages(root, packages)


if __name__ == "__main__":
    import sys

    if len(sys.argv) == 1:
        print(f"Usage: {sys.argv[0]} <site folder>")
        sys.exit(1)
    main(sys.argv[1])
