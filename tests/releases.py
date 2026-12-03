"""The releases the upgrade tests upgrade from, and how their code is obtained (roadmap M1-05).

`RELEASES` is the one list: version -> the release commit. `release_tree(version, target)` extracts that
release's `receiptdb`, `ee/receiptdb_ee` and `bench` into `target`, from git history when the commit is in
this checkout, else from the pinned archive `tests/releases/<version>.tar` (written by
`scripts/release-archives.sh`; the export to the preview repository and the benchmark servers ship it,
since neither has the development history). With neither, the caller skips.
"""

import io
import subprocess
import tarfile
from pathlib import Path

RELEASES = {"0.1.1": "e55c24b", "0.2.0": "46acd59", "0.3.0": "f225e4b", "0.3.1": "d1f5a9d", "0.4.0": "b93f4ef", "0.5.0": "f9337d3", "0.6.0": "5e50f0d"}
PATHS = ("receiptdb", "ee/receiptdb_ee", "bench")
# Not the operator scripts (bench/*.sh): the upgrade runs a release's Python, and a release's scripts named a host the
# repository no longer names (DM-2), which the pinned archives would otherwise ship in the preview export.
EXCLUDE = (":(exclude)bench/*.sh",)
ROOT = Path(__file__).resolve().parents[1]
ARCHIVES = ROOT / "tests" / "releases"


def in_history(version: str) -> bool:
    commit = RELEASES[version]
    return subprocess.run(["git", "-C", str(ROOT), "cat-file", "-e", f"{commit}^{{commit}}"],
                          capture_output=True).returncode == 0


def archive(version: str) -> bytes | None:
    """The release's code as a tar (uncompressed), from git or the pinned archive; None if neither."""
    if in_history(version):
        return subprocess.run(["git", "-C", str(ROOT), "archive", RELEASES[version], *PATHS, *EXCLUDE],
                              capture_output=True, check=True).stdout
    pinned = ARCHIVES / f"{version}.tar"
    return pinned.read_bytes() if pinned.exists() else None


def release_tree(version: str, target: Path) -> Path | None:
    """Extract the release into `target` and return it, or None when its code isn't available here."""
    blob = archive(version)
    if blob is None:
        return None
    tarfile.open(fileobj=io.BytesIO(blob)).extractall(target, filter="data")
    return target


def unavailable(version: str) -> str:
    # A 0.x release reads "release 0.N.N (...) is neither ...": the Community export allows that skip in its upgrade
    # tests alone (tests/skips.py); a 1.x release's is refused everywhere.
    return (f"release {version} ({RELEASES[version]}) is neither in this checkout's history nor pinned at "
            f"tests/releases/{version}.tar (scripts/release-archives.sh)")
