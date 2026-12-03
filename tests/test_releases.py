"""Earlier releases' code for the upgrade tests (roadmap M1-05): from git history, or from the pinned
archive the release pipeline ships, so the tests run where there is no history."""

import tarfile

from tests import releases


def test_from_history_when_the_commit_is_present(tmp_path):
    if not releases.in_history("0.3.1"):
        return  # a checkout without history relies on the archive, checked below
    tree = releases.release_tree("0.3.1", tmp_path)
    assert tree is not None and (tree / "receiptdb" / "_version.py").read_text().strip().endswith('"0.3.1"')
    assert (tree / "ee" / "receiptdb_ee" / "_version.py").exists() and (tree / "bench" / "bench.py").exists()


def test_from_the_pinned_archive_without_history(tmp_path, monkeypatch):
    archives = tmp_path / "pinned"
    archives.mkdir()
    with tarfile.open(archives / "9.9.9.tar", "w") as tar:
        v = tmp_path / "_version.py"
        v.write_text('__version__ = "9.9.9"\n')
        tar.add(v, arcname="receiptdb/_version.py")
    monkeypatch.setitem(releases.RELEASES, "9.9.9", "0000000")  # a commit no checkout has
    monkeypatch.setattr(releases, "ARCHIVES", archives)
    tree = releases.release_tree("9.9.9", tmp_path / "out")
    assert tree is not None and (tree / "receiptdb" / "_version.py").read_text() == '__version__ = "9.9.9"\n'
    # Neither history nor an archive: the caller skips, with a message that names the fix.
    monkeypatch.setitem(releases.RELEASES, "9.9.8", "0000000")
    assert releases.release_tree("9.9.8", tmp_path / "none") is None
    assert "scripts/release-archives.sh" in releases.unavailable("9.9.8")
