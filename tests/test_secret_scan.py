"""The secret scans find a planted secret (roadmap M5-04 piece 3): the export's gitleaks over its tree
(`scripts/export_checks.py`, the publication boundary) and the pull request's over its commits (`scripts/scan-secrets.sh`).
Each needs Docker (the pinned image) and skips without it. The planted value is assembled at run time, so this file
holds nothing a scanner would find."""

import os
import secrets
import shutil
import string
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
try:
    import export_checks
except ImportError:  # the exports leave the checks out
    export_checks = None

pytestmark = pytest.mark.skipif(shutil.which("docker") is None
                                or subprocess.run(["docker", "info"], capture_output=True).returncode != 0,
                                reason="needs Docker (the pinned gitleaks image)")


def planted_key() -> str:
    """An AWS access key's shape (AKIA and sixteen of A-Z2-7), random each run, and its secret beside it."""
    alphabet = string.ascii_uppercase + "234567"
    key_id = "AK" + "IA" + "".join(secrets.choice(alphabet) for _ in range(16))
    secret = "".join(secrets.choice(string.ascii_letters + string.digits + "+/") for _ in range(40))
    return f'aws_access_key_id = "{key_id}"\naws_secret_access_key = "{secret}"\n'


@pytest.mark.skipif(export_checks is None, reason="no scripts/export_checks.py here (the exports leave it out)")
def test_the_export_refuses_a_planted_secret(tmp_path):
    tree = tmp_path / "export"
    (tree / "docs").mkdir(parents=True)
    (tree / "docs/notes.md").write_text("Nothing here.\n")
    assert export_checks.secrets(tree, push=True) == []
    (tree / "docs/creds.py").write_text(planted_key())
    found = export_checks.secrets(tree, push=True)
    assert found and all(f.startswith("docs/creds.py:") and "value redacted" in f for f in found)


@pytest.mark.skipif(export_checks is None, reason="no scripts/export_checks.py here (the exports leave it out)")
def test_the_allowed_fixtures_pass_the_export(tmp_path):
    """The test fixtures allowed by value (security/gitleaks.toml) don't refuse an export of the tests."""
    tree = tmp_path / "export"
    for rel in ("tests/helpers.py", "tests/test_config.py"):
        (tree / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / rel, tree / rel)
    assert export_checks.secrets(tree, push=True) == []


def scan_repo(tmp_path):
    """A repository holding scan-secrets.sh, its config and what names its image (scripts/ci_services.py and the list it
    reads), and a git with an identity (a runner has none)."""
    repo = tmp_path / "repo"
    for rel in ("scripts/scan-secrets.sh", "security/gitleaks.toml", "scripts/ci_services.py", ".github/service-images.txt"):
        (repo / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / rel, repo / rel)
    git = lambda *a, check=True: subprocess.run(["git", "-c", "user.email=t@example.com", "-c", "user.name=t", *a],  # noqa: E731
                                                cwd=repo, check=check, capture_output=True, text=True)
    return repo, git


def scan(repo, rng, env=None):
    return subprocess.run(["bash", "scripts/scan-secrets.sh", rng], cwd=repo, capture_output=True, text=True, env=env)


def test_a_pull_request_with_a_planted_secret_fails(tmp_path):
    """scan-secrets.sh over a range of commits: a clean range passes, a planted key fails, and the count it read is
    the range's (a scan that read nothing would otherwise pass)."""
    repo, git = scan_repo(tmp_path)
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    (repo / "app.py").write_text("print('hello')\n")
    git("add", ".")
    git("commit", "-q", "-m", "clean")
    clean = subprocess.run(["bash", "scripts/scan-secrets.sh", "HEAD~1..HEAD"], cwd=repo, capture_output=True, text=True)
    assert clean.returncode == 0, clean.stdout + clean.stderr
    (repo / "creds.py").write_text(planted_key())
    git("add", ".")
    git("commit", "-q", "-m", "oops")
    leaked = subprocess.run(["bash", "scripts/scan-secrets.sh", "HEAD~2..HEAD"], cwd=repo, capture_output=True, text=True)
    assert leaked.returncode == 1 and "2 commits scanned" in leaked.stdout + leaked.stderr


def test_a_secret_in_a_merges_resolution_fails(tmp_path):
    """EZ-2: a conflict resolved with a secret in the merge commit itself is read too (each merge against its first
    parent), and the count includes the merge."""
    repo, git = scan_repo(tmp_path)
    (repo / "app.py").write_text("value = 1\n")
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    git("checkout", "-q", "-b", "feature")
    (repo / "app.py").write_text("value = 2\n")
    git("commit", "-qam", "feature")
    git("checkout", "-q", "main")
    (repo / "app.py").write_text("value = 3\n")
    git("commit", "-qam", "main moves")
    git("checkout", "-q", "feature")
    # conflicts on app.py, so its exit isn't checked; the identity as for every other call, since a merge needs one and a
    # runner has none (CI 2026-10-30: "unable to auto-detect email address", no merge, and the commit had no message)
    git("merge", "-q", "main", check=False)
    (repo / "app.py").write_text("value = 4\n" + planted_key())  # the resolution carries the secret
    git("add", "app.py")
    git("commit", "-q", "--no-edit")
    base = subprocess.run(["git", "rev-parse", "HEAD~1~1"], cwd=repo, capture_output=True, text=True).stdout.strip()
    run = subprocess.run(["bash", "scripts/scan-secrets.sh", f"{base}..HEAD"], cwd=repo, capture_output=True, text=True)
    assert run.returncode == 1, run.stdout + run.stderr


def nothing_to_read(repo, git):
    """The commits gitleaks reads nothing in and doesn't count, around one with content: an empty commit, a deletion, a
    rename, and a merge that adds nothing to its first parent (PR #143: the branch's commit pushed twice, the second copy
    merged in, 2026-11-01). Returns the base, before them."""
    (repo / "app.py").write_text("value = 1\n")
    (repo / "old.py").write_text("gone = True\n")
    (repo / "name.py").write_text("named = True\n")
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    base = git("rev-parse", "HEAD").stdout.strip()
    git("checkout", "-q", "-b", "copy")
    (repo / "app.py").write_text("value = 2\n")
    git("commit", "-qam", "the change, pushed")
    git("checkout", "-q", "main")
    (repo / "app.py").write_text("value = 2\n")
    git("commit", "-qam", "the same change again")  # content: counted
    git("commit", "-q", "--allow-empty", "-m", "empty")
    git("rm", "-q", "old.py")
    git("commit", "-q", "-m", "a deletion")
    git("mv", "name.py", "renamed.py")
    git("commit", "-q", "-m", "a rename")
    git("merge", "-q", "--no-ff", "--no-edit", "copy")  # nothing against its first parent
    assert git("diff", "HEAD^1", "HEAD").stdout == ""
    return base


def test_commits_with_nothing_to_read_dont_refuse_the_scan(tmp_path):
    """gitleaks counts only the commits it read a hunk in; the script counts the same, so a range of merges, empty
    commits and deletions passes (PRs #143 and #144 failed "read 3 commit(s) of 4" on rev-list's count)."""
    repo, git = scan_repo(tmp_path)
    base = nothing_to_read(repo, git)
    run = scan(repo, f"{base}..HEAD")
    assert run.returncode == 0 and "2 commits scanned" in run.stdout, run.stdout + run.stderr  # the change's two copies
    (repo / "creds.py").write_text(planted_key())
    git("add", ".")
    git("commit", "-q", "-m", "oops")
    assert scan(repo, f"{base}..HEAD").returncode == 1


def test_a_scan_that_skipped_a_commit_with_content_fails(tmp_path):
    """The guard still holds: a gitleaks that reports one commit fewer than the range has content in is refused, even
    with no leak found (a stand-in docker on PATH reports the short count)."""
    repo, git = scan_repo(tmp_path)
    base = nothing_to_read(repo, git)
    fake = tmp_path / "bin"
    fake.mkdir()
    (fake / "docker").write_text("#!/bin/sh\necho 'INF 1 commits scanned.'\necho 'INF no leaks found'\n")
    (fake / "docker").chmod(0o755)
    run = scan(repo, f"{base}..HEAD", env={**os.environ, "PATH": f"{fake}:{os.environ['PATH']}"})
    assert run.returncode == 1 and "gitleaks read 1 commit(s) of the 2 with content" in run.stderr, run.stdout + run.stderr


def test_a_renamed_file_carrying_a_secret_fails(tmp_path):
    """A rename with a modification is a hunk under the new name: read, and the key found."""
    repo, git = scan_repo(tmp_path)
    body = "".join(f"value_{i} = {i}\n" for i in range(20))  # long enough that two added lines keep it a rename
    (repo / "app.py").write_text(body)
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    git("mv", "app.py", "service.py")
    (repo / "service.py").write_text(body + planted_key())
    git("add", ".")
    git("commit", "-q", "-m", "renamed, and the key added")
    assert "rename from app.py" in git("log", "-1", "-p", "-U0", "--format=").stdout
    run = scan(repo, "HEAD~1..HEAD")
    assert run.returncode == 1 and "1 commits scanned" in run.stdout, run.stdout + run.stderr


def test_a_secret_on_a_merged_side_branch_fails(tmp_path):
    """A key added and deleted on a side branch, then merged: the merge adds nothing against its first parent, but the
    side branch's commits are in the range and each is read."""
    repo, git = scan_repo(tmp_path)
    (repo / "app.py").write_text("value = 1\n")
    git("init", "-q", "-b", "main")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    base = git("rev-parse", "HEAD").stdout.strip()
    git("checkout", "-q", "-b", "side")
    (repo / "creds.py").write_text(planted_key())
    git("add", ".")
    git("commit", "-q", "-m", "oops")
    git("rm", "-q", "creds.py")
    git("commit", "-q", "-m", "the key deleted")
    git("checkout", "-q", "main")
    git("merge", "-q", "--no-ff", "--no-edit", "side")
    assert git("diff", "HEAD^1", "HEAD").stdout == ""
    run = scan(repo, f"{base}..HEAD")
    assert run.returncode == 1 and "1 commits scanned" in run.stdout, run.stdout + run.stderr
