#!/usr/bin/env python3
"""Fail on a GitHub Actions step not pinned to a commit, or a job on a moving runner image (M5-04; the design's section 6).

    python scripts/check-actions-pinned.py                 # .github/workflows/ and scripts/community/'s workflows
    python scripts/check-actions-pinned.py PATH [PATH ...]  # these workflow files, or every .yml/.yaml in these directories

Every `uses:` must be a local action (`./...`), a Docker image by digest (`docker://...@sha256:<64 hex>`), or
`owner/repo[/path]@<40 hex>` followed by its version as a comment (`# v7.0.1`), which is what Dependabot's
`github-actions` updates keep in step with the SHA. A tag or a branch can be moved to other code (CVE-2025-30066,
`tj-actions/changed-files`); a commit can't. Every `runs-on:` must name a versioned image (`ubuntu-24.04`), not a
`-latest` label, which moves to a new release under the jobs. Standard library only: the supply-chain job runs it
before anything is installed.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DEFAULT = [ROOT / ".github/workflows", ROOT / "scripts/community"]
USES = re.compile(r"""^\s*(?:-\s+)?uses:\s*(["']?)(?P<target>[^\s"'#]+)\1(?P<rest>.*)$""")
PINNED = re.compile(r"^[\w.-]+/[\w.-]+(?:/[^@\s]+)?@[0-9a-f]{40}$")
VERSION_COMMENT = re.compile(r"^\s+#\s*v?\d+(?:\.\d+)*\S*")
DIGEST = re.compile(r"^docker://\S+@sha256:[0-9a-f]{64}$")
RUNS_ON = re.compile(r"^\s*runs-on:\s*(?P<value>.+?)\s*(?:#.*)?$")


def workflows(paths: list[pathlib.Path]) -> list[pathlib.Path]:
    found = []
    for p in paths:
        if p.is_dir():
            found += sorted(f for f in p.iterdir() if f.suffix in (".yml", ".yaml"))
        elif p.exists():
            found.append(p)
    return found


def problems(path: pathlib.Path) -> tuple[list[str], int]:
    """What's wrong in one workflow file, and how many `uses:` it has."""
    out, count = [], 0
    try:
        name = path.resolve().relative_to(ROOT)
    except ValueError:
        name = path
    for i, line in enumerate(path.read_text().splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        if re.search(r"(?:^|[\s{,])uses:", line):
            count += 1
            m = USES.match(line)
            if not m:
                out.append(f"{name}:{i}: a `uses:` this check can't read; write it as `uses: owner/repo@<sha> # vX.Y.Z`")
                continue
            target, rest = m.group("target"), m.group("rest")
            if target.startswith("./"):
                continue
            if target.startswith("docker://"):
                if not DIGEST.match(target):
                    out.append(f"{name}:{i}: {target} is a Docker image by tag; pin it by digest (@sha256:...)")
                continue
            if not PINNED.match(target):
                out.append(f"{name}:{i}: {target} is pinned by a tag or branch, not a full commit SHA")
            elif not VERSION_COMMENT.match(rest):
                out.append(f"{name}:{i}: {target} has no version comment (`# vX.Y.Z` after the SHA)")
        if (m := RUNS_ON.match(line)) and "-latest" in m.group("value"):
            out.append(f"{name}:{i}: runs-on {m.group('value')} moves under the jobs; name the image's version (ubuntu-24.04)")
    return out, count


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    files = workflows([pathlib.Path(a) for a in args] if args else DEFAULT)
    if not files:
        print("check-actions-pinned: no workflow files found", file=sys.stderr)
        return 1
    bad, total = [], 0
    for f in files:
        found, n = problems(f)
        bad += found
        total += n
    if bad:
        print("\n".join(bad), file=sys.stderr)
        print(f"check-actions-pinned: {len(bad)} problem(s) in {len(files)} workflow file(s)", file=sys.stderr)
        return 1
    print(f"check-actions-pinned: {total} uses: pinned by SHA with a version comment, every runner versioned, "
          f"in {len(files)} workflow file(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
