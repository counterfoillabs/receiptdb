#!/usr/bin/env python3
"""Semgrep's open-source engine over the shipped code (roadmap M5-44, decision 100: part of Community 1.0.0's
security gate in place of the paid pentest).

    scripts/scan-semgrep.py                 # exit 1 on an ERROR-severity finding the baselines don't accept
    scripts/scan-semgrep.py --stubs         # also print a baseline stub for each finding not accepted

Everything is pinned, so a rules or engine release can't change CI's answer silently: the engine is the
`semgrep/semgrep` image by digest; the rules are `semgrep/semgrep-rules` at one commit (fetched by its SHA, the
checkout's HEAD checked against it; the rules licence allows running them, so they are fetched, not vendored), the
security rules of the languages the repository ships (Python, JavaScript and TypeScript, Dockerfiles, the GitHub
Actions workflows, shell, the compose files). The SQLAlchemy directory is left out (no code here uses SQLAlchemy); its
raw-query rule's patterns are generic, though, and the only ERROR-severity SQL rule, so they run as our own
`security/semgrep-rules/psycopg.yaml` (`local.psycopg-execute-built-sql`): SQL text built with an f-string, `%`,
`.format()` or `+` and passed to `execute`, less psycopg's composition of a literal template (`sql.SQL("...")
.format(...)`). Some files are only partly parsed (a template, a workflow step's `${{ }}` that the shell rules can't
read as shell): reported, never failed. The scan has no
account, no token and no upload: no `semgrep ci`, `--metrics=off`, the version check off, and the container runs with
`--network none`. The targets are the tracked and untracked-but-not-ignored files (`git ls-files`), less the tests,
the benchmarks and the internal docs (not shipped; their fixtures are insecure on purpose).

A finding is accepted by an entry in `security/semgrep-baseline.toml` (Enterprise's in `ee/semgrep-baseline.toml`, so
the Community export carries none of its paths): the rule, a one-line reason, who accepted it, when and an expiry at
most 90 days on (`tests/test_security_ignores.py`), and each place by its path and a fingerprint of the matched code
(whitespace aside), so a moved line stays accepted and an edited one is read again. WARNING and INFO findings are
printed and never fail; an entry that matches nothing is printed as stale. Standard library only (the runner's Python, 3.12)."""

import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SEMGREP = "semgrep/semgrep@sha256:81474464c1f07483ba0682a44787fd93c91397419762a04abe2bafaae396304b"  # 1.181.0
RULES_REPO = "https://github.com/semgrep/semgrep-rules.git"
RULES_SHA = "16b9e6d45f10649f6a531ec4838ed9924372c3bc"  # develop, 2026-10-21
RULE_DIRS = ("python", "javascript", "typescript", "dockerfile", "yaml/github-actions", "yaml/docker-compose", "bash")
RULES_LEFT_OUT = ("python/sqlalchemy/",)  # its raw-query rule runs as ours, LOCAL_RULES (the docstring)
LOCAL_RULES = ROOT / "security/semgrep-rules"  # ours: psycopg's built SQL (see the docstring)
BASELINES = (ROOT / "security/semgrep-baseline.toml", ROOT / "ee/semgrep-baseline.toml")
# not shipped (tests, benchmarks, internal docs), and the Helm chart's Go templates, which no rule reads
NOT_SCANNED = re.compile(r"^(bench|internal|research)/|(^|/)tests?/|^deploy/helm/[^/]+/templates/")
SCANNED = re.compile(r"\.(py|js|mjs|cjs|ts|tsx|sh|bash|ya?ml)$|(^|/)Dockerfile[^/]*$")
CACHE = Path(os.environ.get("SEMGREP_RULES_CACHE", Path.home() / ".cache/receiptdb-semgrep"))


def rules() -> Path:
    """The pinned rules' checkout, fetched once per SHA, and a directory of the selected rule files beside it."""
    src, sel = CACHE / RULES_SHA, CACHE / f"{RULES_SHA}-selected"
    if not (src / ".git").exists() or _git(src, "rev-parse", "HEAD") != RULES_SHA:
        src.mkdir(parents=True, exist_ok=True)
        _git(src, "init", "-q")
        _git(src, "fetch", "-q", "--depth", "1", RULES_REPO, RULES_SHA)
        _git(src, "checkout", "-q", "--detach", "FETCH_HEAD")
    head = _git(src, "rev-parse", "HEAD")
    if head != RULES_SHA:
        sys.exit(f"the rules checkout is at {head}, not the pinned {RULES_SHA}")
    if sel.exists():
        subprocess.run(["rm", "-rf", str(sel)], check=True)
    n = 0
    for d in RULE_DIRS:
        for f in sorted((src / d).rglob("*.y*ml")):
            rel = f.relative_to(src).as_posix()
            if "/security/" not in f"/{rel}" or rel.startswith(RULES_LEFT_OUT) or ".test." in f.name:
                continue
            text = f.read_text()
            if not re.search(r"^rules:", text, re.M):  # a test target beside its rule
                continue
            (sel / rel).parent.mkdir(parents=True, exist_ok=True)
            (sel / rel).write_text(text)
            n += 1
    for f in sorted(LOCAL_RULES.glob("*.yaml")):  # ours, beside the pinned set
        (sel / "local").mkdir(parents=True, exist_ok=True)
        (sel / "local" / f.name).write_text(f.read_text())
    if n < 300:  # the pinned commit selects about 450: far fewer is a broken selection, not a quiet scan
        sys.exit(f"only {n} rule files selected")
    return sel


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def targets() -> list[str]:
    files = _git(ROOT, "ls-files", "-co", "--exclude-standard").splitlines()
    return sorted(f for f in files if SCANNED.search(f) and not NOT_SCANNED.search(f) and (ROOT / f).is_file())


def scan(sel: Path, files: list[str]) -> dict:
    cmd = ["docker", "run", "--rm", "--network", "none", "-e", "SEMGREP_SEND_METRICS=off",
           "-v", f"{ROOT}:/src:ro", "-v", f"{sel}:/rules:ro", "-w", "/src", SEMGREP,
           "semgrep", "scan", "--metrics=off", "--disable-version-check", "--oss-only", "--config", "/rules",
           "--json", "--quiet", "--timeout", "60", "--timeout-threshold", "0", *files]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0:  # findings exit 0 without --error: anything else is the scan failing
        sys.exit(f"semgrep exited {out.returncode}\n{out.stderr[-3000:]}")
    return json.loads(out.stdout)


def rule_id(check_id: str) -> str:
    return check_id.removeprefix("rules.")  # the selected directory's name, mounted at /rules


def fingerprint(path: str, start: int, end: int) -> str:
    """The matched lines, whitespace collapsed, hashed: stable when the code moves, new when it changes."""
    lines = (ROOT / path).read_text(errors="replace").splitlines()[start - 1:end]
    return hashlib.sha256(" ".join(" ".join(lines).split()).encode()).hexdigest()[:16]


def load_baselines(paths=BASELINES, today: datetime.date | None = None) -> list[dict]:
    """The accepted entries; one past its expiry is no longer applied (said once), as security/'s other files."""
    entries, today = [], today or datetime.date.today()
    for path in paths:
        if path.exists():
            for e in tomllib.loads(path.read_text()).get("accept", []):
                if e["expires"] < today:
                    print(f"expired ({path.name}): {e['rule']} on {e['expires']}: not applied; review it")
                    continue
                entries.append({**e, "_file": path.name})
    return entries


def report(result: dict, entries: list[dict], n_files: int, stubs: bool = False) -> int:
    """Print the scan against the accepted entries; 1 when an ERROR finding isn't accepted."""
    accepted = {(e["rule"], place["path"], place["match"]): e for e in entries for place in e.get("at", [])}
    used, new = set(), []
    for r in result["results"]:
        key = (rule_id(r["check_id"]), r["path"], fingerprint(r["path"], r["start"]["line"], r["end"]["line"]))
        if key in accepted:
            used.add(key)
        else:
            new.append((r, key))
    # report-only: a template the parser can't read, a workflow step with `${{ }}` the shell rules (curl piped to a
    # shell and the like) can't parse (ci.yml, release.yml), a rule's timeout; semgrep scans what it parsed
    partial = sorted({e.get("path", "?") for e in result.get("errors", [])})
    print(f"semgrep {result.get('version')}, rules {RULES_SHA[:12]}: {n_files} files, "
          f"{len(result['results'])} findings, {len(used)} accepted, {len(new)} not; {len(partial)} files partly parsed")
    if partial:
        print(f"  partly parsed: {', '.join(partial)}")
    blocking = 0
    for r, (rule, path, match) in sorted(new, key=lambda x: (x[0]["extra"]["severity"], x[0]["path"], x[0]["start"]["line"])):
        sev, line = r["extra"]["severity"], r["start"]["line"]
        message = " ".join(r["extra"]["message"].split())[:300]
        blocking += sev == "ERROR"
        print(f"{sev} {path}:{line} {rule}: {message}")
        if sev == "ERROR" and os.environ.get("GITHUB_ACTIONS"):
            print(f"::error file={path},line={line}::{rule}")
        if stubs:
            print(f'  {{ path = "{path}", match = "{match}" }},  # line {line}')
    for key, e in accepted.items():
        if key not in used and (ROOT / key[1]).is_file():  # a path an export leaves out isn't stale (the test checks paths)
            print(f"stale ({e['_file']}): {key[0]} {key[1]} {key[2]}: the code changed or moved out; drop the entry")
    if blocking:
        print(f"{blocking} ERROR finding(s) not in the baseline: fix them, or accept each in "
              "security/semgrep-baseline.toml with its reason (scripts/scan-semgrep.py --stubs prints the entries)")
    return 1 if blocking else 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--stubs", action="store_true", help="print a baseline stub for each finding not accepted")
    args = ap.parse_args()
    files = targets()
    return report(scan(rules(), files), load_baselines(), len(files), args.stubs)


if __name__ == "__main__":
    sys.exit(main())
