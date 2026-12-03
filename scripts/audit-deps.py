#!/usr/bin/env python3
"""Known vulnerabilities in the locked dependencies (roadmap M5-04 piece 3; `internal/roadmap/m5-04-design.md` section 4).

    scripts/audit-deps.py            # audit both sets; exit 1 on a blocking finding
    scripts/audit-deps.py --json out.json

Exports two sets from `uv.lock` and runs pip-audit over each with hashes and no resolution (`--require-hashes
--disable-pip`; advisories from PyPI and OSV):
- **runtime**: what the images ship (`RUNTIME_EXTRAS`, both Dockerfiles' `uv sync` lines, which a test holds equal).
  A vulnerability here with a fixed version **blocks**: the remedy is a lock bump, direct or transitive alike.
- **ci**: every other extra and group, and Semantic Kernel's fork of the lock on its own. A finding here **warns**, as
  does a runtime finding with no fix yet.
`security/pip-audit-ignore.toml` lists accepted findings, each with its reason, who accepted it, the date and an expiry
at most 90 days on; an expired entry is not applied (and `tests/test_security_ignores.py` fails on it). In GitHub
Actions each finding is also an annotation. pip-audit reports no severity, so the rule is by set, not by score.
"""

import argparse
import datetime
import json
import os
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
IGNORES = ROOT / "security/pip-audit-ignore.toml"
RUNTIME_EXTRAS = ["server", "otel", "pdf", "office", "anthropic"]  # the Community image's four and Enterprise's anthropic
FORK = ["semantic-kernel"]  # conflicts with server and mcp (pyproject's [tool.uv] conflicts), so audited alone, with dev


@dataclass
class Finding:
    set: str
    package: str
    version: str
    id: str
    aliases: list
    fixes: list
    ignored: str | None = None

    @property
    def blocks(self) -> bool:
        return self.set == "runtime" and bool(self.fixes) and not self.ignored


def project() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


def sets() -> dict[str, list[str]]:
    """The uv export arguments of each set."""
    p = project()
    extras = list(p["project"]["optional-dependencies"])
    groups = list(p.get("dependency-groups", {}))
    ci = [e for e in extras if e not in RUNTIME_EXTRAS + FORK]
    return {
        "runtime": [a for e in RUNTIME_EXTRAS for a in ("--extra", e)],
        "ci": [a for e in ci for a in ("--extra", e)] + [a for g in groups for a in ("--group", g)],
        "ci-semantic-kernel": ["--extra", "dev", "--extra", "semantic-kernel"],
    }


def load_ignores(today: datetime.date | None = None) -> tuple[dict[str, str], list[str]]:
    """The accepted findings in force ({id: reason}) and the expired ones (not applied)."""
    today = today or datetime.date.today()
    if not IGNORES.is_file():
        return {}, []
    active, expired = {}, []
    for entry in tomllib.loads(IGNORES.read_text()).get("ignore", []):
        if datetime.date.fromisoformat(str(entry["expires"])) < today:
            expired.append(entry["id"])
        else:
            active[entry["id"]] = entry["reason"]
    return active, expired


def export(args: list[str]) -> str:
    out = subprocess.run(["uv", "export", "--frozen", "--no-emit-project", "--no-header", "--no-annotate", *args],
                         cwd=ROOT, capture_output=True, text=True, check=True)
    return out.stdout


def pip_audit(requirements: str) -> list[dict]:
    with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as f:
        f.write(requirements)
    try:
        out = subprocess.run([sys.executable, "-m", "pip_audit", "-r", f.name, "--require-hashes", "--disable-pip",
                              "--progress-spinner", "off", "--format", "json"], capture_output=True, text=True)
    finally:
        os.unlink(f.name)
    if out.returncode not in (0, 1) or not out.stdout.strip():  # 1 means findings; anything else is pip-audit failing
        sys.exit(f"pip-audit failed ({out.returncode}): {out.stderr.strip()[-2000:]}")
    return json.loads(out.stdout)["dependencies"]


def skipped(set_name: str, deps: list[dict]) -> list[tuple[str, str, str, str]]:
    """The packages pip-audit couldn't check (not on PyPI, a local build): (set, name, version, why). Not audited is
    not clean (EZ-3): in the runtime set it blocks, in the CI set it warns."""
    return [(set_name, d["name"], d.get("version", "?"), d["skip_reason"]) for d in deps if d.get("skip_reason")]


def findings(set_name: str, deps: list[dict], ignores: dict[str, str]) -> list[Finding]:
    out = []
    for d in deps:
        for v in d.get("vulns", []):
            ids = [v["id"], *v.get("aliases", [])]
            accepted = next((ignores[i] for i in ids if i in ignores), None)
            out.append(Finding(set_name, d["name"], d["version"], v["id"], v.get("aliases", []), v.get("fix_versions", []),
                               accepted))
    return out


def annotate(f: Finding) -> str:
    kind = "error" if f.blocks else "warning"
    fix = f"fixed in {', '.join(f.fixes)}" if f.fixes else "no fix yet"
    note = f" (accepted: {f.ignored})" if f.ignored else ""
    return f"::{kind} title=pip-audit {f.set}::{f.package} {f.version}: {f.id} ({fix}){note}"


def main(argv=None, audit=pip_audit, exporter=export, today=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--json", type=Path, help="write the findings here")
    ap.add_argument("--export-runtime", type=Path, help="write the runtime set's requirements here and stop (for Trivy)")
    args = ap.parse_args(argv)
    if args.export_runtime:
        args.export_runtime.write_text(exporter(sets()["runtime"]))
        return 0
    ignores, expired = load_ignores(today)
    all_findings: list[Finding] = []
    unaudited = []
    for name, extras in sets().items():
        deps = audit(exporter(extras))
        set_name = "runtime" if name == "runtime" else "ci"
        all_findings += findings(set_name, deps, ignores)
        unaudited += skipped(set_name, deps)
    seen, unique = set(), []
    for f in all_findings:  # one package and advisory once per set
        if (f.set, f.package, f.version, f.id) not in seen:
            seen.add((f.set, f.package, f.version, f.id))
            unique.append(f)
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    for f in unique:
        print(annotate(f) if in_actions else annotate(f).split("::", 2)[2])
    for i in expired:
        print(f"expired, not applied: {i} in security/{IGNORES.name} (review it)")
    for set_name, pkg, version, why in sorted(set(unaudited)):
        kind = "error" if set_name == "runtime" else "warning"
        line = f"not audited ({set_name}): {pkg} {version}: {why}"
        print(f"::{kind} title=pip-audit {set_name}::{line}" if in_actions else line)
    blocking = [f for f in unique if f.blocks]
    runtime_unaudited = [u for u in set(unaudited) if u[0] == "runtime"]
    print(f"audit-deps: {len(unique)} finding(s), {len(blocking)} blocking (a fixed vulnerability in what the images ship), "
          f"{len(set(unaudited))} not audited ({len(runtime_unaudited)} in the runtime set, which blocks)")
    if args.json:
        args.json.write_text(json.dumps([f.__dict__ | {"blocks": f.blocks} for f in unique], indent=2))
    return 1 if blocking or runtime_unaudited else 0


if __name__ == "__main__":
    sys.exit(main())
