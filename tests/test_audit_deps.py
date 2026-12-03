"""`scripts/audit-deps.py`, the dependency audit (roadmap M5-04 piece 3): which finding blocks, which warns, and what
an accepted or expired entry does, with pip-audit's output simulated. No network; the real run is in security.yml."""

import datetime
import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("audit_deps", ROOT / "scripts/audit-deps.py")
audit_deps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit_deps)

TODAY = datetime.date(2026, 11, 1)


def vuln(name, version, vid, fixes=("9.9",)):
    return {"name": name, "version": version, "vulns": [{"id": vid, "aliases": [f"CVE-{vid}"], "fix_versions": list(fixes)}]}


def run(tmp_path, monkeypatch, by_set: dict, ignores: str = "") -> tuple[int, str]:
    """main() with each set's simulated pip-audit output; returns the exit code and what it printed."""
    f = tmp_path / "ignore.toml"
    f.write_text(ignores)
    monkeypatch.setattr(audit_deps, "IGNORES", f)
    exported = {}

    def exporter(args):
        name = next(n for n, a in audit_deps.sets().items() if a == args)
        exported[name] = args
        return name
    printed = []
    monkeypatch.setattr("builtins.print", lambda *a, **k: printed.append(" ".join(map(str, a))))
    code = audit_deps.main([], audit=lambda which: by_set.get(which, []), exporter=exporter, today=TODAY)
    assert set(exported) == {"runtime", "ci", "ci-semantic-kernel"}  # every set is audited
    return code, "\n".join(printed)


def test_a_fixed_vulnerability_in_what_the_images_ship_blocks(tmp_path, monkeypatch):
    code, out = run(tmp_path, monkeypatch, {"runtime": [vuln("fastapi", "0.1", "PYSEC-1")]})
    assert code == 1 and "1 blocking" in out


@pytest.mark.parametrize("by_set", [
    {"ci": [vuln("pytest", "1.0", "PYSEC-2")]},  # the CI set warns
    {"ci-semantic-kernel": [vuln("werkzeug", "3.1.1", "PYSEC-3")]},
    {"runtime": [vuln("fastapi", "0.1", "PYSEC-4", fixes=())]},  # no fix yet: warns
])
def test_the_rest_warns(tmp_path, monkeypatch, by_set):
    code, out = run(tmp_path, monkeypatch, by_set)
    assert code == 0 and "1 finding(s), 0 blocking" in out


def entry(vid, expires):
    return f'[[ignore]]\nid = "{vid}"\npackage = "x"\nreason = "r"\naccepted_by = "a"\ndate = 2026-10-26\nexpires = {expires}\n'


def test_an_accepted_finding_doesnt_block_and_says_so(tmp_path, monkeypatch):
    code, out = run(tmp_path, monkeypatch, {"runtime": [vuln("fastapi", "0.1", "PYSEC-5")]}, entry("PYSEC-5", "2027-01-01"))
    assert code == 0 and "(accepted: r)" in out


def test_an_alias_accepts_too(tmp_path, monkeypatch):
    code, _ = run(tmp_path, monkeypatch, {"runtime": [vuln("fastapi", "0.1", "PYSEC-6")]}, entry("CVE-PYSEC-6", "2027-01-01"))
    assert code == 0


def test_an_expired_acceptance_is_not_applied(tmp_path, monkeypatch):
    code, out = run(tmp_path, monkeypatch, {"runtime": [vuln("fastapi", "0.1", "PYSEC-7")]}, entry("PYSEC-7", "2026-10-31"))
    assert code == 1 and "expired, not applied: PYSEC-7" in out


def test_the_runtime_set_is_what_the_images_install():
    """RUNTIME_EXTRAS is the union of both Dockerfiles' `uv sync` extras, so the blocking set is what ships."""
    shipped = set()
    for dockerfile in ("Dockerfile", "ee/Dockerfile"):
        path = ROOT / dockerfile
        if path.exists():
            for line in path.read_text().splitlines():
                if "uv sync" in line:
                    shipped |= set(re.findall(r"--extra[ =]([a-z-]+)", line))
    if not (ROOT / "ee/Dockerfile").exists():  # the Community export: anthropic is Enterprise's image's
        shipped.add("anthropic")
    assert shipped == set(audit_deps.RUNTIME_EXTRAS)


def test_every_extra_and_group_is_in_a_set():
    p = audit_deps.project()
    named = {a for args in audit_deps.sets().values() for a in args if not a.startswith("--")}
    assert set(p["project"]["optional-dependencies"]) | set(p.get("dependency-groups", {})) <= named


@pytest.mark.parametrize("which,code", [("runtime", 1), ("ci", 0)])
def test_a_package_pip_audit_couldnt_check_is_not_clean(tmp_path, monkeypatch, which, code):
    """EZ-3: a package pip-audit skipped (not on PyPI: a local build such as torch's CPU wheel) is reported; in what the
    images ship it blocks, in the CI set it warns."""
    skip = [{"name": "torch", "version": "2.14.1+cpu", "skip_reason": "Dependency not found on PyPI and could not be audited"}]
    got, out = run(tmp_path, monkeypatch, {which: skip})
    assert got == code and f"not audited ({which}): torch 2.14.1+cpu" in out


def test_the_runtime_export_for_trivy(tmp_path, monkeypatch):
    """--export-runtime writes the runtime set's requirements (what Trivy's fs-runtime scans, EZ-4) and audits nothing."""
    out = tmp_path / "runtime.txt"
    called = []
    code = audit_deps.main(["--export-runtime", str(out)], audit=lambda r: called.append(r) or [],
                           exporter=lambda args: "|".join(args))
    assert code == 0 and not called and out.read_text() == "|".join(audit_deps.sets()["runtime"])
