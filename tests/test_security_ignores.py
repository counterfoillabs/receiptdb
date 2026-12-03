"""Every accepted security finding has a reason and an expiry (roadmap M5-04 piece 3; design section 4): the
pip-audit, Trivy, gitleaks, ZAP and Semgrep ignore files in `security/` (Semgrep's Enterprise one in `ee/`). An entry without a reason, or past its expiry, fails
here, so an accepted finding can't outlive its review silently. The standard library and PyYAML only (security.yml runs this
with the `supply-chain` group)."""

import datetime
import re
import tomllib
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SECURITY = ROOT / "security"
MAX_DAYS = 90
TODAY = datetime.date.today()


def check(where: str, entry: dict, start: datetime.date | None, expires: datetime.date):
    assert entry.get("reason") or entry.get("statement"), f"{where}: no reason"
    assert expires >= TODAY, f"{where}: expired {expires}; review it (renew with a new date, or fix the finding)"
    first = start or TODAY
    assert (expires - first).days <= MAX_DAYS, f"{where}: expires {(expires - first).days} days after {first}, over {MAX_DAYS}"


def test_pip_audit_ignores():
    entries = tomllib.loads((SECURITY / "pip-audit-ignore.toml").read_text()).get("ignore", [])
    for e in entries:
        where = f"pip-audit-ignore.toml {e.get('id')}"
        for field in ("id", "package", "reason", "accepted_by", "date", "expires"):
            assert e.get(field), f"{where}: no {field}"
        check(where, e, datetime.date.fromisoformat(str(e["date"])), datetime.date.fromisoformat(str(e["expires"])))


def test_trivy_ignores():
    doc = yaml.safe_load((SECURITY / "trivyignore.yaml").read_text()) or {}
    for kind in ("vulnerabilities", "misconfigurations", "secrets", "licenses"):
        for e in doc.get(kind) or []:
            where = f"trivyignore.yaml {e.get('id')}"
            assert e.get("id") and e.get("statement"), f"{where}: an id and a statement (the reason, who, when)"
            assert e.get("expired_at"), f"{where}: no expired_at"
            check(where, e, None, datetime.date.fromisoformat(str(e["expired_at"])[:10]))


def gitleaks_allowlists() -> list[dict]:
    """Each [[allowlists]] block with the `# key: value` comments above it."""
    blocks, fields = [], {}
    for line in (SECURITY / "gitleaks.toml").read_text().splitlines():
        m = re.match(r"#\s*(id|reason|accepted_by|date|expires):\s*(.+)$", line)
        if m:
            fields[m.group(1)] = m.group(2).strip()
        elif line.strip() == "[[allowlists]]":
            blocks.append(fields)
            fields = {}
    return blocks


def test_gitleaks_allowlists():
    config = tomllib.loads((SECURITY / "gitleaks.toml").read_text())
    blocks = gitleaks_allowlists()
    assert len(blocks) == len(config.get("allowlists", [])), "an allowlist without its fields above it"
    assert config["extend"]["useDefault"] is True  # the default rules stay on
    for fields, allow in zip(blocks, config.get("allowlists", [])):
        where = f"gitleaks.toml {fields.get('id')}"
        for field in ("id", "reason", "accepted_by", "date", "expires"):
            assert fields.get(field), f"{where}: no {field}"
        assert allow.get("description") == fields["id"], f"{where}: the description names the id"
        assert allow.get("regexTarget") == "secret" and all(r.startswith("^") and r.endswith("$") for r in allow["regexes"]), \
            f"{where}: allowed by the exact value, never a path or a pattern a real secret could match"
        check(where, fields, datetime.date.fromisoformat(fields["date"]), datetime.date.fromisoformat(fields["expires"]))


def test_zap_alert_filters():
    """security/zap-alert-filters.yaml (M5-04 piece 4): each filter names its rule and the risk it becomes."""
    for e in (yaml.safe_load((SECURITY / "zap-alert-filters.yaml").read_text()) or {}).get("filters") or []:
        where = f"zap-alert-filters.yaml {e.get('ruleId')}"
        for field in ("ruleId", "newRisk", "reason", "accepted_by", "date", "expires"):
            assert e.get(field), f"{where}: no {field}"
        assert e["newRisk"] in ("False Positive", "Info", "Low", "Medium"), f"{where}: newRisk {e['newRisk']!r}"
        check(where, e, datetime.date.fromisoformat(str(e["date"])), datetime.date.fromisoformat(str(e["expires"])))


def test_semgrep_baselines():
    """security/semgrep-baseline.toml and Enterprise's ee/semgrep-baseline.toml (M5-44; scripts/scan-semgrep.py): each
    entry names its rule and severity, a reason, who and when, and an expiry; each place a path and a fingerprint; the
    Community file names no Enterprise path, Enterprise's nothing else."""
    files = [(SECURITY / "semgrep-baseline.toml", False), (ROOT / "ee/semgrep-baseline.toml", True)]
    for path, enterprise in files:
        if not path.exists():  # the Community export leaves ee/ out
            assert enterprise and not (ROOT / "ee").exists(), path
            continue
        for e in tomllib.loads(path.read_text()).get("accept", []):
            where = f"{path.name} {e.get('rule')}"
            for field in ("rule", "severity", "reason", "accepted_by", "date", "expires", "at"):
                assert e.get(field), f"{where}: no {field}"
            assert e["severity"] in ("ERROR", "WARNING", "INFO"), where
            check(where, e, e["date"], e["expires"])
            for place in e["at"]:
                assert set(place) == {"path", "match"} and re.fullmatch(r"[0-9a-f]{16}", place["match"]), (where, place)
                assert place["path"].startswith("ee/") == enterprise, (where, place["path"])
                if (ROOT / "ee").exists():  # the export removes some of the paths (site/, its own scripts)
                    assert (ROOT / place["path"]).is_file(), (where, place["path"])


@pytest.mark.parametrize("days,fails", [(10, False), (91, True)])
def test_the_ninety_day_rule(days, fails):
    entry = {"reason": "x"}
    if fails:
        with pytest.raises(AssertionError, match="over 90"):
            check("probe", entry, TODAY, TODAY + datetime.timedelta(days=days))
    else:
        check("probe", entry, TODAY, TODAY + datetime.timedelta(days=days))


def test_an_expired_entry_fails():
    with pytest.raises(AssertionError, match="expired"):
        check("probe", {"reason": "x"}, TODAY - datetime.timedelta(days=30), TODAY - datetime.timedelta(days=1))
