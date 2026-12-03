"""RC1 security review (2026-11-30), the deployment half: the clients, the CLI's redaction, the chart, the kit and the
release workflow. Each probe asserts the safe behaviour, so it fails until its finding is fixed. No database."""

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy" / "helm" / "receiptdb"


def _paths(call) -> list[str]:
    """The request paths (with query) a client call sends, through a transport that answers every route."""
    httpx = pytest.importorskip("httpx")
    from receiptdb.client import ReceiptClient

    seen: list[str] = []

    def handler(request):
        seen.append(request.url.raw_path.decode())
        return httpx.Response(200, json={"results": [], "history": [], "tree": "", "id": "x", "records": [], "verdicts": []})

    call(ReceiptClient(http=httpx.Client(base_url="http://rdb.test", transport=httpx.MockTransport(handler))))
    return seen


@pytest.mark.parametrize("user_id", ["a/../victim", "victim?", "victim#", "victim/forget?x="])
def test_python_client_keeps_a_user_id_inside_its_path_segment(user_id):
    """An application user whose ID the application doesn't constrain must not reach another user's memories: the ID
    is one path segment, percent-encoded, as the TypeScript client sends it (`encodeURIComponent`). An ID with a `..`
    segment is refused instead (the fix's read, 2026-12-01: a proxy that decodes `%2F` before it resolves dots would
    send `a%2F..%2Fvictim` on as the victim's route)."""
    for call in (lambda c: c.memory_all(user_id), lambda c: c.memory_forget(user_id)):
        if ".." in user_id.split("/"):
            with pytest.raises(ValueError):
                _paths(call)
            continue
        [path] = _paths(call)
        assert "victim" not in path.split("?")[0].split("/")[4:5], f"{user_id!r} was sent as {path}: the victim's own route"
        segments = path.split("?")[0].split("/")
        assert segments[:4] == ["", "v1", "memory", "users"] and len(segments) in (5, 6), path
        assert "?" not in path and "%2F" in path.upper() or "%3F" in path.upper() or "%23" in path, path


def test_python_client_keeps_a_record_id_inside_its_path_segment():
    """The same for every ID a route takes in its path: `../../erase`-shaped IDs stay one segment."""
    for call in (lambda c: c.get("../holds"), lambda c: c.history("x/../../holds"), lambda c: c.memory_history("../users/victim")):
        with pytest.raises(ValueError):  # refused, not sent encoded: see the test above
            _paths(call)
    for call in (lambda c: c.get("a/holds"), lambda c: c.history("x/y/holds")):
        [path] = _paths(call)
        assert "%2F" in path.upper() and not path.startswith("/v1/holds") and len(path.split("/")) in (4, 5), path


def test_redact_dsn_hides_a_quoted_password_whole():
    """libpq's key-value form escapes a quote inside a quoted value with a backslash: `receipt config check` prints
    the DSN "redacted", and must not print the password's tail."""
    from receiptdb.config import redact_dsn

    shown = redact_dsn(r"host=db user=receipt password='it\'s-a-secret-tail' dbname=receipt")
    assert "secret-tail" not in shown, shown
    assert "dbname=receipt" in shown


def _render(*sets: str) -> list[dict]:
    yaml = pytest.importorskip("yaml")
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    args = [a for s in sets for a in ("--set", s)]
    out = subprocess.run(["helm", "template", "t", str(CHART), *args], check=True, capture_output=True, text=True).stdout
    return [d for d in yaml.safe_load_all(out) if d]


def _pod_specs(docs: list[dict]):
    for d in docs:
        spec = d.get("spec", {})
        if d["kind"] == "CronJob":
            spec = spec["jobTemplate"]["spec"]
        pod = spec.get("template", {}).get("spec")
        if pod:
            yield f"{d['kind']}/{d['metadata']['name']}", pod


def test_chart_pods_mount_no_service_account_token_by_default():
    """Community's pods never call the Kubernetes API: the default render shouldn't hand each container the
    namespace's service-account token (Vault's Kubernetes auth, Enterprise, turns it on with its service account)."""
    for name, pod in _pod_specs(_render()):
        assert pod.get("automountServiceAccountToken") is False, f"{name} mounts the service account's token"


def test_chart_containers_have_a_read_only_root():
    for name, pod in _pod_specs(_render()):
        for c in pod.get("initContainers", []) + pod["containers"]:
            assert c["securityContext"].get("readOnlyRootFilesystem") is True, f"{name}/{c['name']}: a writable root filesystem"


def test_kit_and_chart_pin_third_party_images_by_digest():
    """The Dockerfile's bases are pinned by digest; the images the kit and the chart pull beside ReceiptDB's are not."""
    kit = (ROOT / "deploy" / "quickstart" / "docker-compose.yml").read_text()
    assert "pgvector/pgvector:pg17@sha256:" in kit, "the kit's PostgreSQL image is a floating tag"
    [presidio] = [pod for name, pod in _pod_specs(_render("pii.analyzer.enabled=true")) if name.endswith("-presidio")]
    assert "@sha256:" in presidio["containers"][0]["image"], presidio["containers"][0]["image"]


def test_release_jobs_that_publish_nothing_hold_a_read_only_token():
    """The Community release workflow's `verify` and `test` jobs run the repository's code and the dev dependencies:
    they shouldn't inherit the workflow's `contents: write` and `packages: write`."""
    yaml = pytest.importorskip("yaml")
    workflow = yaml.safe_load((ROOT / "scripts" / "community" / "release.yml").read_text())
    top = workflow.get("permissions", {})
    for job in ("verify", "test"):
        held = workflow["jobs"][job].get("permissions", top)
        assert "write" not in held.values(), f"{job} holds {held}"
