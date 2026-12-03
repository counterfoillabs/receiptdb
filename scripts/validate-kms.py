"""Validate the Enterprise master key against a live KMS (the account each provider needs is the maintainers' setup). Azure Key Vault
for now; AWS and Google Cloud when their accounts exist. Usage, with the env file loaded (`set -a; .
~/.config/counterfoil/validation.env; set +a`) and `az login` as the admin identity:

    python scripts/validate-kms.py --provider azure [--checks 1,3,4,5,6,7] [--out azure-key-vault-<date>.json]

The server decrypts the master key once at start, so each check is a start: a child process builds the app the way
`receipt serve` does (`create_app`, the Enterprise install, `master_key_from_env`) against a schema of its own on the
local Postgres (`make up`). The child runs under a throwaway licence key (as `ee/tests` do), since issuing a real
licence needs the signing key; everything on the Azure side is real. The checks, as kms.md numbers them:
  1. start: a record about a data subject written sealed, then read back at the next start (`master_key_check`);
  2. permission denied: the runtime identity's role removed, timed until a start is refused, restored (`--runtime`);
  3. a key disabled, then deleted: the start fails with the provider's error, not a fallback (a throwaway key);
     an expired key and one not yet valid still start (Key Vault applies those dates to encrypt and wrap only);
  4. a wrong key ID, a ciphertext that isn't one, a ciphertext from another key;
  5. outage at start: the vault refused (a dead proxy) and blackholed (a proxy that never answers), timed: the
     blackholed start fails within RECEIPTDB_MASTER_KEY_STARTUP_SECONDS (BN-1);
  6. after start: the running server keeps writing and reading with Key Vault unreachable, and makes no KMS call;
  7. rotation: the old ciphertext under the old version, the new version, and an unversioned key ID.
Checks 3, 4 and 7 create a throwaway key `receiptdb-check-<run>` in the vault, wrap a key with it, and delete and purge
it at the end. The evidence names no secret, vault, tenant, subscription or key version (`redact`).
Exit code 0 when every check run passed.
"""

import argparse
import base64
import json
import os
import platform
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "receipt_kms_validation"
ALGORITHM = "RSA-OAEP-256"  # RECEIPTDB_MASTER_KEY_AZURE_ALGORITHM's default
SUBJECT = "alice@example.com"
WINDOW = 30  # RECEIPTDB_MASTER_KEY_STARTUP_SECONDS for check 5 (its default)


def redact(text: str) -> str:
    """No vault, tenant, subscription, key version or account in the evidence."""
    text = re.sub(r"https://[a-z0-9-]+\.vault\.azure\.net", "https://<vault>.vault.azure.net", text)
    text = re.sub(r"([A-Za-z0-9-]+)/[0-9a-f]{32}\b", r"\1/<version>", text)
    text = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<id>", text)
    text = re.sub(r"[\w.+-]+@[\w-]+\.onmicrosoft\.com", "<user>", text)
    text = re.sub(r"receiptdb-val-[0-9a-f]+", "<vault>", text)
    return text[:600]


def redact_all(text: str) -> str:
    """`redact` over the whole evidence file, without its length cap."""
    for pattern, repl in ((r"https://[a-z0-9-]+\.vault\.azure\.net", "https://<vault>.vault.azure.net"),
                          (r"([A-Za-z0-9-]+)/[0-9a-f]{32}\b", r"\1/<version>"),
                          (r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<id>"),
                          (r"[\w.+-]+@[\w-]+\.onmicrosoft\.com", "<user>"), (r"receiptdb-val-[0-9a-f]+", "<vault>")):
        text = re.sub(pattern, repl, text)
    return text


# -- the child: one start of the server

def child(mode: str) -> None:
    """Build the app as `receipt serve` does and report as one JSON line. `write` writes a sealed record about a
    data subject; `read` reads it back; `hold` writes and reads with Key Vault made unreachable after the start."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    sys.path.insert(0, str(ROOT / "ee" / "tools"))
    from issue_license import issue

    import receiptdb_ee.license as lic
    key = Ed25519PrivateKey.generate()
    lic.PUBLIC_KEY_B64 = base64.urlsafe_b64encode(key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw)).rstrip(b"=").decode()
    os.environ["RECEIPTDB_LICENSE"] = issue(key, "KMS validation", (date.today() + timedelta(days=1)).isoformat(),
                                            sorted(lic.FEATURES))
    schema = os.environ["KMS_VALIDATION_SCHEMA"]
    out: dict = {"mode": mode}
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    t0 = time.monotonic()
    try:
        app = create_app(schema=schema, api_key="validation")
    except BaseException as e:  # noqa: BLE001  (the start's failure is the result)
        out.update(ok=False, seconds=round(time.monotonic() - t0, 2), error=type(e).__name__,
                   one_line=any(c.__name__ == "LicenseError" for c in type(e).__mro__), message=redact(str(e)))
        print(json.dumps(out))
        return
    out["start_seconds"] = round(time.monotonic() - t0, 2)
    h = {"authorization": "Bearer validation"}
    with TestClient(app) as c:
        if mode == "hold":
            calls = []
            from azure.core.pipeline.transport import RequestsTransport
            send = RequestsTransport.send

            def counted(self, request, **kw):
                calls.append(request.url)
                return send(self, request, **kw)
            RequestsTransport.send = counted
            os.environ["HTTPS_PROXY"] = os.environ["HTTP_PROXY"] = "http://127.0.0.1:9"  # Key Vault unreachable now
            os.environ["NO_PROXY"] = "127.0.0.1,localhost,testserver"
        if mode in ("write", "hold"):
            r = c.post("/v1/sources", headers=h, json={"uri": f"hr://kms/{mode}/{time.time_ns()}", "text": "about alice",
                                                       "labels": {"trust": "verified", "license": "internal",
                                                                  "subjects": [SUBJECT]}})
            out["write_status"] = r.status_code
            rid = r.json().get("id")
            from receiptdb import Ledger
            led = Ledger.connect(schema=schema)
            out["sealed"] = led.conn.execute("SELECT payload FROM records WHERE id = %s",
                                             (rid,)).fetchone()["payload"].startswith("enc:")
            led.close()
            Path(os.environ["KMS_VALIDATION_RID"]).write_text(rid)
        rid = Path(os.environ["KMS_VALIDATION_RID"]).read_text()
        r = c.get(f"/v1/records/{rid}", headers=h)
        out["read_status"] = r.status_code
        out["read_back"] = r.status_code == 200 and r.json().get("payload") == "about alice"
        if mode == "hold":
            out["kms_calls_after_start"] = len(calls)
            try:  # the control: a deliberate Key Vault call is counted, and fails behind the dead proxy
                from azure.identity import DefaultAzureCredential
                from azure.keyvault.keys.crypto import CryptographyClient
                CryptographyClient(os.environ["RECEIPTDB_MASTER_KEY_AZURE_KEY_ID"], DefaultAzureCredential(),
                                   retry_total=0).unwrap_key(ALGORITHM, base64.b64decode(
                                       os.environ["RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT"]))
                out["control_call"] = "succeeded (Key Vault was reachable)"
            except Exception as e:  # noqa: BLE001
                out["control_call"] = f"failed: {type(e).__name__}"
            out["control_counted"] = len(calls) > out["kms_calls_after_start"]
    out["ok"] = out.get("read_back", False) and out.get("sealed", True) and out.get("write_status", 200) == 200
    print(json.dumps(out))


# -- the parent

def start(env: dict, mode: str = "read", schema: str = SCHEMA, timeout: int = 900) -> dict:
    full = {**os.environ, **env, "KMS_VALIDATION_SCHEMA": schema,
            "KMS_VALIDATION_RID": str(Path(os.environ.get("TMPDIR", "/tmp")) / f"kms-validation-{schema}.rid")}
    full = {k: v for k, v in full.items() if v is not None}
    t0 = time.monotonic()
    try:
        p = subprocess.run([sys.executable, __file__, "--child", mode], env=full, capture_output=True, text=True,
                           timeout=timeout, cwd=ROOT)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "timeout", "seconds": timeout, "message": f"no answer in {timeout} s"}
    lines = [ln for ln in p.stdout.splitlines() if ln.startswith("{")]
    if not lines:
        return {"ok": False, "error": "crash", "message": redact(p.stderr[-600:])}
    r = json.loads(lines[-1])
    r.setdefault("seconds", round(time.monotonic() - t0, 2))
    return r


def az(*args: str) -> str:
    p = subprocess.run(["az", *args], capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(redact(p.stderr.strip()))
    return p.stdout.strip()


def wrap(key_id: str) -> tuple[str, bytes]:
    """The wrap step kms.md asks to record: 32 random bytes wrapped by the Key Vault key (as the admin identity),
    base64. Returns the ciphertext and the plaintext (kept in memory for the round-trip check only)."""
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.keys.crypto import CryptographyClient
    plaintext = os.urandom(32)
    from azure.keyvault.keys.crypto import KeyWrapAlgorithm
    wrapped = CryptographyClient(key_id, DefaultAzureCredential()).wrap_key(KeyWrapAlgorithm.rsa_oaep_256,
                                                                          plaintext).encrypted_key
    return base64.b64encode(wrapped).decode(), plaintext


class Blackhole:
    """A proxy that accepts the connection and never answers."""
    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.port = self.sock.getsockname()[1]
        self.held = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                self.held.append(self.sock.accept()[0])
            except OSError:
                return


def drop(schema: str) -> None:
    import psycopg
    from psycopg import sql

    from receiptdb import config
    with psycopg.connect(config.get("RECEIPTDB_DSN"), autocommit=True) as c:
        c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--provider", choices=["azure"], default="azure")
    ap.add_argument("--checks", default="1,3,4,5,6,7")
    ap.add_argument("--out")
    ap.add_argument("--runtime", action="store_true",
                    help="start as the runtime identity (AZURE_KMS_RUNTIME_CLIENT_ID, AZURE_KMS_RUNTIME_SECRET, "
                         "ENTRA_TENANT_ID), which holds only unwrap on the master key; checks 1, 2, 5 and 6")
    ap.add_argument("--child")
    a = ap.parse_args()
    if a.child:
        child(a.child)
        return 0
    checks = {int(c) for c in a.checks.split(",")}
    if checks & {4, 5} and 1 not in checks:  # the schema is dropped first: 4's master_key_check row and 5's recovery
        sys.exit("checks 4 and 5 start against the ledger check 1 writes: include check 1")  # need its ledger
    if a.runtime and checks & {3, 4, 7}:
        sys.exit("checks 3, 4 and 7 use a throwaway key the runtime identity has no role on: run them without --runtime")
    key_id = os.environ["RECEIPTDB_MASTER_KEY_AZURE_KEY_ID"]
    ciphertext = os.environ["RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT"]
    vault = urllib.parse.urlparse(key_id).hostname.split(".")[0]
    fallback = base64.urlsafe_b64encode(b"f" * 32).decode()  # set alongside each failing start: it must not be used
    main_env = {"RECEIPTDB_MASTER_KEY_AZURE_KEY_ID": key_id, "RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT": ciphertext}
    for name in ("RECEIPTDB_MASTER_KEY", "RECEIPTDB_MASTER_KEY_FILE", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET",
                 "HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"):
        os.environ.pop(name, None)
    if a.runtime:  # EnvironmentCredential, first in DefaultAzureCredential's chain: the service principal, not az
        main_env.update(AZURE_CLIENT_ID=os.environ["AZURE_KMS_RUNTIME_CLIENT_ID"],
                        AZURE_CLIENT_SECRET=os.environ["AZURE_KMS_RUNTIME_SECRET"],
                        AZURE_TENANT_ID=os.environ["ENTRA_TENANT_ID"])
    import azure.keyvault.keys
    report: dict = {"date": date.today().isoformat(), "provider": "azure-key-vault",
                    # `-dirty` when the run's code isn't committed yet (BO-3): the commit alone wouldn't reproduce it
                    "commit": subprocess.run(["git", "describe", "--always", "--dirty"], capture_output=True, text=True,
                                             cwd=ROOT).stdout.strip(),
                    "python": platform.python_version(), "azure-keyvault-keys": azure.keyvault.keys.__version__,
                    "identity": ("a service principal holding only Microsoft.KeyVault/vaults/keys/unwrap/action on the "
                                 "key (a custom role), through EnvironmentCredential" if a.runtime else
                                 "the admin's Azure CLI sign-in (DefaultAzureCredential's AzureCliCredential)"),
                    "key": "RSA 2048, wrap/unwrap only, versioned key ID", "algorithm": ALGORITHM, "checks": {}}
    res = report["checks"]

    def record(name, result, passed):
        result["passed"] = bool(passed)
        res[name] = result
        print(f"{'PASS' if passed else 'FAIL'} {name}: {json.dumps(result)[:300]}", flush=True)

    for s in (SCHEMA, SCHEMA + "_check"):
        drop(s)
    if 1 in checks:
        w = start(main_env, "write")
        r = start(main_env, "read")
        record("1 start: sealed write, then read back at the next start", {"write": w, "next_start": r},
               w.get("ok") and w.get("sealed") and r.get("ok"))
    if 2 in checks:
        if not a.runtime:
            sys.exit("check 2 removes the runtime identity's role: run it with --runtime")
        scope = az("keyvault", "show", "-n", vault, "--query", "id", "-o", "tsv") + "/keys/" + key_id.split("/keys/")[1].split("/")[0]
        sp = az("ad", "sp", "show", "--id", main_env["AZURE_CLIENT_ID"], "--query", "id", "-o", "tsv")
        role = ["--assignee-object-id", sp, "--assignee-principal-type", "ServicePrincipal", "--role",
                "ReceiptDB Key Unwrap (validation)", "--scope", scope]
        rows2 = {"with the role": start(main_env)}

        def until(want_ok: bool, limit: int = 1200) -> dict:
            t0, tries = time.monotonic(), 0
            while True:
                r, tries = start({**main_env, "RECEIPTDB_MASTER_KEY": fallback}), tries + 1
                if bool(r.get("ok")) == want_ok or time.monotonic() - t0 > limit:
                    return {**r, "after_seconds": round(time.monotonic() - t0), "starts": tries}
                time.sleep(15)
        az("role", "assignment", "delete", "--assignee", sp, "--role", "ReceiptDB Key Unwrap (validation)",
           "--scope", scope)
        try:
            rows2["role removed: first refused start"] = until(False)
        finally:
            az("role", "assignment", "create", *role, "-o", "none")
        rows2["role restored: first start that works"] = until(True)
        record("2 permission denied: the role removed, the start refused (fallback unused); restored, it works", rows2,
               rows2["with the role"].get("ok") and not rows2["role removed: first refused start"].get("ok")
               and rows2["role restored: first start that works"].get("ok"))
    check_key, check_id = f"receiptdb-check-{os.getpid()}", None
    try:
        if checks & {3, 4, 7}:
            check_id = az("keyvault", "key", "create", "--vault-name", vault, "--name", check_key, "--kty", "RSA",
                          "--size", "2048", "--ops", "wrapKey", "unwrapKey", "--tags", "receiptdb-validation=1",
                          "--query", "key.kid", "-o", "tsv")
            check_ct, plain = wrap(check_id)
            from azure.identity import DefaultAzureCredential
            from azure.keyvault.keys.crypto import CryptographyClient
            back = CryptographyClient(check_id, DefaultAzureCredential()).unwrap_key(
                ALGORITHM, base64.b64decode(check_ct)).key
            report["wrap_step"] = {"round_trip": back == plain, "bytes": len(base64.b64decode(check_ct))}
            check_env = {"RECEIPTDB_MASTER_KEY_AZURE_KEY_ID": check_id, "RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT": check_ct}
            first = start(check_env, "write", SCHEMA + "_check")
            report["check_key_start"] = first
        if 4 in checks:
            gone = re.sub(r"/keys/[^/]+/", "/keys/receiptdb-no-such-key/", key_id)
            junk = base64.b64encode(os.urandom(256)).decode()
            rows = {
                "a key name that doesn't exist": start({**main_env, "RECEIPTDB_MASTER_KEY_AZURE_KEY_ID": gone,
                                                        "RECEIPTDB_MASTER_KEY": fallback}),
                "a ciphertext that isn't one (256 random bytes)": start(
                    {**main_env, "RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT": junk, "RECEIPTDB_MASTER_KEY": fallback}),
                "another key's ciphertext under this key": start(
                    {**main_env, "RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT": check_ct, "RECEIPTDB_MASTER_KEY": fallback}),
                # wrapped with RSA-OAEP-256: Key Vault's answer for another algorithm, which the cause names (BO-2)
                "the right ciphertext, another algorithm (RSA-OAEP)": start(
                    {**main_env, "RECEIPTDB_MASTER_KEY_AZURE_ALGORITHM": "RSA-OAEP", "RECEIPTDB_MASTER_KEY": fallback}),
                "the other key's own master key against this ledger (master_key_check)": start(check_env),
            }
            record("4 wrong key ID or ciphertext: each start refused in one line, the fallback key never used", rows,
                   not any(r.get("ok") for r in rows.values()) and all(r.get("one_line") for r in rows.values()))
        if 3 in checks:
            rows = {}
            az("keyvault", "key", "set-attributes", "--vault-name", vault, "--name", check_key, "--enabled", "false",
               "-o", "none")
            rows["disabled"] = start({**check_env, "RECEIPTDB_MASTER_KEY": fallback}, schema=SCHEMA + "_check")
            az("keyvault", "key", "set-attributes", "--vault-name", vault, "--name", check_key, "--enabled", "true",
               "-o", "none")
            # A key past its expiry or before its activation date still unwraps: Key Vault applies `exp` and `nbf` to
            # encrypt and wrap only (BO-2's question, answered live), so neither stops a start
            az("keyvault", "key", "set-attributes", "--vault-name", vault, "--name", check_key, "--expires",
               "2020-01-01T00:00:00Z", "-o", "none")
            rows["expired"] = start(check_env, schema=SCHEMA + "_check")
            az("keyvault", "key", "set-attributes", "--vault-name", vault, "--name", check_key, "--expires",
               "2099-01-01T00:00:00Z", "--not-before", "2098-01-01T00:00:00Z", "-o", "none")
            rows["not yet valid"] = start(check_env, schema=SCHEMA + "_check")
            az("keyvault", "key", "set-attributes", "--vault-name", vault, "--name", check_key, "--not-before",
               "2020-01-01T00:00:00Z", "-o", "none")
            rows["enabled again"] = start(check_env, schema=SCHEMA + "_check")
        if 7 in checks:
            new_id = az("keyvault", "key", "rotate", "--vault-name", vault, "--name", check_key, "--query", "key.kid",
                        "-o", "tsv")
            unversioned = check_id.rsplit("/", 1)[0]
            rows7 = {
                "old ciphertext, old version's ID": start(check_env, schema=SCHEMA + "_check"),
                "old ciphertext, the new version's ID": start(
                    {**check_env, "RECEIPTDB_MASTER_KEY_AZURE_KEY_ID": new_id}, schema=SCHEMA + "_check"),
                "old ciphertext, the unversioned key ID": start(
                    {**check_env, "RECEIPTDB_MASTER_KEY_AZURE_KEY_ID": unversioned}, schema=SCHEMA + "_check"),
            }
            p = subprocess.run([str(Path(sys.executable).parent / "receipt-ee"), "master-key", "rewrap"],
                               env={**os.environ, **check_env}, capture_output=True, text=True, cwd=ROOT)
            rows7["receipt-ee master-key rewrap"] = {"exit": p.returncode, "message": redact((p.stderr or p.stdout)[-400:])}
            refused7 = [rows7["old ciphertext, the new version's ID"], rows7["old ciphertext, the unversioned key ID"]]
            record("7 rotation: the old version keeps unwrapping, the others refused in one line; the operator's path "
                   "recorded", rows7, rows7["old ciphertext, old version's ID"].get("ok")
                   and not any(r.get("ok") for r in refused7) and all(r.get("one_line") for r in refused7))
        if 3 in checks:
            az("keyvault", "key", "delete", "--vault-name", vault, "--name", check_key, "-o", "none")
            time.sleep(15)
            rows["deleted (soft delete)"] = start({**check_env, "RECEIPTDB_MASTER_KEY": fallback},
                                                  schema=SCHEMA + "_check")
            record("3 key disabled, then deleted: refused in one line naming the key's state, no fallback; an "
                   "expired key and one not yet valid still start", rows,
                   not rows["disabled"].get("ok") and rows["disabled"].get("one_line")
                   and "is disabled or scheduled for deletion" in rows["disabled"].get("message", "")
                   and rows["expired"].get("ok") and rows["not yet valid"].get("ok") and rows["enabled again"].get("ok")
                   and not rows["deleted (soft delete)"].get("ok") and rows["deleted (soft delete)"].get("one_line"))
    finally:
        if check_id:
            try:
                if 3 not in checks:
                    az("keyvault", "key", "delete", "--vault-name", vault, "--name", check_key, "-o", "none")
                for _ in range(20):
                    try:
                        az("keyvault", "key", "purge", "--vault-name", vault, "--name", check_key)
                        report["check_key_purged"] = True
                        break
                    except RuntimeError as e:
                        report["check_key_purged"] = str(e)
                        time.sleep(10)
            except RuntimeError as e:
                report["check_key_purged"] = str(e)
    if 5 in checks:
        no_proxy = "login.microsoftonline.com,management.azure.com,127.0.0.1,localhost"
        refused = start({**main_env, "HTTPS_PROXY": "http://127.0.0.1:9", "NO_PROXY": no_proxy,
                         "RECEIPTDB_MASTER_KEY": fallback})
        hole = Blackhole()
        black = start({**main_env, "HTTPS_PROXY": f"http://127.0.0.1:{hole.port}", "NO_PROXY": no_proxy,
                       "RECEIPTDB_MASTER_KEY": fallback, "RECEIPTDB_MASTER_KEY_STARTUP_SECONDS": str(WINDOW)},
                      timeout=WINDOW + 120)
        black["within_window"] = black.get("seconds", WINDOW + 1e9) <= WINDOW + 2  # the deadline, and a thread's join
        hole.sock.close()
        after = start(main_env)
        record("5 outage at start: refused and blackholed, each start fails in one line, the blackholed within "
               "RECEIPTDB_MASTER_KEY_STARTUP_SECONDS; the next start after works",
               {"refused (connection refused)": refused, "blackholed (no answer)": black, "recovered": after},
               not refused.get("ok") and refused.get("one_line") and not black.get("ok") and black.get("one_line")
               and black["within_window"] and after.get("ok"))
    if 6 in checks:
        h = start(main_env, "hold")
        record("6 after start: writes and reads go on with Key Vault unreachable, no KMS call", h,
               h.get("ok") and h.get("kms_calls_after_start") == 0 and h.get("control_counted")
               and h.get("control_call", "").startswith("failed"))
    for s in (SCHEMA, SCHEMA + "_check"):
        drop(s)
    if a.out:
        Path(a.out).write_text(redact_all(json.dumps(report, indent=2)) + "\n")
    print(json.dumps({k: v["passed"] for k, v in res.items()}, indent=2))
    return 0 if all(v["passed"] for v in res.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
