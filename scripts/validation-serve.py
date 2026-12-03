"""Serve ReceiptDB Enterprise for a live validation pass (M4-04, internal/validation/) under a throwaway licence key, as
`ee/tests` do: issuing a real licence needs the signing key, which a session never handles. Everything else is the
server `receipt serve` runs (`create_app`, the Enterprise install, uvicorn), configured from the environment.

    set -a; . ~/.config/counterfoil/validation.env; set +a
    RECEIPTDB_OIDC_ISSUER=... RECEIPTDB_OIDC_CLIENT_ID=... python scripts/validation-serve.py [--port 8321] [--schema S]

Never for anything but a validation pass on localhost: the licence it makes is valid for a day and only in this process.
"""

import argparse
import base64
import os
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8321)
    ap.add_argument("--schema", default="receipt_validation_serve")
    a = ap.parse_args()
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    sys.path.insert(0, str(ROOT / "ee" / "tools"))
    from issue_license import issue

    import receiptdb_ee.license as lic
    key = Ed25519PrivateKey.generate()
    lic.PUBLIC_KEY_B64 = base64.urlsafe_b64encode(key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw)).rstrip(b"=").decode()
    os.environ["RECEIPTDB_LICENSE"] = issue(key, "Live validation", (date.today() + timedelta(days=1)).isoformat(),
                                            sorted(lic.FEATURES))
    import uvicorn

    from receiptdb.server import create_app
    uvicorn.run(create_app(schema=a.schema), host="127.0.0.1", port=a.port, log_config=None, access_log=False)


if __name__ == "__main__":
    main()
