#!/usr/bin/env python3
"""The ZAP scan covers at least the frozen surface (roadmap M5-04 piece 4, design section 5): the running server's
`/openapi.json`, which ZAP imports, holds every stable operation in `docs/openapi-stable.json` (M6-01). Exit 1 and the
missing operations otherwise, so the scan can never cover less than the routes 1.x promises.

    RECEIPTDB_API_KEY=... scripts/check-zap-surface.py http://localhost:8321

The document is fetched with the key: Enterprise serves it to a key holder only.
"""

import json
import os
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def operations(doc: dict) -> set[tuple[str, str]]:
    return {(m.upper(), p) for p, ops in doc.get("paths", {}).items() for m in ops if not m.startswith("x-")}


def missing(live: dict, frozen: dict) -> list[tuple[str, str]]:
    return sorted(operations(frozen) - operations(live))


def main() -> int:
    base = sys.argv[1].rstrip("/")
    request = urllib.request.Request(base + "/openapi.json", headers={"Authorization": f"Bearer {os.environ['RECEIPTDB_API_KEY']}"})
    live = json.load(urllib.request.urlopen(request, timeout=30))
    frozen = json.loads((ROOT / "docs/openapi-stable.json").read_text())
    gone = missing(live, frozen)
    for method, path in gone:
        print(f"check-zap-surface: {method} {path} is stable but not in the served document")
    print(f"check-zap-surface: the served document has {len(operations(live))} operations, "
          f"{len(operations(frozen)) - len(gone)} of the {len(operations(frozen))} stable ones")
    return 1 if gone else 0


if __name__ == "__main__":
    sys.exit(main())
