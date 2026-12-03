#!/usr/bin/env bash
# Trivy (roadmap M5-04 piece 3, design section 4): an image, or the lock as a second database beside pip-audit's.
#   scripts/scan-trivy.sh image receiptdb       # exit 1 on a High or Critical with a fix (Debian or Python)
#   scripts/scan-trivy.sh fs-runtime            # the lock's runtime set, what the images ship (scripts/audit-deps.py's)
#   scripts/scan-trivy.sh fs uv.lock            # the whole lock (every set; dev and CI tools included)
# Medium and below, and anything without a fix, are reported, not failed; the remedy for an image's Debian finding is a
# base-digest bump (Dependabot proposes it). Accepted findings are security/trivyignore.yaml's (a reason and an
# expiry each). The pinned image under Docker; its database cached in ~/.cache/trivy between runs on one machine.
set -euo pipefail
MODE=${1:?image, fs or fs-runtime}; TARGET=${2:-}
[ "$MODE" = fs-runtime ] || [ -n "$TARGET" ] || { echo "an image or a path" >&2; exit 2; }
TRIVY=aquasec/trivy@sha256:af6acf9a6b85dfe389a1941505c0ce9efef52a4719635e1a962f022a3d855daa  # 0.75.0
cd "$(dirname "$0")/.."
CACHE=${TRIVY_CACHE:-$HOME/.cache/trivy}; mkdir -p "$CACHE"
args=(--scanners vuln --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1 --ignorefile /repo/security/trivyignore.yaml)
case "$MODE" in
  image) docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v "$CACHE:/root/.cache/trivy" -v "$PWD:/repo:ro" \
           "$TRIVY" image "${args[@]}" "$TARGET" ;;
  fs) docker run --rm -v "$CACHE:/root/.cache/trivy" -v "$PWD:/repo:ro" "$TRIVY" fs "${args[@]}" "/repo/$TARGET" ;;
  fs-runtime)  # the blocking rule by set (EZ-4): a fixable High in a dev or CI tool isn't what ships; pip-audit warns on those
    tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
    python3 scripts/audit-deps.py --export-runtime "$tmp/requirements.txt"
    docker run --rm -v "$CACHE:/root/.cache/trivy" -v "$PWD:/repo:ro" -v "$tmp:/scan:ro" "$TRIVY" fs "${args[@]}" /scan ;;
  *) echo "image, fs or fs-runtime" >&2; exit 2 ;;
esac
