#!/usr/bin/env bash
# The ZAP scan of a running ReceiptDB server (roadmap M5-04 piece 4, design section 5).
#   RECEIPTDB_API_KEY=... [SERVER_LOG=server.log] scripts/zap-scan.sh http://localhost:8321 SEED.json OUT_DIR
# SEED.json is scripts/zap-seed.py's output. Builds the plan (scripts/zap_plan.py) with the seeded requests and the
# filters in force, runs the pinned ZAP image (--network host on Linux; on macOS the target's localhost becomes
# host.docker.internal), takes the API key out of the reports, and exits 1 on a High left after the accepted filters.
# With SERVER_LOG (the server's own log), it also exits 1 unless the scan reached every operation in the served document
# past authentication and every seeded request was answered (FD-1): a scan that reached nothing raises no alert.
set -euo pipefail
TARGET=${1:?the server base URL}
SEED=${2:?the seed JSON}
OUT=${3:?a directory for the reports}
: "${RECEIPTDB_API_KEY:?the server API key}"
ZAP=ghcr.io/zaproxy/zaproxy@sha256:030d3df57735dacbb83464854758e674dd9ad01d79d12a129a8e58b1fd384238  # 2.17.0
cd "$(dirname "$0")/.."
# The scan writes: it erases, retracts and provisions on the target with the key given, so only a local server, unless
# ZAP_SCAN_ANY_TARGET=1 says otherwise (FD-9).
case "$(python3 -c 'import sys,urllib.parse;print(urllib.parse.urlsplit(sys.argv[1]).hostname or "")' "$TARGET")" in
  localhost|127.0.0.1|::1|host.docker.internal) ;;
  *) [ "${ZAP_SCAN_ANY_TARGET:-}" = 1 ] || { echo "zap-scan: $TARGET isn't a local server (ZAP_SCAN_ANY_TARGET=1 to scan it anyway)" >&2; exit 2; } ;;
esac
NET=(--network host)
if [ "$(uname)" = Darwin ]; then NET=(); fi
umask 077  # the plan and the seed hold the credentials: readable by this user only (FD-8)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/zap-scan.XXXXXX")  # named, and under TMPDIR on macOS too
trap 'rm -rf "$WORK"' EXIT  # the plan holds the credentials: gone however the run ends (FD-11)
mkdir -p "$OUT" "$WORK/out" "$WORK/home"
python3 scripts/zap_plan.py build "$SEED" "$TARGET" "$WORK/plan.yaml"
status=0
START=0
if [ -n "${SERVER_LOG:-}" ]; then START=$(wc -c < "$SERVER_LOG" | tr -d ' '); fi  # the log from here is ZAP's alone
chmod 600 "$SEED"  # it holds the seed's scoped credentials (FD-8)
# the container runs as this user, with its home and ZAP's directory inside the private work directory, so nothing
# there needs to be readable by anyone else (FD-8)
# ZAP prints each job's parameters, the credentials among them, so its output goes through the redaction too (FD-15);
# under pipefail the pipeline's status is ZAP's unless the redaction itself fails
docker run --rm ${NET[@]+"${NET[@]}"} --user "$(id -u):$(id -g)" -e HOME=/zap/wrk/home -v "$WORK:/zap/wrk:rw" "$ZAP" \
  zap.sh -Xmx"${ZAP_HEAP:-1536m}" -dir /zap/wrk/zaphome -cmd -autorun /zap/wrk/plan.yaml 2>&1 \
  | python3 scripts/zap_plan.py redact-stream "$SEED" || status=$?
cp -R "$WORK/out/." "$OUT/"
cp "$WORK/openapi.json" "$OUT/openapi.json"  # what ZAP imported, kept with the reports
rm -rf "$WORK"
python3 scripts/zap_plan.py redact "$OUT" "$SEED"  # ZAP's SARIF carries each alert's request headers (FD-4)
echo "zap-scan: ZAP exit $status, reports in $OUT"
if [ -n "${SERVER_LOG:-}" ]; then
  python3 scripts/zap_plan.py coverage "$SERVER_LOG" "$OUT/openapi.json" "$SEED" "$START" || { [ "$status" -ne 0 ] || status=1; }
fi
exit $status
