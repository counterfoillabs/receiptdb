#!/usr/bin/env bash
# The API's smoke calls against a running server, one definition for the quick-start kit's end-to-end test
# (scripts/e2e-quickstart-kit.sh) and the Helm chart's on kind (scripts/kind-smoke.sh, M6-06).
#
#   scripts/smoke-api.sh BASE_URL KEY VERSION          # health, auth, write, search (1 hit), retract, search (none)
#   scripts/smoke-api.sh BASE_URL KEY VERSION keep     # write a second source, wiki://kept, and find it
#   scripts/smoke-api.sh BASE_URL KEY VERSION kept     # the kept source is the only hit; the retracted one is gone
#
# Exits non-zero at the first failure, with a FAIL line on stderr; the caller prints its own logs.
set -euo pipefail
api=$1; key=$2; version=$3; step=${4:-all}
auth=(-H "Authorization: Bearer $key" -H "Content-Type: application/json")
fail() { echo "FAIL: $*" >&2; exit 1; }
first=$(python3 -c 'print([1.0]+[0.0]*7)')
second=$(python3 -c 'print([0.0,1.0]+[0.0]*6)')

write() {  # write URI TEXT VECTOR: a source, one chunk derived from it, the chunk's embedding
  local src chunk
  src=$(curl -sf "${auth[@]}" "$api/v1/sources" \
    -d "{\"uri\":\"$1\",\"text\":\"$2\",\"labels\":{\"trust\":\"verified\",\"license\":\"internal\"}}" \
    | python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])') || fail "put source $1"
  chunk=$(curl -sf "${auth[@]}" "$api/v1/records/batch" \
    -d "{\"items\":[{\"kind\":\"chunk\",\"payload\":\"$2\",\"inputs\":[\"$src\"],\"transform\":\"split@1\"}]}" \
    | python3 -c 'import json,sys;print(json.load(sys.stdin)["ids"][0])') || fail "derive a chunk of $1"
  curl -sf "${auth[@]}" "$api/v1/embeddings" -d "{\"model\":\"e2e@1\",\"items\":[{\"record_id\":\"$chunk\",\"vector\":$3}]}" \
    >/dev/null || fail "embeddings for $1"
}

payloads() {  # payloads VECTOR: the search's hits' payloads, one a line
  curl -sf "${auth[@]}" "$api/v1/search" -d "{\"vector\":$1,\"model\":\"e2e@1\",\"k\":3}" \
    | python3 -c 'import json,sys;[print(h["payload"]) for h in json.load(sys.stdin)["hits"]]' || fail "search"
}

case $step in
  all)
    curl -sf "$api/health" | grep -q "\"version\":\"$version\"" || fail "health does not report $version"
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$api/v1/status")" = 401 ] || fail "no key should be 401"
    [ "$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer wrong' "$api/v1/status")" = 401 ] \
      || fail "a wrong key should be 401"
    write wiki://expenses 'Monitors up to $300.' "$first"
    hits=$(payloads "$first")
    [ "$hits" = 'Monitors up to $300.' ] || fail "search found [$hits], not the one passage"
    curl -sf "${auth[@]}" "$api/v1/retract" -d '{"uri":"wiki://expenses","reason":"e2e"}' | grep -q '"chunk"' \
      || fail "retract"
    hits=$(payloads "$first")
    [ -z "$hits" ] || fail "a retracted passage is still found: [$hits]"
    ;;
  keep)
    write wiki://kept 'Laptops are replaced every three years.' "$second"
    [ "$(payloads "$second")" = 'Laptops are replaced every three years.' ] || fail "the kept passage isn't found"
    ;;
  kept)
    [ "$(payloads "$second")" = 'Laptops are replaced every three years.' ] || fail "the kept passage isn't the one hit"
    [ "$(payloads "$first")" = 'Laptops are replaced every three years.' ] || fail "the retracted passage is found again"
    ;;
  *) fail "unknown step $step (all, keep or kept)" ;;
esac
