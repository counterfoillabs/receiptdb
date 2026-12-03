#!/usr/bin/env bash
# The Helm chart on a kind cluster (M6-06): install from the base commit's chart and image in a namespace enforcing the
# `restricted` Pod Security Standard, smoke-test through the Service and each replica, run the retention CronJob once,
# then `helm upgrade` to this checkout's chart and image with the data kept, and run the head's CronJob once more.
#
#   scripts/kind-smoke.sh [BASE]    # BASE: the commit to upgrade from (CI: the pull request's base; default HEAD^)
#
# Needs Docker (Linux amd64 or macOS arm64); the tools come from scripts/kind-tools.sh, checked by hash. The cluster is
# its own (KIND_CLUSTER, default receiptdb-smoke-<pid>) with its own kubeconfig, deleted at the end (KEEP_CLUSTER=1
# keeps it). Nothing is pushed; the API key and the passwords are made here and never printed. Stops at the first
# failure and prints the cluster's state, the pods not ready and every ReceiptDB container's log.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
bin=$(scripts/kind-tools.sh)
export PATH=$bin:$PATH
# shellcheck source=kind-tools.sh
source scripts/kind-tools.sh --env  # KIND_NODE_IMAGE

base=$(git rev-parse --verify "${1:-HEAD^}^{commit}" 2>/dev/null || true)
if [ -z "$base" ] && [ "${1:-HEAD^}" = "HEAD^" ] && [ "$(git rev-parse --is-shallow-repository)" = false ] \
   && [ "$(git rev-list --parents -n 1 HEAD | wc -w)" -eq 1 ]; then
  base=$(git rev-parse HEAD)  # a repository's first commit (the public repository's first export, GJ-3): nothing to upgrade from
  echo "kind-smoke: HEAD is a root commit; installing it and upgrading to itself"
fi
if [ -z "$base" ]; then git fetch -q --depth 1 origin "${1:?the base commit}"; base=$(git rev-parse --verify "$1^{commit}"); fi
head=$(git rev-parse HEAD)
cluster=${KIND_CLUSTER:-receiptdb-smoke-$$}
ns=receiptdb; release=rdb; app=$release-receiptdb
work=$(mktemp -d)
export KUBECONFIG=$work/kubeconfig
pids=()
cleanup() {
  for p in ${pids[@]+"${pids[@]}"}; do kill "$p" 2>/dev/null || true; done
  if [ "${KEEP_CLUSTER:-0}" != 1 ]; then kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  else echo "kept: kind cluster $cluster (KUBECONFIG=$KUBECONFIG; kind delete cluster --name $cluster)"; fi
  [ "${KEEP_CLUSTER:-0}" = 1 ] || rm -rf "$work"
}
trap cleanup EXIT
log() { echo "== $(date -u +%H:%M:%S) $*"; }
fail() {
  echo "FAIL: $*" >&2
  { kubectl get all -n "$ns"; kubectl get all -n db
    kubectl get events -n "$ns" --sort-by=.lastTimestamp | tail -40
    for p in $(kubectl get pods -n "$ns" -o name); do
      phase=$(kubectl get -n "$ns" "$p" -o jsonpath='{.status.phase}')
      ready=$(kubectl get -n "$ns" "$p" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
      [ "$phase" = Succeeded ] || [ "$ready" = True ] || kubectl describe -n "$ns" "$p"
      kubectl logs -n "$ns" "$p" --all-containers --prefix --tail=80
    done; } >&2 2>&1 || true
  exit 1
}
app_version() { sed -n 's/^appVersion: *"\{0,1\}\([^"]*\)"\{0,1\}$/\1/p' "$1/deploy/helm/receiptdb/Chart.yaml"; }
api_pods() { kubectl get pods -n "$ns" -l app.kubernetes.io/component=api,app.kubernetes.io/instance=$release \
               --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }
forward() {  # forward TARGET PORT: a port-forward in the background, ready when /health answers
  kubectl port-forward -n "$ns" "$1" "$2:8321" >/dev/null 2>&1 &
  pids+=($!)
  for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$2/health" >/dev/null && return 0; sleep 0.5; done
  fail "port-forward to $1 never answered"
}
stop_forwards() { for p in ${pids[@]+"${pids[@]}"}; do kill "$p" 2>/dev/null || true; done; pids=(); }
smoke() { "$root/scripts/smoke-api.sh" "$@" || fail "the API smoke (above) at $1, step ${4:-all}"; }

log "tools: $(kind version) | kubectl $(kubectl version --client -o json | python3 -c 'import json,sys;print(json.load(sys.stdin)["clientVersion"]["gitVersion"])') | helm $(helm version --short) | node $KIND_NODE_IMAGE"
log "base $base, head $head"

# --- the images, from the checkout and the base commit's tree (never pushed); the base's chart beside it
mkdir "$work/base"
git archive "$base" | tar -x -C "$work/base"
docker build -q -t receiptdb:kind-head . >/dev/null
docker build -q -t receiptdb:kind-base "$work/base" >/dev/null
base_version=$(app_version "$work/base"); head_version=$(app_version "$root")
# A base from before M6-06 has no seccomp profile, which `restricted` refuses: it installs under `baseline`, and the
# namespace enforces `restricted` from the upgrade on, so the head's pods are still admitted under it.
base_level=restricted
grep -q 'seccompProfile' "$work/base/deploy/helm/receiptdb/templates/_helpers.tpl" || base_level=baseline
# A base from before M6-06 refuses `--all-tenants` on the Community image, which its index Job and retention CronJob
# pass: it installs without the index Job and its retention isn't run; the upgrade turns the Job back on (the values file,
# not --reuse-values), so the head's hook Job and its CronJob run on the head's image. Both departures go when the base
# is the release tag (the design's item 6).
base_jobs=()
grep -q 'all-tenants needs ReceiptDB Enterprise' "$work/base/receiptdb/cli.py" && base_jobs=(--set indexJob.enabled=false)

# --- the cluster
log "kind cluster $cluster"
kind create cluster --name "$cluster" --image "$KIND_NODE_IMAGE" --wait 120s --kubeconfig "$KUBECONFIG" >/dev/null
for tag in kind-head kind-base; do
  docker save receiptdb:$tag -o "$work/$tag.tar"
  kind load image-archive "$work/$tag.tar" --name "$cluster" >/dev/null
  rm -f "$work/$tag.tar"
done
kubectl create namespace db >/dev/null
kubectl create namespace "$ns" >/dev/null
kubectl label namespace "$ns" pod-security.kubernetes.io/enforce=$base_level pod-security.kubernetes.io/warn=restricted >/dev/null
[ "$base_level" = restricted ] || log "the base predates the chart's seccomp profile: its install enforces baseline, the upgrade restricted"
[ ${#base_jobs[@]} = 0 ] || log "the base refuses --all-tenants on the Community image: installed without its index Job, its retention not run"

# --- PostgreSQL in its own namespace, and the chart's Secret (random, never printed)
pg_password=$(openssl rand -hex 24); key=$(openssl rand -hex 32); token=$(openssl rand -hex 32)
kubectl create secret generic postgres -n db --from-literal=password="$pg_password" >/dev/null
kubectl apply -f tests/kind/postgres.yaml >/dev/null
kubectl rollout status -n db deploy/postgres --timeout 180s >/dev/null || fail "PostgreSQL never became ready"
kubectl create secret generic receiptdb -n "$ns" \
  --from-literal=RECEIPTDB_DSN="postgresql://receipt:$pg_password@postgres.db.svc:5432/receipt" \
  --from-literal=RECEIPTDB_API_KEY="$key" --from-literal=RECEIPTDB_METRICS_TOKEN="$token" \
  --from-literal=RECEIPTDB_SUBJECT_SECRET="$(openssl rand -hex 32)" >/dev/null

# --- scenario 2: the base installs (both replicas ready, the migrate init containers logged, the index hook done)
log "helm install from the base ($base_version)"
helm install "$release" "$work/base/deploy/helm/receiptdb" -n "$ns" -f tests/kind/values.yaml \
  --set image.tag=kind-base ${base_jobs[@]+"${base_jobs[@]}"} --wait --timeout 5m >/dev/null || fail "helm install from the base"
[ "$(kubectl get deploy -n "$ns" "$app" -o jsonpath='{.status.readyReplicas}')" = 2 ] || fail "not both API pods ready"
for p in $(api_pods); do
  out=$(kubectl logs -n "$ns" "$p" -c migrate)
  echo "   $p migrate: $(tail -1 <<<"$out")"
  grep -q "schema receipt is current" <<<"$out" || fail "$p's migrate init container didn't leave the schema current"
done
before=$(api_pods | sort)

# --- scenarios 3 and 4: through the Service, then each replica
forward "svc/$app" 18421
api=http://127.0.0.1:18421
smoke "$api" "$key" "$base_version"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$api/metrics")" = 401 ] || fail "/metrics without the token should be 401"
[ "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" "$api/metrics")" = 200 ] \
  || fail "/metrics with the token should be 200"
smoke "$api" "$key" "$base_version" keep
port=18431
for p in $before; do forward "pod/$p" $port; smoke "http://127.0.0.1:$port" "$key" "$base_version" kept; port=$((port + 1)); done
log "the write, search and retraction through the Service; the kept passage found through each replica"
stop_forwards

# --- scenario 5: the retention CronJob once (its image, Secret, env and command)
retention() {
  kubectl create job -n "$ns" --from="cronjob/$app-retention-complete" "$1" >/dev/null
  kubectl wait -n "$ns" --for=condition=complete "job/$1" --timeout 180s >/dev/null || fail "the retention job $1"
  log "retention CronJob ran: $(kubectl logs -n "$ns" "job/$1" | tail -1)"
}
[ ${#base_jobs[@]} = 0 ] && retention retention-once

# --- scenario 6: the upgrade to the head's chart and image, the data kept; availability logged beside it
kubectl label namespace "$ns" --overwrite pod-security.kubernetes.io/enforce=restricted >/dev/null
( while :; do echo "$(date -u +%H:%M:%S) $(kubectl get deploy -n "$ns" "$app" -o jsonpath='{.status.readyReplicas}/{.status.replicas}' 2>/dev/null)"; sleep 2; done ) > "$work/ready.log" &
pids+=($!)
log "helm upgrade to the head ($head_version)"
helm upgrade "$release" deploy/helm/receiptdb -n "$ns" -f tests/kind/values.yaml --set image.tag=kind-head \
  --set-string "podAnnotations.receiptdb\.io/smoke-revision=$head" --wait --timeout 5m >/dev/null || fail "helm upgrade"
stop_forwards
log "ready replicas during the rollout: $(cut -d' ' -f2 "$work/ready.log" | sort | uniq -c | tr '\n' ' ')"
for p in $before; do  # the old pods' grace period (60 s, a running cascade's) outlasts `--wait`
  kubectl wait -n "$ns" --for=delete "pod/$p" --timeout 120s >/dev/null 2>&1 || fail "$p was never removed"
done
after=$(api_pods | sort)
[ "$(wc -l <<<"$after" | tr -d ' ')" = 2 ] || fail "not two API pods after the upgrade: $after"
[ -z "$(comm -12 <(echo "$before") <(echo "$after"))" ] || fail "the rollout didn't replace both pods"
for p in $after; do
  [ "$(kubectl get pod -n "$ns" "$p" -o jsonpath='{.spec.containers[0].image}')" = receiptdb:kind-head ] || fail "$p isn't on the head's image"
done
history=$(helm history "$release" -n "$ns" -o json)
python3 -c 'import json,sys; h=json.loads(sys.argv[1]); assert h[-1]["revision"]==2 and h[-1]["status"]=="deployed", h' "$history" \
  || fail "helm history doesn't show revision 2 deployed"
forward "svc/$app" 18422
smoke http://127.0.0.1:18422 "$key" "$head_version" kept
curl -sf http://127.0.0.1:18422/health | grep -q "\"version\":\"$head_version\"" || fail "health doesn't report $head_version"
port=18441
for p in $after; do forward "pod/$p" $port; smoke "http://127.0.0.1:$port" "$key" "$head_version" kept; port=$((port + 1)); done
stop_forwards
retention retention-after-upgrade  # the head's CronJob, admitted under restricted, on every run
# The head's index Job (FZ-9): a plain Job per revision that `helm upgrade --wait` didn't wait for, run to its end here
kubectl wait -n "$ns" --for=condition=complete "job/$app-index-2" --timeout 180s >/dev/null || fail "the index Job of revision 2"
log "index Job of revision 2 ran beside the release: $(kubectl logs -n "$ns" "job/$app-index-2" -c index | tail -1)"
log "kind smoke OK: $base_version ($base) installed under $base_level, upgraded to $head_version ($head) under restricted"
