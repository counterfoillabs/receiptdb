#!/usr/bin/env bash
# The tools the kind job runs (M6-06): kind, kubectl and Helm, each downloaded from its project's release URL and
# checked against the SHA-256 written beside its version here, then the kind node image by digest. Nothing comes from
# the runner image or a third-party action.
#
#   scripts/kind-tools.sh [DIR]     # installs into DIR (default: $RUNNER_TEMP/bin on CI, .cache/kind-tools/ on a laptop)
#                                   # and prints DIR, to put first on PATH
#   KIND_NODE_IMAGE                 # exported by `source scripts/kind-tools.sh --env` (no download)
#   KIND_TOOLS=helm scripts/kind-tools.sh [DIR]   # Helm alone (the Community release's chart job, M6-35)
#
# Linux amd64 (the runner) and macOS arm64 (a laptop) only; any other platform, or a hash that doesn't match, is refused.
# The hashes are each project's published SHA-256 files, copied here at the version's pin (2026-10-31):
#   kind     https://github.com/kubernetes-sigs/kind/releases/download/<v>/kind-<os>-<arch>.sha256sum (release assets)
#   kubectl  https://dl.k8s.io/release/<v>/bin/<os>/<arch>/kubectl.sha256
#   helm     https://get.helm.sh/helm-<v>-<os>-<arch>.tar.gz.sha256sum
#   the node image's digest: kind's release notes for <v> (https://github.com/kubernetes-sigs/kind/releases/tag/<v>)
# Each version is the latest release at least two weeks old at the pin; kubectl is the node's minor.
# Dependabot doesn't track these: a bump is by hand, the hashes from the same files (internal/releasing.md, step 5).
set -euo pipefail

KIND_VERSION=v0.33.0
KIND_SHA256_linux_amd64=aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d
KIND_SHA256_darwin_arm64=0c8c7dbe5e23594a198b786c4bc13dacc101fa6196b0cb0b23a1ca44e61f4b4f
KUBECTL_VERSION=v1.37.1
KUBECTL_SHA256_linux_amd64=65691ff77eb6fa44c908b77a1082c9f092c3b9733b5cefabec0d1104890e21a8
KUBECTL_SHA256_darwin_arm64=fd65982c97ddad3106754b69ffa196d0e543aa591930ae52aed1adfb92f8c77f
HELM_VERSION=v4.3.1
HELM_SHA256_linux_amd64=0403a88ae20913d11b10a2467b50087721fea7581736da6b9d3992f5357fe54b
HELM_SHA256_darwin_arm64=6b4e61c8cd27d99e5a801e63ff25dd5c70b36875c2cd659d3e9ce6b76fc23198
KIND_NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
export KIND_NODE_IMAGE

# check FILE SHA256: the file's hash is the one written here, or the script stops (`sha256sum -c`, or macOS's shasum)
check() {
  if command -v sha256sum >/dev/null; then echo "$2  $1" | sha256sum -c --quiet - >/dev/null 2>&1
  else echo "$2  $1" | shasum -a 256 -c --quiet - >/dev/null 2>&1; fi \
    || { echo "kind-tools: $(basename "$1"): checksum mismatch, refused (expected $2)" >&2; rm -f "$1"; exit 1; }
}

# `--check FILE SHA256` checks one file and exits (the test plants a wrong hash with it)
if [ "${1:-}" = --check ]; then check "$2" "$3"; exit 0; fi
if [ "${1:-}" = --env ]; then return 0 2>/dev/null || exit 0; fi
case "${KIND_TOOLS:-all}" in all|helm) ;; *) echo "kind-tools: KIND_TOOLS=$KIND_TOOLS: all or helm" >&2; exit 2 ;; esac

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) os=linux; arch=amd64 ;;
  Darwin-arm64) os=darwin; arch=arm64 ;;
  *) echo "kind-tools: $(uname -s) $(uname -m) has no pinned hashes (Linux amd64 and macOS arm64 only)" >&2; exit 1 ;;
esac
plat=${os}_${arch}
root=$(cd "$(dirname "$0")/.." && pwd)
dir=${1:-${RUNNER_TEMP:+$RUNNER_TEMP/bin}}
dir=${dir:-$root/.cache/kind-tools}
mkdir -p "$dir"

fetch() {  # fetch FILE URL SHA256: downloaded once into DIR, checked on every run (a cached file too)
  [ -f "$dir/$1" ] || curl -fsSL --retry 3 -o "$dir/$1" "$2"
  check "$dir/$1" "$3"
}

kind_sha=KIND_SHA256_$plat; kubectl_sha=KUBECTL_SHA256_$plat; helm_sha=HELM_SHA256_$plat
tools=("helm-$HELM_VERSION")
if [ "${KIND_TOOLS:-all}" = all ]; then
  fetch "kind-$KIND_VERSION" "https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-$os-$arch" "${!kind_sha}"
  fetch "kubectl-$KUBECTL_VERSION" "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/$os/$arch/kubectl" "${!kubectl_sha}"
  chmod +x "$dir/kind-$KIND_VERSION" "$dir/kubectl-$KUBECTL_VERSION"
  tools+=("kind-$KIND_VERSION" "kubectl-$KUBECTL_VERSION")
fi
fetch "helm-$HELM_VERSION.tar.gz" "https://get.helm.sh/helm-$HELM_VERSION-$os-$arch.tar.gz" "${!helm_sha}"
tar -xzf "$dir/helm-$HELM_VERSION.tar.gz" -C "$dir" "$os-$arch/helm"  # from the checked tarball, every run
mv -f "$dir/$os-$arch/helm" "$dir/helm-$HELM_VERSION" && rmdir "$dir/$os-$arch"
for t in "${tools[@]}"; do ln -sf "$t" "$dir/${t%%-v*}"; done
echo "$dir"
