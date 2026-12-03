#!/usr/bin/env bash
# Pin each earlier release's code (receiptdb, ee/receiptdb_ee, bench) as tests/releases/<version>.tar, so the
# upgrade-from-release tests and bench/upgrade.py run where the development history isn't available: the
# preview repository's release job (scripts/export-preview.sh ships them) and the benchmark servers
# (bench/deploy.sh). The list of releases is tests/releases.py. Needs the full history here.
#   scripts/release-archives.sh [outdir]      # default tests/releases
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-tests/releases}
mkdir -p "$OUT"
set -f  # the exclusions are pathspecs with a glob, for git, not the shell
python3 -c "from tests.releases import RELEASES, PATHS, EXCLUDE; print('\n'.join(f'{v} {c} ' + ' '.join(PATHS + EXCLUDE) for v, c in RELEASES.items()))" |
while read -r version commit paths; do
  git cat-file -e "$commit^{commit}" 2>/dev/null || { echo "release $version: commit $commit not in this checkout (fetch the full history)" >&2; exit 1; }
  # shellcheck disable=SC2086
  git archive --format=tar "$commit" $paths > "$OUT/$version.tar"
  echo "$OUT/$version.tar: ReceiptDB $version ($commit)"
done
