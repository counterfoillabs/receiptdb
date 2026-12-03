#!/usr/bin/env bash
# gitleaks over a range of commits (roadmap M5-04 piece 3, design section 4): what a pull request adds, in seconds.
#   scripts/scan-secrets.sh BASE..HEAD        # exit 1 on a finding (its value redacted)
# The pinned image under Docker with security/gitleaks.toml (the default rules, the test fixtures allowed by value): its
# digest is .github/service-images.txt's, and scripts/ci_services.py gives the reference (the ghcr.io mirror in CI, where
# GITHUB_REPOSITORY_OWNER is set, Docker Hub by the same digest elsewhere; one present locally first).
# CI runs it in secrets.yml on every pull request (M5-28), on a push to main (the pushed range) and by hand on a
# branch (its commits since main), so no job is
# added for it; the exports run gitleaks over the whole export tree (scripts/export_checks.py).
set -euo pipefail
RANGE=${1:?a commit range, BASE..HEAD}
cd "$(dirname "$0")/.."
GITLEAKS=$(python3 scripts/ci_services.py image zricethezav/gitleaks)
# a worktree's .git is a pointer into the main repository's: mount that at its own path, or git sees no history
COMMON=$(cd "$(git rev-parse --git-common-dir)" && pwd)
# Merges too, each diffed against its first parent (EZ-2): a conflict's resolution is written in the merge commit, which
# `git log -p` shows no patch for by default, and merging main into a branch is routine here
# What gitleaks must report having read: it counts a commit only when its patch (`git log -p -U0`, the log it runs) has a
# text hunk in a file the commit doesn't delete, so an empty commit, a merge that adds nothing to its first parent, a
# rename, mode or binary change, or a deletion read nothing and aren't counted (its own debug line: "might be smaller
# than expected due to commits with no additions"). Count those same commits: one with a hunk gitleaks didn't read
# still fails the check below, and one with nothing to read can't (PR #143's and #144's merges, 2026-11-01).
# The gap this leaves: an archive is a binary patch, which gitleaks skips at its default --max-archive-depth 0 and this
# count now skips with it, so a commit adding only a .gz (bench/results/ commits them) passes as nothing to read, where
# rev-list's count refused it; a key inside one isn't found here (internal/findings.md EZ-11, the follow-up).
# `want` reads the runner's git config and gitleaks' git runs with none; a config that changes the patch (renames,
# colour, an external diff) can only make the counts differ, which refuses; --no-color and --no-ext-diff turn off two.
want=$(git log -p -U0 --no-color --no-ext-diff --format=$'\x01%H' "$RANGE" --diff-merges=first-parent | awk '
  /^\x01/ { sha = $0; gone = 0; next }
  /^diff --git / { gone = 0; next }
  /^deleted file mode / { gone = 1; next }
  /^@@ / && !gone && !(sha in read) { read[sha] = 1; n++ }
  END { print n + 0 }')
out=$(docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:$PWD:ro" -v "$COMMON:$COMMON:ro" -w "$PWD" "$GITLEAKS" \
      git "$PWD" "--log-opts=$RANGE --diff-merges=first-parent" --config "$PWD/security/gitleaks.toml" --redact --no-banner --exit-code 1 2>&1) \
  && status=0 || status=$?
echo "$out"
got=$(sed -nE 's/.*[^0-9]([0-9]+) commits scanned.*/\1/p' <<<"$out" | tail -1)
# a scan that read fewer commits than the range has content in passed nothing: refuse it rather than trust it
[ "${got:-0}" = "$want" ] || { echo "scan-secrets: gitleaks read ${got:-0} commit(s) of the $want with content in $RANGE" >&2; exit 1; }
exit $status
