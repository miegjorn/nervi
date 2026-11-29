#!/usr/bin/env bash
# Tests for detect-image-changes.sh and pin-image-tags.sh (#57). Needs git and mikefarah yq.
# Run: bash .github/scripts/test-ci-scripts.sh
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
fail=0
ok()  { echo "ok   - $1"; }
bad() { echo "FAIL - $1"; fail=1; }
check() { # <name> <expected> <actual>
  if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (expected '$2', got '$3')"; fi
}
T="$(mktemp -d)"; trap 'rm -rf "$T"' EXIT

newrepo() { # creates $T/r with a base commit; prints nothing
  rm -rf "$T/r"; git init -q "$T/r"; cd "$T/r"
  git config user.email t@t; git config user.name t
  mkdir -p mcp/nervi-mcp/src sensors/sre-watcher/src helm/nervi docs .github/workflows
  echo a > mcp/nervi-mcp/src/a.ts; echo a > mcp/nervi-mcp/Dockerfile
  echo a > sensors/sre-watcher/src/a.ts; echo a > sensors/sre-watcher/Dockerfile
  printf 'mcp:\n  image:\n    tag: latest # c\nwatcher:\n  image:\n    tag: latest # c\n' > helm/nervi/values.yaml
  echo a > docs/a.md; echo a > .github/workflows/ci.yml; echo a > README.md
  git add -A; git commit -q -m base; git branch -M main
}
detect() { # <touch-file> [event] -> "mcp=.. watcher=.."
  local before; before="$(git rev-parse HEAD)"
  if [ -n "$1" ]; then mkdir -p "$(dirname "$1")"; echo "$RANDOM" >> "$1"; git add -A; git commit -q -m c; fi
  EVENT_NAME="${2:-push}" HEAD_SHA="$(git rev-parse HEAD)" BASE_SHA="${3-$before}" GITHUB_OUTPUT="$T/out" \
    bash "$HERE/detect-image-changes.sh" 2>/dev/null; tr '\n' ' ' < "$T/out" | sed 's/ $//'; rm -f "$T/out"
}

echo "== detect-image-changes"
newrepo; check "docs-only change builds nothing"            "mcp=false watcher=false" "$(detect docs/a.md)"
newrepo; check "helm chart-only change builds nothing"      "mcp=false watcher=false" "$(detect helm/nervi/values.yaml)"
newrepo; check "README-only change builds nothing"          "mcp=false watcher=false" "$(detect README.md)"
newrepo; check "Rust-only change builds nothing"            "mcp=false watcher=false" "$(detect nervi-core/src/lib.rs)"
newrepo; check "scripts-only change builds nothing"         "mcp=false watcher=false" "$(detect .github/scripts/x.sh)"
newrepo; check "mcp source change builds only nervi-mcp"    "mcp=true watcher=false"  "$(detect mcp/nervi-mcp/src/a.ts)"
newrepo; check "mcp Dockerfile change builds only nervi-mcp" "mcp=true watcher=false" "$(detect mcp/nervi-mcp/Dockerfile)"
newrepo; check "mcp lockfile change builds only nervi-mcp"  "mcp=true watcher=false"  "$(detect mcp/nervi-mcp/package-lock.json)"
newrepo; check "watcher source change builds only sre-watcher" "mcp=false watcher=true" "$(detect sensors/sre-watcher/src/a.ts)"
newrepo; check "ci.yml change builds both"                  "mcp=true watcher=true"   "$(detect .github/workflows/ci.yml)"
newrepo; check "workflow_dispatch builds both"              "mcp=true watcher=true"   "$(detect docs/a.md workflow_dispatch)"
newrepo; check "all-zero base (first push) builds both"     "mcp=true watcher=true"   "$(detect docs/a.md push 0000000000000000000000000000000000000000)"
newrepo; check "empty base builds both"                     "mcp=true watcher=true"   "$(detect docs/a.md push '')"
newrepo; check "unknown base commit builds both"            "mcp=true watcher=true"   "$(detect docs/a.md push deadbeefdeadbeefdeadbeefdeadbeefdeadbeef)"
# multi-commit push: docs commit then mcp commit in one push => mcp only
newrepo; b="$(git rev-parse HEAD)"; echo x >> docs/a.md; git add -A; git commit -q -m d1
echo x >> mcp/nervi-mcp/src/a.ts; git add -A; git commit -q -m d2
check "multi-commit push sees the union of changes"         "mcp=true watcher=false"  "$(detect '' push "$b")"
# PR: three-dot diff ignores unrelated commits that landed on the base branch afterwards
newrepo; git checkout -q -b feature; echo x >> docs/a.md; git add -A; git commit -q -m pr
git checkout -q main; echo x >> mcp/nervi-mcp/src/a.ts; git add -A; git commit -q -m other-main
git checkout -q feature
check "PR diff is vs the merge-base, not the base tip"      "mcp=false watcher=false" "$(detect '' pull_request "$(git rev-parse main)")"

echo "== pin-image-tags"
pinrun() { # <PIN_MCP> <PIN_WATCHER> [commit]; GITHUB_SHA defaults to HEAD (in CI it is the merge commit, which
           # stays fixed even though the pin step adds a bot commit on top); no push
  GITHUB_SHA="${3:-$(git rev-parse HEAD)}" PIN_MCP="$1" PIN_WATCHER="$2" NO_PUSH=1 bash "$HERE/pin-image-tags.sh" >/dev/null 2>&1
}
tagof() { yq ".$1.image.tag" helm/nervi/values.yaml; }
newrepo; echo x >> mcp/nervi-mcp/src/a.ts; git add -A; git commit -q -m m1; C1="$(git rev-parse --short=7 HEAD)"; F1="$(git rev-parse HEAD)"
pinrun true false
check "mcp-only build pins only mcp"         "sha-$C1 latest" "$(tagof mcp) $(tagof watcher)"
echo x >> sensors/sre-watcher/src/a.ts; git add -A; git commit -q -m w1; C2="$(git rev-parse --short=7 HEAD)"
pinrun false true
check "watcher-only build pins only watcher, mcp keeps its earlier (existing) pin" "sha-$C1 sha-$C2" "$(tagof mcp) $(tagof watcher)"
echo x >> docs/a.md; git add -A; git commit -q -m docs
pinrun false false; check "nothing built => no change"  "sha-$C1 sha-$C2" "$(tagof mcp) $(tagof watcher)"
echo x >> .github/workflows/ci.yml; git add -A; git commit -q -m ci; C3="$(git rev-parse --short=7 HEAD)"; F3="$(git rev-parse HEAD)"
pinrun true true "$F3";  check "both built => both pinned to this commit" "sha-$C3 sha-$C3" "$(tagof mcp) $(tagof watcher)"
last="$(git log -1 --format=%s)"; check "bot commit message is skip-ci" "chore(nervi): deploy sha-$C3 [skip ci]" "$last"
before="$(git rev-parse HEAD)"; pinrun true true "$F3"; check "re-running for the same commit is a no-op (no extra commit)" "$before" "$(git rev-parse HEAD)"
# never backwards: pins are at C3; a run for the older commit C1 must not move them
pinrun true true "$F1"
check "an older commit never moves a pin backwards" "sha-$C3 sha-$C3" "$(tagof mcp) $(tagof watcher)"
check "...and adds no commit" "$before" "$(git rev-parse HEAD)"

[ "$fail" = 0 ] && echo "ALL PASSED" || { echo "SOME FAILED"; exit 1; }
