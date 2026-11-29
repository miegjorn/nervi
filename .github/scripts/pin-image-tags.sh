#!/usr/bin/env bash
# Pin sha-<short> image tags in helm/nervi/values.yaml for the images BUILT AT THIS COMMIT (#45, #57).
#
# An image built at commit X exists only as `sha-X`. With path-filtered builds one image may be
# rebuilt while the other is not, so each image is pinned independently: an image that was not
# built here keeps its previous pin (which still points at an image that exists). Nothing built
# => nothing changes.
#
# Env: GITHUB_SHA, PIN_MCP, PIN_WATCHER (true|false), VALUES (default helm/nervi/values.yaml),
#      NO_PUSH=1 (tests: commit locally, don't push).
set -euo pipefail

VALUES="${VALUES:-helm/nervi/values.yaml}"
TAG="sha-${GITHUB_SHA:0:7}"; export TAG
pinned=()

pin() { # <values key> <image name>
  local key="$1" name="$2" cur cur_commit
  cur="$(yq ".${key}.image.tag" "$VALUES" | sed 's/^sha-//')"
  # Never move a pin backwards: skip if the pinned commit is already newer than this one.
  if cur_commit="$(git rev-parse --verify -q "${cur}^{commit}")" \
     && [ "$cur_commit" != "$GITHUB_SHA" ] \
     && git merge-base --is-ancestor "$GITHUB_SHA" "$cur_commit"; then
    echo "$name: pin ${cur} is newer than ${TAG}; skipping" >&2
    return 0
  fi
  yq -i ".${key}.image.tag = env(TAG)" "$VALUES"
  pinned+=("$name")
}

if [ "${PIN_MCP:-false}" = "true" ]; then pin mcp nervi-mcp; fi
if [ "${PIN_WATCHER:-false}" = "true" ]; then pin watcher sre-watcher; fi

if [ "${#pinned[@]}" -eq 0 ]; then echo "nothing to pin"; exit 0; fi

git config user.email "ci@miegjorn.dev"
git config user.name "Occitan CI"
git add "$VALUES"
if git diff --staged --quiet; then echo "no-op"; exit 0; fi
# [skip ci]: the push uses a PAT, which would otherwise re-trigger CI (loop).
git commit -q -m "chore(nervi): deploy ${TAG} [skip ci]" -m "images: ${pinned[*]}"
if [ "${NO_PUSH:-}" = "1" ]; then exit 0; fi
for attempt in 1 2 3; do
  git push origin HEAD:main && exit 0
  git pull --rebase origin main
done
echo "could not push the pin after 3 attempts" >&2
exit 1
