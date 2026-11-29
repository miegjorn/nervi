#!/usr/bin/env bash
# Decide which container images need building for this push / PR (#57).
#
# Writes `mcp=true|false` and `watcher=true|false` to $GITHUB_OUTPUT (stdout if unset).
# Image inputs:
#   nervi-mcp   : mcp/nervi-mcp/** (sources, Dockerfile, lockfiles) and this workflow
#   sre-watcher : sensors/sre-watcher/**                              and this workflow
# Anything else (docs, helm chart, Rust, README, scripts) does not change either image.
# Unknown history (manual dispatch, first push, force-push to an unavailable base) => build both.
#
# Env: EVENT_NAME, HEAD_SHA, BASE_SHA (PR: base branch sha; push: github.event.before)
set -euo pipefail

event="${EVENT_NAME:?EVENT_NAME is required}"
head="${HEAD_SHA:?HEAD_SHA is required}"
base="${BASE_SHA:-}"
out="${GITHUB_OUTPUT:-/dev/stdout}"

emit() { printf 'mcp=%s\nwatcher=%s\n' "$1" "$2" >>"$out"; echo "image inputs changed: mcp=$1 watcher=$2 ($3)" >&2; }

if [ "$event" = "workflow_dispatch" ]; then emit true true "manual dispatch"; exit 0; fi
if [ -z "$base" ] || [ "$base" = "0000000000000000000000000000000000000000" ]; then
  emit true true "no base commit"; exit 0
fi
if ! git cat-file -e "${base}^{commit}" 2>/dev/null; then emit true true "base commit not available"; exit 0; fi
if ! files="$(git diff --name-only "${base}...${head}" 2>/dev/null)"; then emit true true "diff failed"; exit 0; fi

mcp=false; watcher=false
if printf '%s\n' "$files" | grep -qE '^(mcp/nervi-mcp/|\.github/workflows/ci\.yml$)'; then mcp=true; fi
if printf '%s\n' "$files" | grep -qE '^(sensors/sre-watcher/|\.github/workflows/ci\.yml$)'; then watcher=true; fi
emit "$mcp" "$watcher" "$(printf '%s\n' "$files" | grep -c . || true) files changed"
