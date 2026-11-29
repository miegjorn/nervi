#!/usr/bin/env bash
# Verify the vendored subcharts are present and byte-identical to upstream (#61).
#
# For every dependency in the chart's Chart.lock/Chart.yaml: charts/<name>-<version>.tgz must exist,
# `helm dependency list` must report it `ok`, and the file must be byte-identical to the package
# `helm pull` downloads from the dependency's repository. Fails on a missing, stale or altered archive.
# Needs network (this is the drift check; the offline render check is a separate CI step).
#
# Env: CHART (default helm/nervi)
set -euo pipefail

CHART="${CHART:-helm/nervi}"
tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
fail=0
count=0

# `helm dependency list`: tab-separated NAME VERSION REPOSITORY STATUS after a header row; the table
# pads fields with spaces, so every field is trimmed.
while IFS=$'\t' read -r name version repo status; do
  [ -n "${name:-}" ] || continue
  count=$((count + 1))
  file="$CHART/charts/${name}-${version}.tgz"
  if [ ! -f "$file" ]; then echo "FAIL $name $version: $file is missing (run: helm dependency update $CHART)"; fail=1; continue; fi
  if [ "$status" != "ok" ]; then echo "FAIL $name $version: helm reports status '$status'"; fail=1; continue; fi
  if ! helm pull "$name" --repo "$repo" --version "$version" -d "$tmp" >/dev/null 2>&1; then
    echo "FAIL $name $version: could not download the upstream package from $repo"; fail=1; continue
  fi
  if cmp -s "$tmp/${name}-${version}.tgz" "$file"; then
    echo "ok   $name $version: vendored archive is byte-identical to upstream ($(sha256sum "$file" | cut -c1-16)…)"
  else
    echo "FAIL $name $version: vendored archive differs from upstream (stale or altered)"; fail=1
  fi
done < <(helm dependency list "$CHART" 2>/dev/null | awk -F'\t' 'NR > 1 && NF >= 4 { for (i = 1; i <= 4; i++) gsub(/^ +| +$/, "", $i); print $1 "\t" $2 "\t" $3 "\t" $4 }')

if [ "$count" -eq 0 ]; then echo "FAIL no dependencies found for $CHART"; exit 1; fi
exit "$fail"
