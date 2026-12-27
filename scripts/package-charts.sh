#!/usr/bin/env bash
# Produce versioned OCI-ready archives without touching a registry or cluster.
set -euo pipefail
out=$(realpath -m "${1:?new output directory required}")
cd "$(dirname "$0")/.."
test ! -e "$out"
test -z "$(git status --porcelain -- charts config)"
python3 tests/charts.py
mkdir -p "$out"
for chart in operator application verifier gantry-lib; do
  helm package "charts/$chart" -d "$out"
done
cp config/deliveryruns.yaml "$out/"
git rev-parse HEAD >"$out/REVISION"
(cd "$out"; sha256sum *.tgz deliveryruns.yaml REVISION > SHA256SUMS)
