#!/usr/bin/env bash
set -euo pipefail

destination=${1:?An installation path is required}
version=$(cat .bazelversion)
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
architecture=$(uname -m)
case "$architecture" in
  x86_64) ;;
  aarch64) architecture=arm64 ;;
  *) printf 'Unsupported Bazel architecture: %s\n' "$architecture" >&2; exit 1 ;;
esac

asset="bazel-$version-linux-$architecture"
checksum=$(awk -v asset="$asset" '$2 == asset { print $1 }' .bazel-checksums)
if [[ ! "$checksum" =~ ^[0-9a-f]{64}$ ]]; then
  printf 'Expected one pinned checksum for %s in .bazel-checksums\n' "$asset" >&2
  exit 1
fi

download=$(mktemp)
trap 'rm -f -- "$download"' EXIT
curl -fsSL --retry 3 -o "$download" "https://releases.bazel.build/$version/release/$asset"
printf '%s  %s\n' "$checksum" "$download" | sha256sum -c -
install -m 0755 "$download" "$destination"
