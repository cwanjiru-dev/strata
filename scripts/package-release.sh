#!/usr/bin/env bash
# Packages an already-built stratad binary into dist/.
#   cargo build --release --locked -p stratad --target <triple>
#   scripts/package-release.sh v0.2.0 <triple>
# Used by .github/workflows/release.yml; runnable locally for a dry run.
set -euo pipefail

version=${1:?usage: package-release.sh <version tag> <target triple>}
target=${2:?usage: package-release.sh <version tag> <target triple>}

binary="target/$target/release/stratad"
[[ -x $binary ]] || { echo "missing $binary; build it first" >&2; exit 1; }

# The tag must match the crate version so `stratad --version` agrees with
# the archive name.
reported=$("$binary" --version | awk '{print $2}')
[[ "v$reported" == "$version" ]] || {
  echo "tag $version does not match stratad --version ($reported)" >&2
  exit 1
}

name="stratad-${version}-${target}"
staging="dist/$name"
rm -rf "$staging"
mkdir -p "$staging"
cp "$binary" README.md CHANGELOG.md LICENSE-MIT LICENSE-APACHE "$staging/"
tar -C dist -czf "dist/$name.tar.gz" "$name"
rm -rf "$staging"
(cd dist && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
ls -l "dist/$name.tar.gz"
