#!/usr/bin/env bash
# Packs the xconn snap from a release build: the one given, or one built here.
# The snap's version is xconn's, with the commit appended unless it is tagged v<version>.
# SNAPCRAFT and SNAPCRAFT_ARGS change how snapcraft runs; the snap is written to target/snap.
# SNAP_COMMIT names the commit the version gets when HEAD isn't it, as in a pull request's merge.
set -euo pipefail
binary=${1:+$(realpath "$1")}
cd "$(dirname "$0")/.."

if [ -z "$binary" ]; then
  cargo build --locked --release -p xconn --features cli
  binary=target/release/xconn
fi

# core26's C library: a binary built against a newer one won't start in the snap.
max_glibc=2.43
needed=$(objdump -T "$binary" | { grep -o 'GLIBC_[0-9.]*' || true; } | sed 's/GLIBC_//' | sort -uV | tail -n1)
if [ -n "$needed" ] && [ "$(printf '%s\n%s\n' "$needed" "$max_glibc" | sort -V | tail -n1)" != "$max_glibc" ]; then
  echo "$binary needs glibc $needed; core26 has $max_glibc. Build it on an older system." >&2
  exit 1
fi

version=$(sed -n 's/^version = "\([^"]*\)"$/\1/p' crates/xconn/Cargo.toml)
revision=${SNAP_COMMIT:-$(git rev-parse --verify HEAD)}
if [ -z "$(git tag --points-at "$revision" --list "v$version")" ]; then
  version="$version+${revision:0:6}"
fi

build=target/snap-build
rm -rf "$build"
mkdir -p "$build/snap" "$build/payload/bin" "$build/payload/share/bash-completion/completions" target/snap
sed "s/^version: .*/version: '$version'/" snap/snapcraft.yaml > "$build/snap/snapcraft.yaml"
install -m 755 "$binary" "$build/payload/bin/xconn"
"$build/payload/bin/xconn" completions bash > "$build/payload/share/bash-completion/completions/xconn"

# snapcraft writes the snap only inside the folder it packs. Cleaning removes what it built
# there, which a sudo run would leave owned by root.
(cd "$build" && ${SNAPCRAFT:-snapcraft} pack ${SNAPCRAFT_ARGS:-} && ${SNAPCRAFT:-snapcraft} clean ${SNAPCRAFT_ARGS:-})
mv "$build"/*.snap target/snap/
