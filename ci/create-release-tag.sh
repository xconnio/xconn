#!/usr/bin/env bash
set -euo pipefail
release=${1:?release tag required}
[[ "$release" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'Invalid release tag' >&2; exit 1; }
[[ $(git rev-parse HEAD) == $(git rev-parse origin/main) ]] || {
  echo 'Release tags must point at main' >&2; exit 1;
}
# Go requires its own tag for the module in bindings/go.
go_tag="bindings/go/$release"
if git ls-remote --exit-code --tags origin "refs/tags/$release" "refs/tags/$go_tag" >/dev/null; then
  echo 'Release tag already exists; rerun its failed release jobs instead' >&2
  exit 1
else
  status=$?
  [[ "$status" == 2 ]] || exit "$status"
fi
git tag "$release" HEAD
git tag "$go_tag" HEAD
git push --atomic origin "refs/tags/$release" "refs/tags/$go_tag"
