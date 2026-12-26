#!/usr/bin/env bash
# Print the ID of the workflow run that built the release SDKs from a main commit.
set -euo pipefail
commit=${1:?commit required}
run=$(gh api --method GET "repos/$GITHUB_REPOSITORY/actions/workflows/native-build.yaml/runs" \
  -f head_sha="$commit" -f branch=main -f event=push -f status=success -f per_page=1 \
  --jq '.workflow_runs[0].id // empty')
[[ -n "$run" ]] || { echo "The native SDK build for $commit has not succeeded" >&2; exit 1; }
# The run also succeeds when it skips the build because the version is already released.
archives=$(gh api --method GET "repos/$GITHUB_REPOSITORY/actions/runs/$run/artifacts" -f per_page=100 \
  --jq '[.artifacts[] | select(.expired | not) | select(.name | startswith("native-sdk-"))] | length')
[[ "$archives" -gt 0 ]] || { echo "Run $run has no native SDK archives" >&2; exit 1; }
echo "$run"
