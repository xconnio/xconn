#!/usr/bin/env bash
# Run against the example in an isolated test namespace.
set -euo pipefail
namespace=${1:?provide the test namespace}
kube() { kubectl -n "$namespace" "$@"; }
kube rollout status deployment/xconn-controller --timeout=120s
kube rollout status deployment/xconn-router --timeout=120s
mapfile -t pods < <(kube get pods -l app=xconn-router -o name)
endpoint=(--realm demo --url rs://127.0.0.1:8080)
procedure="demo.echo$$"
kube exec "${pods[0]}" -- xconn register "$procedure" "${endpoint[@]}" &
registration=$!
trap 'kill "$registration" 2>/dev/null || true' EXIT
for attempt in {1..30}; do
    if kube exec "${pods[1]}" -- xconn call "$procedure" hello "${endpoint[@]}" | grep -q hello; then
        echo "Cross-pod RPC passed"
        exit 0
    fi
    sleep 1
done
exit 1
