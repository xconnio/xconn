#!/usr/bin/env bash
# Run timing, memory and syscall measurements separately on Linux.
set -euo pipefail
cd "$(dirname "$0")/.."
calls=${1:-20000}
cargo build --locked --release -p xconn --features cluster --example cluster_rpc
bench="${CARGO_TARGET_DIR:-target}/release/examples/cluster_rpc"
"$bench" "$calls"
"$bench" memory

# Subtract the setup, warm-up and teardown of an otherwise identical run.
summary=$(mktemp)
trap 'rm -f "$summary"' EXIT
syscalls() {
    strace -f -c -U calls,name -o "$summary" "$bench" "$1" >/dev/null
    awk '$2 == "total" {print $1}' "$summary"
}
baseline=$(syscalls 1)
total=$(syscalls "$((calls + 1))")
awk -v delta="$((total - baseline))" -v calls="$calls" 'BEGIN {
    printf "Syscalls per link message (both ends): %.3f\n", delta / (2 * calls)
}'
