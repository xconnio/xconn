#!/usr/bin/env bash
# Measure how load in one realm changes call latency in another, on Linux.
# Usage: realm-isolation.sh [transport] [router workers] [seconds per row] [kind:count:bytes ...]
set -euo pipefail
cd "$(dirname "$0")/.."
transport=${1:-rs}
workers=${2:-1}
seconds=${3:-4}
loads=("${@:4}")
[ ${#loads[@]} -gt 0 ] || loads=(rpc:8:64 rpc:64:64 rpc:256:64 pubsub:1000:64)
# Give each process its own physical cores: see lscpu -e=CPU,CORE.
router_cpus=${ROUTER_CPUS:-0}
load_cpus=${LOAD_CPUS:-2-5}
probe_cpus=${PROBE_CPUS:-6,7}
rate=500

cargo build --quiet --locked --release -p xconn --example realm_isolation
bench="${CARGO_TARGET_DIR:-target}/release/examples/realm_isolation"
dir=$(mktemp -d)
pids=()
stop() {
    [ ${#pids[@]} -eq 0 ] || kill "${pids[@]}" 2>/dev/null || true
    wait 2>/dev/null || true
    pids=()
}
trap 'stop; rm -rf "$dir"' EXIT

# Routers serve until their input ends, so give them one that stays open.
mkfifo "$dir/input"
exec 3<>"$dir/input"

# Start a router and leave its URL in $url and its PID in $router.
serve() {
    : >"$dir/url"
    taskset -c "$router_cpus" "$bench" serve "$transport" "$workers" <&3 >"$dir/url" &
    router=$!
    pids+=("$router")
    until [ -s "$dir/url" ]; do sleep 0.02; done
    url=$(<"$dir/url")
}
ticks() { awk '{print $14 + $15}' "/proc/$1/stat"; }

echo "load,probe,router_cpu_percent,load_per_second,p50_us,p99_us,p99.9_us,max_us"
# measure <load or none> <other|same|process>: where the probe runs relative to the load
measure() {
    local load=$1 place=$2 realm=realm1 throughput=0 loader=
    local kind count bytes busy start before after cpu latency
    serve
    busy=$router
    if [ "$load" != none ]; then
        IFS=: read -r kind count bytes <<<"$load"
        : >"$dir/load"
        taskset -c "$load_cpus" "$bench" load "$url" 4 "$kind" "$count" "$bytes" "$((seconds + 1))" >"$dir/load" &
        loader=$!
        pids+=("$loader")
        until grep -q ready "$dir/load"; do
            kill -0 "$loader"
            sleep 0.02
        done
    fi
    case $place in
        same) realm=realm0 ;;
        process) serve ;;
    esac
    before=$(ticks "$busy")
    start=$EPOCHREALTIME
    latency=$(taskset -c "$probe_cpus" "$bench" probe "$url" "$realm" "$rate" "$seconds")
    after=$(ticks "$busy")
    cpu=$(awk -v t="$((after - before))" -v hz="$(getconf CLK_TCK)" -v a="$start" -v b="$EPOCHREALTIME" \
        'BEGIN {printf "%.0f", 100 * t / hz / (b - a)}')
    if [ -n "$loader" ]; then
        wait "$loader"
        throughput=$(tail -1 "$dir/load")
    fi
    echo "$load,$place,$cpu,$throughput,$latency"
    stop
}

measure none other
for load in "${loads[@]}"; do
    for place in other same process; do
        measure "$load" "$place"
    done
done
