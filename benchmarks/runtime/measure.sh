#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
rustc -vV
cargo --version
printf 'case\tdependencies\tseconds\tbytes\n'

measure() {
    local name=$1 binary=$2
    shift 2
    export CARGO_TARGET_DIR="$work/$name"
    local count start elapsed
    count=$(cargo tree --locked -e normal --prefix none --format '{p}' "$@" |
        sed 's/ (\*)$//' | sort -u | wc -l)
    start=$(date +%s%N)
    cargo build --release --locked "$@"
    elapsed=$((($(date +%s%N) - start) / 1000000))
    printf '%s\t%d\t%d.%03d\t%d\n' "$name" "$((count - 1))" "$((elapsed / 1000))" \
        "$((elapsed % 1000))" "$(stat -c %s "$CARGO_TARGET_DIR/release/$binary")"
}

for name in default minimal router; do
    source=client
    options=
    if [[ $name == minimal ]]; then
        options=', default-features = false, features = ["async"]'
    elif [[ $name == router ]]; then
        source=router
    fi
    cat >"$work/Cargo.toml" <<TOML
[package]
name = "consumer"
version = "0.0.0"
edition = "2024"

[[bin]]
name = "consumer"
path = "$PWD/benchmarks/runtime/$source.rs"

[dependencies]
tokio = { version = "1", features = ["macros", "rt"] }
xconn = { path = "$PWD/crates/xconn"$options }
TOML
    cp Cargo.lock "$work/"
    cargo metadata --offline --manifest-path "$work/Cargo.toml" --format-version 1 --filter-platform "$(rustc -vV | sed -n 's/^host: //p')" >/dev/null
    measure "$name" consumer --manifest-path "$work/Cargo.toml"
done
"$work/router/release/consumer"
measure cli xconn -p xconn --features cli
