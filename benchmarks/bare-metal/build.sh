#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export CARGO_TARGET_DIR="$PWD/../../target/bare-metal"
variants=(baseline cbor msgpack json cbor,cryptosign cbor,wampcra msgpack,cryptosign cbor,msgpack,json,cryptosign,wampcra)
for target in thumbv7em-none-eabihf riscv32imc-unknown-none-elf; do
  for variant in "${variants[@]}"; do
    features=${variant#baseline}
    cargo build --locked --release --target "$target" ${features:+--features "$features"}
    cp "$CARGO_TARGET_DIR/$target/release/bare-metal-size" "$CARGO_TARGET_DIR/$target/$variant.elf"
  done
done
python3 measure.py "$CARGO_TARGET_DIR" "${variants[@]}" | tee "$CARGO_TARGET_DIR/sizes.json"
