#!/usr/bin/env bash
# Builds the firmware for each variant with placeholder settings and reports its size.
set -euo pipefail
cd "$(dirname "$0")"
export WIFI_SSID=ssid WIFI_PASSWORD=password XCONN_ROUTER=192.0.2.1:8080 XCONN_TICKET=ticket
export XCONN_PRIVATE_KEY=0000000000000000000000000000000000000000000000000000000000000000
variants=(baseline msgpack,cryptosign msgpack cbor,cryptosign cbor json,cryptosign json)
out=../../target/esp32/xtensa-esp32-none-elf
for variant in "${variants[@]}"; do
  features=${variant#baseline}
  cargo build --locked --release --no-default-features ${features:+--features "$features"}
  cp "$out/release/xconn-esp32" "$out/$variant.elf"
done
python3 ../../benchmarks/bare-metal/measure.py ../../target/esp32 "${variants[@]}" | tee ../../target/esp32/sizes.json
