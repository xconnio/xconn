# Bare-metal client size

This benchmark links a minimal application with the
[portable client](../../crates/xconn/README.md#without-the-standard-library) for two
targets without the standard library: `thumbv7em-none-eabihf` (Arm Cortex-M4F/M7F)
and `riscv32imc-unknown-none-elf` (RISC-V, such as the ESP32-C3).

The application in `src/main.rs` joins a realm, subscribes, publishes, calls and
leaves. Its socket and executor are stand-ins, so the binary links but does not run
on hardware. The baseline variant replaces the client with one socket read and write,
and keeps the same heap, panic handler and entry point.

## Measured sizes

Flash is the allocated sections stored in the image: code, read-only data and the
initial values of writable data. Static RAM is the writable data and zero-initialized
sections. The 64 KiB heap arena lives in its own section and is excluded from both.
The client allocates its buffers and session state on the heap at run time, so static
RAM stays small; peak heap and stack use need a run on hardware.

Without `cryptosign` or `wampcra`, the application authenticates with Ticket. It
picks its serializer and authenticator at run time, so a variant with several of
either links them all.

| Features | thumbv7em flash KiB | thumbv7em RAM bytes | riscv32imc flash KiB | riscv32imc RAM bytes |
| --- | ---: | ---: | ---: | ---: |
| baseline | 0.4 | 4 | 0.6 | 4 |
| `cbor` | 112.2 | 64 | 165.4 | 8 |
| `msgpack` | 108.8 | 64 | 157.7 | 8 |
| `json` | 118.2 | 64 | 167.0 | 8 |
| `cbor,cryptosign` | 186.0 | 64 | 262.0 | 8 |
| `cbor,wampcra` | 124.3 | 64 | 183.8 | 8 |
| `msgpack,cryptosign` | 182.8 | 64 | 254.9 | 8 |
| `cbor,msgpack,json,cryptosign,wampcra` | 249.7 | 64 | 355.5 | 8 |

KiB is 1,024 bytes. Exact bytes are in [measurements.json](measurements.json).
Measured with the Rust toolchain pinned in `rust-toolchain.toml` (1.100.1) and the
lockfile in this directory; other Rust versions can differ by a few KiB. On
riscv32imc, about 22 KiB of each client variant is `.eh_frame` unwind data from the
precompiled `core` and `alloc`; a linker script that discards `.eh_frame` saves it.

## Reproduce

```sh
benchmarks/bare-metal/build.sh
```

rustup installs the pinned toolchain and both targets on first use. If it does not,
run `rustup toolchain install` in this directory.

The script builds each variant for both targets with the release profile in
`Cargo.toml`: size optimization, LTO, one codegen unit and aborting panics. It
writes the binaries to `target/bare-metal/<target>/<features>.elf` and prints the
report, which it also saves as `target/bare-metal/sizes.json`. Python 3 reads the
section sizes; no other tools are needed.

riscv32imc has no atomic compare-and-swap, so `.cargo/config.toml` builds it with the
`portable_atomic_unsafe_assume_single_core` cfg, as a single-core application would.

The application has its own Cargo workspace because it links only for bare-metal
targets. CI runs `build.sh`, so every serializer and authentication method is
checked to link on both targets.
