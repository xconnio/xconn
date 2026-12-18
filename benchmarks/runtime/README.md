# Rust runtime build baseline

Measured on `3fc28ba` after the crate split in #220 and before changing the
0.10.0 defaults. Repeat these measurements for #231 on the same machine.

## Native applications

| Consumer | xconn features | Normal dependencies | Clean build (s) | Executable (bytes) |
| --- | --- | ---: | ---: | ---: |
| Default client | defaults | 121 | 10.587 | 5,204,360 |
| Minimal client | no defaults, async | 121 | 10.103 | 5,204,560 |
| Embedded router | defaults | 121 | 10.117 | 3,196,888 |
| CLI | defaults, cli | 258 | 39.347 | 25,113,800 |

The default feature set currently consists of `async`. Both clients build
the same [anonymous RPC call](client.rs) with a URI supplied at runtime.
Disabling defaults and selecting `async` saves no dependencies. The
[embedded router](router.rs) registers and calls a local echo procedure
without opening a listener. Its executable omits unused network code.

Each row is one wall-clock measurement with an empty target directory,
cached Cargo sources, the release profile and no extra stripping. Treat small
differences as noise. Counts include distinct packages reachable via normal
dependencies, including transitive ones, excluding the root. The CLI root
is `xconn`. The other roots are standalone consumers, so their counts include
`xconn` and Tokio. The script seeds each consumer from the workspace lockfile
and runs the router after building it.

## Binding artifacts

| Artifact | Build | Bytes |
| --- | --- | ---: |
| Linux shared library | native | 16,874,896 |
| Native SDK archive | native, tar.gz | 6,281,652 |
| Python wheel | release, cp310-abi3, manylinux_2_34_x86_64 | 8,144,721 |
| Browser WASM | browser, full, wasm-opt -Oz | 388,980 |

The SDK archive contains the shared library and development files. The
wheel is the compressed distribution. WASM is the optimized module alone,
before HTTP compression.

## Reproduction

The baseline ran on Ubuntu 26.04.1 LTS with glibc 2.43 and LLD 23.1.5
on an Intel Core i9-14900K. It used 32 build jobs, GNU coreutils,
Rust 1.100.0 (0ef1bc386) and Cargo 1.100.0 (3acc79c0c). The targets were
`x86_64-unknown-linux-gnu` and `wasm32-unknown-unknown`.

The binding builds used Python 3.13.18, maturin 1.16.0, wasm-bindgen 0.2.130
and Binaryen 132. Run from the repository root with those tools on PATH.

```sh
export CARGO_BUILD_JOBS=32
export CARGO_TARGET_DIR="$PWD/target"
cargo fetch --locked
benchmarks/runtime/measure.sh

npm ci --prefix bindings/js
out=$(mktemp -d)
python3 scripts/package-native.py --profile native "$out"
maturin build --locked --release -m bindings/python/Cargo.toml -o "$out"
bash bindings/js/scripts/build.sh full "$out/js"
stat -c '%s %n' target/native/libxconn_ffi.so "$out"/*.tar.gz "$out"/*.whl "$out"/js/wasm/*.wasm
```

When the feature names change, keep the workloads fixed and record the
new feature selections. Use the same target and profiles for the comparison.
