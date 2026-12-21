# Native SDK installation

## Go quick start

Prerequisites are Go 1.26 or newer, a C compiler, `pkg-config`, `curl`, `tar`, and standard
Unix utilities. The installer uses `sha256sum` on Linux or `shasum` on macOS.
It installs the SDK only; it does not install prerequisite packages.

```sh
curl -fL https://raw.githubusercontent.com/xconnio/xconn/main/scripts/install-xconn-sdk.sh -o install-xconn-sdk.sh
sh install-xconn-sdk.sh

go get github.com/xconnio/xconn/bindings/go
go build ./...
```

The Linux amd64/arm64 SDKs target glibc 2.28 or newer, and the Apple Silicon
SDK targets macOS 12.0 or newer. The installer does not support Windows, Intel
macOS, musl or cross-installation. Windows amd64 SDK archives use the manual
installation described below.

The script downloads the archive and SHA-256 sidecar from the same versioned
GitHub Release over HTTPS. It checks the archive hash before extracting, rejects
paths outside the SDK root and links/special files, and checks the ABI header and
pkg-config version. Reinstalling copies the verified SDK files again.

Files live under `PREFIX/lib/xconn/VERSION/TARGET-static`. Both `xconn.pc` and
`xconn-static.pc` in `PREFIX/lib/pkgconfig` select the archive. The prefix is
`/usr/local`, or `/opt/homebrew` on Apple Silicon when Homebrew is installed.
The script requests sudo when needed, without changing shell profiles or global
Go settings. These standard locations require no environment variables when in
pkg-config's search path. Custom prefixes and offline installs use the manual
instructions below.

`pkg-config --modversion xconn` reports the selected SDK. Rerunning the installer
with another version switches the pkg-config entries while retaining old SDKs.
Relink existing applications with `go build -a` after changing SDK versions.
Static XConn linking does not imply a fully static executable: system libraries,
libc compatibility and certificate roots remain requirements. Cross-compiling
requires a matching SDK and C cross-compiler. The explicit `xconn_static` tag and
static-libc linker flags below are only needed for fully static Linux executables.

## Manual SDK installation

To select a specific SDK release, run `sh install-xconn-sdk.sh --version VERSION`.

Extract the versioned `xconn-native-VERSION-TARGET.tar.gz` archive to a permanent
location. Verify its companion SHA-256 file before extracting. The package has
`lib/`, `include/`, a relocatable `lib/pkgconfig/xconn.pc`, and `manifest.json`.
The manifest records the target, source revision, ABI version and dependencies.
It also hashes the library, header, pkg-config metadata, README, and MIT license.

For Go builds, point `pkg-config` to the extracted SDK.

```sh
export PKG_CONFIG_PATH="/absolute/path/to/sdk/lib/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
pkg-config --modversion xconn
go build ./...
```

The executable embeds the SDK's library directory as a runtime search path. Keep
that directory installed on the deployment machine, or install the library into
a standard dynamic-loader location. To move the library independently, configure
`LD_LIBRARY_PATH` on Linux or the appropriate macOS loader search path. The Go
module contains no workspace-relative include or library paths. It does not
automatically download or install native code during a build.

## GitHub Releases

Download SDK archives from the [XConn releases](https://github.com/xconnio/xconn/releases).
Choose the archive matching your operating system and architecture.
For Go on Windows, see [Windows amd64](#windows-amd64).

Each archive has its own `.sha256` file; `SHA256SUMS` covers all archives.
For a Linux SDK, replace `VERSION` with the downloaded release number
and run these commands in the download directory.

```sh
archive=xconn-native-VERSION-x86_64-unknown-linux-gnu.tar.gz
sha256sum --check "$archive.sha256"
tar -xzf "$archive"
```

Linux/macOS SDKs are host builds, not manylinux packages. The default shared SDK
requires the system libraries recorded in `manifest.json`; use a compatible
distribution. TLS uses rustls with native certificate roots. Static Linux linking
is available separately below. The archive target describes architecture/OS;
the manifest describes the build host.

## Static Linux linking

The native crate also produces `libxconn_ffi.a`. To stage a static SDK:

```sh
cargo build --locked --profile native -p xconn-ffi
python3 scripts/package-native.py --stage-only --static --profile native target/native

export PKG_CONFIG_PATH="$PWD/target/native/lib/pkgconfig"
CGO_ENABLED=1 go build -tags xconn_static,netgo,osusergo \
  -ldflags "-linkmode external -extldflags '-static -Wl,--gc-sections'" ./path/to/application
```

Run these commands from the XConn checkout and replace the application path.
The `xconn_static` tag selects `xconn-static.pc`, which explicitly links the Rust
archive instead of a neighboring shared library. The native profile enables thin LTO, one codegen unit, and size optimization
while retaining panic unwinding. The host needs a C toolchain and static libc.
TLS uses rustls/ring; no OpenSSL development libraries are required.
Relink Go applications after rebuilding the Rust archive: Go does not track
changes to external native archives in its build cache (use `go build -a`). Static packaging supports
Linux and macOS on the build host architecture. Only Linux supports the explicit
fully static libc link command above. Certificates and any glibc runtime modules
remain system resources; this is not a hermetic cross-distribution build.

## Windows amd64

Windows archives target `x86_64-pc-windows-gnu`, using Rust's GNU toolchain and
MinGW-w64 GCC so that the static library is compatible with Go's cgo linker.
MSVC libraries, Windows ARM64 and 32-bit Windows are not included.

Extract the release `.tar.gz` archive with Windows tar or MSYS2 tar. The shared SDK
contains `lib/xconn_ffi.dll` and `lib/libxconn_ffi.dll.a`; keep the DLL and any
bundled runtime DLLs on `PATH` or beside the executable. The static SDK contains
`lib/libxconn_ffi.a` and `lib/pkgconfig/xconn-static.pc`, including the native
Windows linker dependencies reported by Rust. Both include `include/xconn.h`,
checksums and a provenance manifest.

With Go and MSYS2's MINGW64 GCC/pkg-config installed, run these from an MSYS2
MINGW64 shell, replacing `/c/path/to/sdk` with the extracted SDK directory:

```sh
export CGO_ENABLED=1
export CC=gcc
export PKG_CONFIG_PATH="$(cygpath -m /c/path/to/sdk/lib/pkgconfig)"

go build -tags xconn_static ./...
```

For shared linking, omit `-tags xconn_static` and add the shared SDK's `lib`
directory to `PATH`. A normal Go install still needs this separate SDK setup;
no Rust toolchain is required by application builds. These archives are not
MSVC SDKs. Static linking removes the XConn DLL dependency; it does not remove
Windows system-library dependencies.

## Android ARM64

The Android archive contains `lib/libxconn_ffi.so` for `arm64-v8a`, targeting
Android API 24 or newer. It uses NDK r28c (`28.2.13676358`) and supports 16 KB
page alignment. The manifest records the Android API level, NDK revision,
build host, and runtime dependencies. The Android library requires Bionic;
it cannot run on a Linux desktop despite both platforms using ELF files.

The [Dart build hook](https://docs.xconn.io/languages/dart/) downloads the native library for supported targets.
