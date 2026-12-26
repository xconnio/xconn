# Releases

Use one version and one root Git tag for the native SDK, public Rust crates and
language bindings. For example, `v0.6.0` releases version `0.6.0` everywhere.
The only additional tag is `bindings/go/v0.6.0`, required by Go for the module in
`bindings/go`; **Create release tag** creates both together.

| Distribution | Workflow | Starts after |
| --- | --- | --- |
| Native SDK archives on GitHub | `native-release.yaml`, from the `native-build.yaml` archives | Root tag push |
| `wampproto`, `xconn-framing`, `xconn-crypto`, `xconn-core`, `xconn-iam`, `xconn-webrtc`, `xconn` on crates.io | `crates-release.yaml` | Root tag push |
| `@xconnio/xconn` on npm | `npm-release.yaml` | Root tag push |
| `xconn` ABI3 wheels/source on PyPI | `python-release.yaml` | Root tag push |
| `xconn` on pub.dev | `dart-release.yaml`, called by the SDK workflow | SDK publication |
| Go submodule tag | `create-release.yaml` | Created with the root tag |

## Prepare and release

1. Open **Actions → Prepare release → Run workflow**, select `main`, and enter
   the new version without `v` (for example `0.6.0`). It opens a
   `release/v0.6.0` branch and PR with package versions, local Rust dependency
   requirements, lockfiles, the installer default and changelog headings updated.
   It rejects versions that are not newer and never overwrites an existing branch.
2. Review the PR and fill in the new changelog sections. SDK checksums remain
   pinned to the existing SDK until release packaging generates the new values.
   To prepare locally instead, run `python3 ci/prepare_release.py VERSION`.
   Verify with `python3 ci/release_version.py vVERSION`.
3. Land the release preparation on main. **Native SDK build** builds and tests
   the SDKs for every platform there, because the version has no tag yet. Wait
   for it and for CI to pass. Every later commit on main starts a new build until
   you tag the version, so avoid landing other changes in between.
4. Open **Actions → Create release tag → Run workflow**, select `main`, and
   enter the version without `v` (for example `0.6.0`). The workflow checks all
   package versions and requires main CI and the SDK build for that commit
   to have succeeded. It creates a new tag and starts the release workflows.

   Alternatively, tag the reviewed main commit locally and push both tags:

   ```sh
   git tag -a v0.6.0 -m 'XConn 0.6.0'
   git tag -a bindings/go/v0.6.0 -m 'XConn 0.6.0'
   git push --atomic origin v0.6.0 bindings/go/v0.6.0
   ```

   Go users can select the new version as soon as it is tagged, but need its native SDK
   to build. That is available once the SDK workflow finishes.

Approve publishing environments if they require review. Builds and registry
publications run independently; a failure does not roll back an already-published
package. Retry the failed jobs from their original run. Never move a published
tag or replace a release asset to retry a release.

The SDK workflow publishes the archives built on main and never rebuilds them. It
needs a build of the exact tagged commit, whose archives GitHub keeps for a limited time.
If they are missing, rerun all jobs of that commit's **Native SDK build**, then the failed
release job. Before tagging locally, check that the build succeeded:

```sh
GITHUB_REPOSITORY=xconnio/xconn ci/find-sdk-build.sh "$(git rev-parse HEAD)"
```

The existing `v0.1.5` tag predates this automation and is left untouched. These
workflows apply to a fresh tag created after they land.

## One-time publisher configuration

Create GitHub environments named `npm`, `pypi`, `pub.dev` and `crates.io`. They can
require reviewer approval. Registry authentication uses short-lived OIDC tokens;
no registry token is stored in this repository.

- npm: configure the `@xconnio/xconn` trusted publisher for owner `xconnio`, repository `xconn`,
  workflow `npm-release.yaml`, environment `npm`.
- PyPI: configure the `xconn` project's GitHub trusted publisher
  for owner `xconnio`, repository `xconn`, workflow `python-release.yaml`,
  environment `pypi`.
- pub.dev: enable GitHub Actions publishing for `xconn` from `xconnio/xconn`,
  with tag pattern `v{{version}}` and required environment `pub.dev`.
- crates.io: configure all seven crates, including the renamed `xconn`, for repository
  `xconnio/xconn`, workflow `crates-release.yaml`, environment `crates.io`.
  The authentication action obtains and revokes a temporary publishing token.

For the release workflows, create a GitHub App with **Contents: read and write**
and **Pull requests: read and write**, then install it only on `xconnio/xconn`. Set the repository Actions variable
`RELEASE_APP_ID` to its App ID and Actions secret
`RELEASE_APP_PRIVATE_KEY` to its generated private key. The workflow requests a
short-lived token scoped to this repository and revokes it afterward. Existing
tags are rejected and never moved. Only **Prepare release** creates a version
commit and PR; **Create release tag** only tags the reviewed main commit.

If the App is already installed, add its Pull requests permission and approve
the updated installation permissions. The existing App ID and private key
remain valid.

The App token is needed because tags pushed with the built-in `GITHUB_TOKEN`
do not start other workflows. See [GitHub's workflow triggering documentation](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow).

See the official [PyPI trusted publishing guide](https://docs.pypi.org/trusted-publishers/using-a-publisher/),
[pub.dev automation guide](https://dart.dev/tools/pub/automated-publishing), and
[crates.io authentication action](https://github.com/rust-lang/crates-io-auth-action)
for registry setup.

## Package names in 0.6.0

This release uses `xconn` for the Rust crate, Python distribution and import,
and Dart package and import. The npm package is `@xconnio/xconn`; Go imports
`github.com/xconnio/xconn/bindings/go`. Supporting crates and the native SDK
archive names are unchanged.

Python and Dart reuse the names of the older XConn implementations. Python's
previous `xconn` release was 0.5.1; 0.6.0 makes the consolidated implementation
the newer release. Existing `xconn-core`, `xconn_core`, and `@xconnio/core`
packages remain published under their original names and are not aliases.

Before tagging, configure the trusted publishers on the new package names.
PyPI and pub.dev settings for the old core packages do not carry over. The
first crates.io publication may need maintainer authentication before its
trusted publisher can be configured. Configure npm's publisher for
`@xconnio/xconn`; its initial publication may require maintainer authentication.

Land and publish XConn before merging consumer dependency updates. Regenerate
consumer lockfiles from the published 0.6.0 packages; local development
overrides are only for testing before publication.

## What is verified

SDK builds retain the Linux x86-64/ARM64, macOS ARM64, Windows amd64 GNU and
Android ARM64 matrix. Shared/static archives include headers, pkg-config files,
checksums and build provenance. C and Go consumers verify host linking; Android
checks verify ELF/API compatibility. See [native installation](native-install.md).

The Rust job verifies and publishes crates in dependency order, ending with `xconn-webrtc` and `xconn`.
Manual runs verify all seven crates without uploading. On retry, already-published
versions are skipped without replacement.
Cargo waits for newly uploaded dependencies to appear in the registry index.

The npm workflow tests the packed package, including browser WebRTC and
WebTransport. The Python matrix builds Linux x86-64/ARM64 manylinux 2.28 wheels
and a macOS ARM64 wheel, checks repaired metadata and installed native crypto, and
publishes one source archive plus the wheels. Python/Go consumers do not need to
build Rust when using the supported published artifacts.

Dart packaging reads `SHA256SUMS` from that tag's completed SDK release and
replaces only `nativeSdkVersion` and `nativeSdkChecksums` in its staged source.
Those generated values are included in the tested package artifact. This avoids
a second source commit after the SDK build while keeping every downloaded
archive pinned by its exact checksum. Publication installs and publishes that
same staged package. Its consumer smoke test verifies automatic native-library
download and loading without a Rust toolchain.

The npm, Python and crates.io workflows can also run manually to build/test
without publishing. Manual runs never publish. To retry publication, rerun the failed jobs from
the original tag-push run. This also preserves the tag-push identity required
by pub.dev.

No package version or tag is changed automatically on main. Source changes,
version updates, the root tag, and any environment approvals remain maintainer
choices.
