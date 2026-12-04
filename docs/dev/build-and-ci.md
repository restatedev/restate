# Build Infrastructure and CI/CD

This document describes Restate's build infrastructure, CI pipelines, and release automation. For the release process itself (versioning policy, pre-release checklist, etc.), see [release.md](./release.md).

## Contents

- [Overview](#overview)
- [Rust Build Configuration](#rust-build-configuration)
- [cargo-hakari (workspace-hack)](#cargo-hakari-workspace-hack)
- [dev-tools Image](#dev-tools-image)
- [CI Workflows](#ci-workflows)
  - [Main CI Pipeline](#main-ci-pipeline-ciyml)
  - [Docker Image Artifact Flow](#docker-image-artifact-flow)
  - [Jepsen Tests](#jepsen-tests)
  - [Docker Build Workflow](#docker-build-workflow-dockeryml)
  - [Release Workflow](#release-workflow-releaseyml)
  - [Release Build Setup](#release-build-setup-stepsrelease-build-setupyml)
- [macOS Code Signing and Notarization](#macos-code-signing-and-notarization)
- [npm Distribution](#npm-distribution)
- [Homebrew Distribution](#homebrew-distribution)
- [Helm Chart](#helm-chart)
- [Namespace Runners](#namespace-runners)
- [WarpBuild Runners](#warpbuild-runners)
- [Analytics and Observability](#analytics-and-observability)
- [Secrets Required](#secrets-required)

## Overview

Restate's build system produces:
- **Docker images**: Multi-arch (linux/amd64, linux/arm64) images for `restate-server` and `restate-cli`
- **Static binaries**: MUSL-linked Linux binaries and macOS binaries for both x86_64 and aarch64
- **Helm chart**: Kubernetes deployment chart published to GHCR

Distribution channels:
- **GitHub Releases**: Binary archives with checksums
- **Docker registries**: GHCR (`ghcr.io/restatedev/restate`, `ghcr.io/restatedev/restate-cli`) and Docker Hub (`docker.io/restatedev/restate`)
- **Homebrew**: Via the `restatedev/homebrew-tap` repository
- **npm**: `@restatedev/restate`, `@restatedev/restate-server`, `@restatedev/restatectl`
- **Helm OCI registry**: `ghcr.io/restatedev/restate-helm`

## Rust Build Configuration

The Rust build is configured through several files. When making changes, be aware of which files need to stay in sync.

| File | Purpose | Sync Requirements |
|------|---------|-------------------|
| `Cargo.toml` | Workspace members, shared package metadata (version, edition, rust-version), centralized dependencies, release profile settings | `workspace.package.version` updated for releases; `rust-version` must match `rust-toolchain.toml` |
| `rust-toolchain.toml` | Pins Rust version and components (rustfmt, clippy) for local development | Must match dev-tools image Rust version |
| `.cargo/config.toml` | Cargo behavior: `RUST_TEST_THREADS=1`, `xtask` alias, 7-day dependency cooldown (`registry.global-min-publish-age`), per-target RUSTFLAGS (unwind tables, `uuid_unstable`, `tokio_unstable`, frame pointers, static linking) | RUSTFLAGS must be duplicated in `release-build-setup.yml` ([cargo-dist#1571](https://github.com/axodotdev/cargo-dist/issues/1571)) |
| `.config/hakari.toml` | cargo-hakari configuration for workspace-hack generation | See [cargo-hakari section](#cargo-hakari-workspace-hack) |
| `.config/nextest.toml` | cargo-nextest test runner configuration (timeouts) | — |
| `deny.toml` | cargo-deny: license allowlist, advisory checks, dependency bans, source restrictions | Update when adding deps with new licenses or Git sources |
| `clippy.toml` | Clippy lint configuration (interior mutability exceptions, module inception) | — |

**When updating Rust version:**
1. Update `rust-toolchain.toml`
2. Update `workspace.package.rust-version` in `Cargo.toml`
3. Update the Rust version in the dev-tools Dockerfile
4. Release a new dev-tools image and update pins in `docker/Dockerfile` and `dist-workspace.toml`

### Dependency cooldown

`.cargo/config.toml` sets `registry.global-min-publish-age = "7 days"`, so the resolver ignores crate versions published less than a week ago unless they are already in `Cargo.lock`. This guards against freshly published malicious or broken releases. To pull in an urgent fix (e.g. a security patch) sooner:

```bash
CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow cargo update -p <crate> --precise <version>
```

### Unused dependencies

Cargo's `unused_dependencies` lint reports `[dependencies]`/`[build-dependencies]` entries that no target uses (it does not check `[dev-dependencies]`; use `just udeps` for that). CI denies Cargo lint warnings via `CARGO_BUILD_WARNINGS=deny`. Crates that do not use any code from `restate-workspace-hack` need `use restate_workspace_hack as _;` in their `lib.rs` to keep the lint quiet.

## cargo-hakari (workspace-hack)

Restate uses [cargo-hakari](https://docs.rs/cargo-hakari/latest/cargo_hakari/) to optimize build times in the workspace.

### The Problem

In a Cargo workspace, different crates may depend on the same library with different features enabled. When you build crate A, Cargo compiles the dependency with A's features. When you then build crate B (which needs different features), Cargo must recompile the dependency with the union of features. This "feature unification" causes repeated recompilation during development.

### The Solution

cargo-hakari generates a `workspace-hack` crate that depends on all workspace dependencies with all their features unified. Every crate in the workspace depends on `workspace-hack`, so the first build compiles dependencies with all features, and subsequent builds reuse those artifacts.

### Maintenance

The `workspace-hack/Cargo.toml` is auto-generated. When dependencies change:

```bash
# Regenerate workspace-hack
cargo hakari generate

# Verify all crates depend on workspace-hack
cargo hakari manage-deps
```

CI runs `cargo hakari generate --diff` to verify the workspace-hack is up to date.

**Important:** Before running cargo commands in Docker or release builds, hakari is disabled (`cargo hakari disable`) because the unified features can cause issues with cross-compilation and feature-specific code paths.

## dev-tools Image

The `ghcr.io/restatedev/dev-tools` image is a build environment used for:
1. **Docker builds**: The Dockerfile uses dev-tools as a build stage
2. **Release binary builds**: cargo-dist uses dev-tools containers for Linux MUSL builds
3. **Local development**: Can be used for cross-compilation via `just cross-build`

### What's in dev-tools

The image (defined in [github.com/restatedev/dev-tools](https://github.com/restatedev/dev-tools)) contains:

- **Rust toolchain** with targets: `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`
- **Cross-compilation toolchains**: GCC for x86_64 and aarch64, both GNU and MUSL
- **Build tools**: `just`, `cargo-chef`, `cargo-license`, `cargo-hakari`, `protobuf-compiler`, `sccache`, `buf`, `parca-debuginfo`
- **Environment variables**: Pre-configured for cross-compilation (CC, CXX, AR, linker settings, bindgen flags)

### Versioning

The dev-tools image is versioned and pinned in consuming workflows. When updating:
1. Create a tag in the dev-tools repo (e.g., `v1.15.0`)
2. The release workflow builds and pushes the image
3. Update the pinned version in `docker/Dockerfile`, `debug.Dockerfile` and `dist-workspace.toml`

## CI Workflows

### Main CI Pipeline (`ci.yml`)

Triggered on: PRs, pushes to `main`, `release/*`, and `hotfix/*` branches, and as part of releases. Existing `release-*` maintenance branches remain supported during the naming transition.

`ci.yml` is maintained directly. Cargo-dist generates `release.yml`, which calls `ci.yml` through the `local-artifacts-jobs = ["./ci", ...]` configuration in `dist-workspace.toml`.

**Jobs:**

| Job | Runner | Purpose |
|-----|--------|---------|
| `workspace-hack-check` | nscloud-ubuntu-24.04-amd64-4x16 | Verifies `cargo-hakari` workspace-hack is up to date |
| `build-and-test` | namespace-profile-restate-ci (16x64) | Runs `just verify` (lint + test + doctest) and checks that `cli/src/commands/sql_tables.rs` is up to date |
| `docker` | namespace-profile-restate-docker / -release-lite (16x64) | Builds Docker image, uploads as tarball artifact and pushes it to the Namespace registry |
| `docker-pr-cache` | namespace-profile-restate-docker-release-lite (16x64) | On `main` only: builds the PR configuration (`release-lite`, amd64, `metadata-api`) without exporting it, so PR docker builds start from a warm cache |

**Integration Tests** (run after docker build):

| Job | Description |
|-----|-------------|
| `sdk-java` | SDK-Java integration tests against built image |
| `sdk-python` | SDK-Python integration tests |
| `sdk-go` | SDK-Go integration tests |
| `sdk-typescript` | SDK-TypeScript integration tests |
| `sdk-rust` | SDK-Rust integration tests |
| `e2e` | End-to-end tests from `restatedev/e2e` |

Experimental feature tests (currently `e2e-bilrost-schema` and `e2e-write-blob-table`) run with `continue-on-error: true` and don't block merges.

A new push to a PR cancels that PR's CI run that is still in progress.

### Docker Image Artifact Flow

Integration tests need a Docker image of the Restate server built from the PR/commit being tested. This is handled through GitHub Actions artifacts:

```
┌─────────────────────────────────────────────────────────────────────────┐
│ ci.yml (restate repo)                                                   │
│                                                                         │
│  docker job ──builds──► restate.tar ──uploads──► GitHub Artifact        │
│       │                                              │                  │
│       └── needs ──────────────────────────────────────                  │
│                                                      │                  │
│  sdk-java job ◄── calls ── restatedev/sdk-java/.github/workflows/       │
│       │                    integration.yaml                             │
│       │                           │                                     │
│       │                           ▼                                     │
│       │                    downloads artifact (restate.tar)             │
│       │                    docker load                                  │
│       │                    runs tests against loaded image              │
│       │                                                                 │
│  e2e job                                                                │
│       │                                                                 │
│       ▼                                                                 │
│  docker pull <namespaceImage> (Namespace registry, pushed by docker)    │
│  docker tag ... localhost/restatedev/restate-commit-download:latest     │
│  calls restatedev/e2e action                                            │
└─────────────────────────────────────────────────────────────────────────┘
```

**How it works:**

1. The `docker` job builds the image and saves it as an OCI tarball artifact named `restate.tar`. It also pushes the image to the Namespace registry (nscr.io) under a per-run tag (`ci-<run_id>`), returned as the `namespaceImage` output
2. **Image transfer**: The e2e jobs pull the image from the Namespace registry, which is much faster than the artifact download (artifact downloads use a single connection and took from seconds to over 6 minutes). The artifact is what the SDK integration workflows, Jepsen and manual SDK integration runs fetch by PR or commit
3. **For SDK tests**: The workflow calls the SDK repo's `integration.yaml` with `restateCommit: ${{ github.sha }}`. The SDK workflow uses `actions/download-artifact` to fetch the tarball from the *calling* workflow
4. **For e2e tests**: The e2e job pulls the image and re-tags it to a known name

**Fragility points:**

- **Cross-workflow artifact access**: SDK integration workflows download artifacts from the restate workflow using `actions/download-artifact`. This relies on GitHub's artifact sharing between `workflow_call` caller and callee, which can be brittle across GitHub Actions updates
- **SDK workflow inputs**: Passing an input that a called workflow doesn't define fails the run, so an SDK repo must accept a new input before ci.yml passes it
- **Artifact naming**: The artifact must be named exactly `restate.tar` - both the upload in `docker.yml` and downloads in SDK workflows must agree
- **Artifact retention**: Artifacts are retained for 1 day (`retention-days: 1`). Long-running or queued jobs may fail if artifacts expire
- **Image tagging**: e2e tests re-tag the image to `localhost/restatedev/restate-commit-download:latest`. If this tag format changes, e2e tests break
- **Docker containerd snapshotter**: OCI-format tarballs require the containerd snapshotter feature enabled in Docker. Jobs that load the tarball must configure this explicitly

### Jepsen Tests

Jepsen tests run in [restatedev/jepsen](https://github.com/restatedev/jepsen/actions), which owns their nightly schedule. Use the [workflow inputs](https://github.com/restatedev/jepsen/blob/main/.github/workflows/jepsen.yml) to select a Restate commit, PR artifact, or container image for a manual run.

### Docker Build Workflow (`docker.yml`)

A **reusable workflow** called by this repo and many others in the restatedev org. Any repo with a `docker/Dockerfile` can use it.

**Inputs:**
- `uploadImageAsTarball`: Save image as artifact for downstream jobs
- `pushToNamespaceRegistry`: Also push the image to the Namespace registry under a per-run tag; the reference is the `namespaceImage` output
- `platforms`: Target platforms (default: `linux/arm64,linux/amd64`)
- `parca`: Split debug symbols and upload to Polar Signals
- `buildIndividually`: Build binaries separately to avoid feature unification
- `features`: Cargo features to enable
- `pushToDockerHub`: Push to Docker Hub in addition to GHCR
- `profile`: Select which Cargo profile to build
- `runnerSize`: Select a `16x` or `32x` runner; `auto` uses `32x` for Parca builds and `16x` otherwise
- `cacheOnly`: Build without exporting the image, to warm the build cache of the given profile

`pushToNamespaceRegistry` and `cacheOnly` can only be set through `workflow_call`. `workflow_dispatch` is at GitHub's 10-input limit.

**Image tags** (non-`release` profiles prefix each tag with `<profile>-`):
- Branch builds are tagged with the branch name (`/` becomes `-`). The tag moves with every rebuild of that branch.
- Release tags (`vX.Y.Z`) get semver tags (`X.Y.Z`, `X.Y.Z-<date>`, `X.Y`) and, for the newest release, `latest`.
- Any other git tag becomes the image tag as is. Use this for a custom build that must stay identifiable: push a tag and dispatch the workflow on it, e.g. `gh workflow run docker.yml --ref my-build.2` publishes `restate:my-build.2`. Such tags must not start with `v` (no image tag would be produced) and must not contain `X.Y.Z`, because that would trigger `release.yml`.

**Build optimizations:**
- Builds run on a BuildKit builder inside the runner, not on Namespace's shared Remote Builders. Every build in the workspace, PRs included, can write to the Remote Builders' cache, so a PR could plant artifacts that a later `main` or release build picks up
- The builder keeps its layer cache and the Dockerfile's `sccache` cache mount (`/var/cache/sccache`) in the cache volume of the job's Namespace runner profile, one volume per profile and repository. The profiles only let `main` commit, so release and `main` builds only reuse what `main` built:
  - `restate-docker` (16x64): `release` and other Cargo profiles
  - `restate-docker-release-lite` (16x64): PR builds, warmed on `main` by `docker-pr-cache`. A separate volume keeps it from overwriting the `release` builds' commits, since both run on every `main` push
  - `restate-docker-32x` (32x128): Parca (release) builds and `runnerSize: 32x`. Nothing builds these on `main`, so they start cold
- `~/.cargo/registry` and `~/.cargo/git` come from the same volume, because `cargo hakari disable` resolves the workspace and downloads every crate
- The Dockerfile cross-compiles the binaries on the build platform, so a multi-platform build only emulates (QEMU) the arm64 runtime stage's package installs
- PRs build with `release-lite`. Main's `docker` job builds `release`, so `docker-pr-cache` warms the `release-lite` cache on `main`

### Release Workflow (`release.yml`)

Triggered by pushing a version tag (e.g., `v1.0.0`). Orchestrated by [cargo-dist](https://opensource.axo.dev/cargo-dist/), which is configured in `dist-workspace.toml`.
`release.yml` is generated with `dist generate`.

**Phases:**

1. **Plan**: Determines what to build based on `dist-workspace.toml`
2. **Build local artifacts**: Platform-specific binaries
   - macOS builds on `warp-macos-latest-arm64-6x` (x86_64 cross-compiled from ARM)
   - Linux MUSL builds in dev-tools containers on `warp-ubuntu-latest-*-32x`
3. **Custom CI**: Runs full test suite
4. **Docker build**: Builds release Docker images with debug symbols for Parca
5. **Build global artifacts**: Checksums, Homebrew formulae
6. **Notarize**: macOS binary notarization
7. **Host**: Creates GitHub Release, uploads artifacts
8. **Publish**: Homebrew, Docker push, npm, release notes
9. **Post-announce**: Helm chart

### Release Build Setup (`steps/release-build-setup.yml`)

The binary build jobs in the release workflow are configured via `.github/workflows/steps/release-build-setup.yml`, referenced in `dist-workspace.toml` as `github-build-setup`. This file runs before cargo-dist builds binaries and handles setup that cargo-dist doesn't do automatically.

**What it does:**

- **Installs tools** (macOS only, since Linux uses the dev-tools container): `cargo-license`, `just`
- **Disables hakari**: `cargo hakari disable` to avoid feature unification issues
- **Generates NOTICE file**: `just notice-file` creates the third-party license attribution
- **Sets environment variables**:
  - `MACOSX_DEPLOYMENT_TARGET=10.14.0` for macOS compatibility
  - `CODESIGN_OPTIONS=runtime` for hardened runtime (required for notarization)
  - `RUSTFLAGS` with `-C force-unwind-tables --cfg uuid_unstable --cfg tokio_unstable`
  - Cross-compilation variables for krb5 and sasl2 (`krb5_cv_attr_constructor_destructor`, etc.)

**Why this duplication exists:**

Some of this setup duplicates what's in `docker/Dockerfile` or `.cargo/config.toml`:

- The RUSTFLAGS are defined in `.cargo/config.toml`, but cargo-dist doesn't read that file ([cargo-dist#1571](https://github.com/axodotdev/cargo-dist/issues/1571))
- The cross-compilation env vars are set in both the Dockerfile and here because Linux MUSL builds run in the dev-tools container, but macOS builds run directly on runners
- Tool installation happens in dev-tools for Linux, but must be done explicitly for macOS

When adding new environment variables or build requirements, you may need to update both this file and the Dockerfile to keep them in sync.

## macOS Code Signing and Notarization

macOS binaries are signed and notarized for Gatekeeper compliance:

1. **Signing** (during build): Uses `CODESIGN_CERTIFICATE`, `CODESIGN_CERTIFICATE_PASSWORD`, `CODESIGN_IDENTITY` secrets
2. **Hardened runtime**: `CODESIGN_OPTIONS="runtime"` enables hardened runtime which is required for notarization
3. **Notarization** (`notarize.yml`): Submits signed binaries to Apple's notary service using `xcrun notarytool`

Required secrets:
- `CODESIGN_CERTIFICATE`: Base64-encoded .p12 certificate
- `CODESIGN_CERTIFICATE_PASSWORD`: Certificate password
- `CODESIGN_IDENTITY`: Team ID for signing
- `NOTARY_APPLE_ID`: Apple ID for notarization
- `NOTARY_APP_SPECIFIC_PASSWORD`: App-specific password for notarization

## npm Distribution

The npm packages use a platform-specific binary architecture:

```
@restatedev/restate           # Base package (TypeScript wrapper)
├── @restatedev/restate-linux-x64    # Optional dependencies
├── @restatedev/restate-linux-arm64
├── @restatedev/restate-darwin-x64
└── @restatedev/restate-darwin-arm64
```

The base package (`npm/restate/`) contains a TypeScript wrapper that:
1. Detects the current platform (`os.platform()`, `os.arch()`)
2. Resolves the appropriate binary from optional dependencies
3. Spawns the binary with passed arguments

**Why this approach?** Unlike cargo-dist's default npm support (which downloads binaries in a postinstall script), this approach:
- Hosts binaries directly on npm
- Works in environments that block postinstall network requests
- Supports `--tag next` for prereleases

The platform-specific packages are generated during release using `npm/package.json.tmpl`.

## Homebrew Distribution

Homebrew formulae are generated by cargo-dist and published to `restatedev/homebrew-tap`.

**Custom handling (`homebrew.yml`):**
1. Download URLs are rewritten to use Scarf gateway for anonymized download analytics
2. Formulae are styled with `brew style --fix`
3. Prereleases are committed but **not pushed** (Homebrew doesn't support prerelease versions)

## Helm Chart

The Helm chart (`charts/restate-helm/`) is published to GHCR as an OCI artifact.

**Version sync:** The chart version in `Chart.yaml` must match the release version. The `helm.yml` workflow validates this before publishing.

## Namespace Runners

The workflows that run on pull requests (`ci.yml`, `docker.yml` and `deps.yml`) use [Namespace](https://namespace.so/) runners instead of GitHub-hosted runners. The other workflows still use [WarpBuild runners](#warpbuild-runners). Most jobs select a machine shape directly by label. Jobs whose caches feed `main` and release builds use runner profiles (`namespace-profile-<name>`) configured in the Namespace workspace: `restate-ci`, `restate-docker`, `restate-docker-release-lite` and `restate-docker-32x`. Each has a 100 GB cache volume with protected branches set to `main`. Inspect them with `nsc github profile list -o json`.

**Runner naming:**
- `nscloud-ubuntu-24.04-amd64-<cpu>x<mem>`: Linux x64, e.g. `16x64` is 16 vCPUs and 64 GB
- `nscloud-ubuntu-24.04-arm64-<cpu>x<mem>`: Linux ARM64
- Appending `-with-cache` attaches a cache volume. `nscloud-cache-size-<n>gb` sets its size and `nscloud-cache-tag-<tag>` selects which volume. A job forks the volume's last committed state and commits it back when it succeeds; the last write wins
- Labels come from the workflow file, which a pull request can change, so commit restrictions set by label (`nscloud-cache-allow-commit-from-<branch>`) only guard against mistakes. A profile's protected branches are enforced by Namespace, and a label job can't reach a profile's volume even by naming its tag

**Cache integration:**
- `namespacelabs/nscloud-cache-action` with `cache: rust` mounts `~/.cargo/registry`, `~/.cargo/git` and `./target` from the cache volume. `build-and-test` uses the `restate-ci` profile's volume, which only `main` commits. PRs and other branches start from `main`'s cache and their changes are discarded
- `.github/actions/prune-rust-target` empties `target/` when the Rust toolchain changed since the last build. Nothing else prunes the volume, and a volume that outgrows its size is not cloned for the next job, which then starts empty
- Docker builds (`docker.yml`) run on the runner's own builder, whose layer and cache-mount caches live in a profile cache volume that only `main` commits; see [Docker Build Workflow](#docker-build-workflow-dockeryml)
- The Namespace registry (nscr.io) is used to pass the CI image to the e2e jobs. Runners are already logged in, and `$NSC_CONTAINER_REGISTRY` holds the registry address. CI images (`restate:ci-<run_id>`) don't expire unless an expiry policy is set on the repository (`nsc registry policy set`)

## WarpBuild Runners

The release workflow (`release.yml` and the workflows it calls, except `ci.yml` and `docker.yml`), `docker-tools.yml`, `hack-clippy.yml` and `pullfrog.yml` still use [WarpBuild](https://warpbuild.com/) runners:

**Benefits:**
- Larger machines at lower cost (up to 32x runners for release builds)
- Unlimited build cache
- Faster checkout and artifact operations

**Runner naming:**
- `warp-ubuntu-latest-x64-{2,4,16,32}x`: Linux x64 with N cores
- `warp-ubuntu-latest-arm64-{2,4,32}x`: Linux ARM64
- `warp-macos-latest-arm64-6x`: macOS ARM64

**Cache integration:**
- `WarpBuilds/rust-cache@v2`: Fork of Swatinem/rust-cache using WarpBuild cache
- `WarpBuilds/cache@v1`: General-purpose cache action
- Docker layer caching via GHA cache proxy (`cache-from: type=gha,url=http://127.0.0.1:49160/`)

## Analytics and Observability

### Scarf Gateway

Download URLs in Homebrew formulae and GitHub release notes use Scarf gateway (`restate.gateway.scarf.sh`) to collect anonymous download statistics without affecting functionality.

The npm packages use `@scarf/scarf` as a dependency for similar analytics.

### Polar Signals / Parca

Release Docker images have debug symbols uploaded to [Polar Signals](https://www.polarsignals.com/):

1. **During build**: `parca-debuginfo upload` sends symbols to `grpc.polarsignals.com`
2. **Symbols are stripped**: The binary in the image has symbols removed, with GNU debuglink preserved
3. **Download script**: `/usr/local/bin/download-restate-debug-symbols.sh` in the image can fetch symbols by build ID

**Benefits:**
- Smaller Docker images (stripped binaries)
- Rich profiling with Parca (symbols resolved automatically via debuginfod)
- Manual symbol download for debugging with other tools

## Secrets Required

| Secret | Purpose |
|--------|---------|
| `CODESIGN_CERTIFICATE` | macOS code signing certificate (base64 .p12) |
| `CODESIGN_CERTIFICATE_PASSWORD` | Certificate password |
| `CODESIGN_IDENTITY` | Apple Team ID |
| `NOTARY_APPLE_ID` | Apple ID for notarization |
| `NOTARY_APP_SPECIFIC_PASSWORD` | App-specific password |
| `NPM_TOKEN` | npm publish token |
| `HOMEBREW_APP_PRIVATE_KEY` | Private key of the GitHub App for pushing to homebrew-tap (its Client ID is the `HOMEBREW_APP_CLIENT_ID` variable) |
| `PARCA_TOKEN` | Polar Signals API token |
| `DOCKER_USERNAME` | Docker Hub username |
| `DOCKER_PASSWORD` | Docker Hub password/token |
