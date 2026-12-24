set positional-arguments := true

export RUST_BACKTRACE := env_var_or_default("RUST_BACKTRACE", "short")
export DOCKER_PROGRESS := env_var_or_default('DOCKER_PROGRESS', 'auto')
export RESTATE_TEST_PORTS_POOL := "/tmp/restate_tests_ports_pool"

dev_tools_image := "ghcr.io/restatedev/dev-tools:latest"

# Docker image name & tag. We detect git first, then Sapling (sl), and fall back
# to "unknown" when neither works, so evaluation doesn't crash inside the docker
# build context where the worktree's `.git` pointer references a non-existent host path.
docker_repo := "localhost/restatedev/restate"
docker_tag := ```
    if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
        echo "$(git rev-parse --abbrev-ref HEAD | sed 's|/|.|g').$(git rev-parse --short HEAD)"
    elif command -v sl >/dev/null 2>&1 && sl root >/dev/null 2>&1; then
        bookmark="$(sl log -r . -T '{activebookmark}' 2>/dev/null | sed 's|/|.|g')"
        hash="$(sl log -r . -T '{node|short}' 2>/dev/null)"
        if [ -n "$bookmark" ]; then echo "$bookmark.$hash"; else echo "$hash"; fi
    else
        echo unknown
    fi
    ```
docker_image := docker_repo + ":" + docker_tag

features := ""
libc := "gnu"
arch := "" # use the default architecture
os := "" # use the default os
profile := "release" # cargo profile used by the `docker` recipe
auditable := "false" # "true" makes `build` embed the crate list with cargo-auditable, for SBOM scanners

_cargo_build := if auditable == "true" { "auditable build" } else { "build" }

_features := if features == "all" {
        "--all-features"
    } else if features != "" {
        "--features=" + features
    } else { "" }

# Features for testing. On Linux we can use --all-features. On other platforms (e.g., macOS),
# we must compute a safe feature list because:
#
# 1. "taskdump" only compiles on Linux (tokio/taskdump)
#
# 2. Cargo's `dep:` syntax suppresses implicit features. When a crate uses `dep:foo` in its
#    features table but doesn't define an explicit `foo` feature, the implicit `foo` feature
#    is suppressed. If another crate in the workspace DOES have a `foo` feature, then
#    `--features=foo` will fail because Cargo tries to enable it on ALL crates.
#
#    Example: restate-serde-util has `proto = ["dep:prost", ...]` but no `prost` feature,
#    while restate-test-util has `prost = ["dep:prost"]`. Running `--features=prost` fails
#    on restate-serde-util with "does not have feature prost".
#
# The script below extracts all features from restate-* crates and subtracts:
#   - Features that are suppressed (dep:X used but X not a feature key in that crate)
#   - Platform-specific features (taskdump)
#   - The "default" pseudo-feature
_test_features := if os() == "linux" {
        "--all-features"
    } else {
        "--features=" + `cargo metadata --format-version=1 --no-deps 2>/dev/null | jq -r '
            [.packages[] | select((.name | startswith("restate")) and (.name != "restate-benchmarks"))] |
            ([.[].features | keys[]] | unique) -
            ([.[] | (.features | keys) as $k |
              [.features[][] | strings | select(startswith("dep:")) | .[4:]] |
              map(select(IN($k[]) | not))[]] | unique) -
            ["default", "taskdump"] |
            sort | join(",")'`
    }

_arch := if arch == "" {
        arch()
    } else if arch == "amd64" {
        "x86_64"
    } else if arch == "x86_64" {
        "x86_64"
    } else if arch == "arm64" {
        "aarch64"
    } else if  arch == "aarch64" {
        "aarch64"
    } else {
        error("unsupported arch=" + arch)
    }

_docker_arch := if _arch == "x86_64" {
        "amd64"
    } else if _arch == "aarch64" {
        "arm64"
    } else {
        _arch
    }

_os := if os == "" {
        os()
    } else {
        os
    }

_os_target := if _os == "macos" {
        "apple-darwin"
    } else if _os == "linux" {
        "unknown-linux"
    } else {
        error("unsupported os=" + _os)
    }

_default_target := `rustc -vV | sed -n 's|host: ||p'`
target := _arch + "-" + _os_target + if _os == "linux" { "-" + libc } else { "" }
_resolved_target := if target != _default_target { target } else { "" }
_target-option := if _resolved_target != "" { "--target " + _resolved_target } else { "" }

_flamegraph_options := if os() == "macos" { "--root" } else { "" }

clean:
    cargo clean

fmt:
    cargo fmt --all

check-fmt:
    cargo fmt --all -- --check

clippy: (_target-installed target)
    cargo clippy {{ _target-option }} --all-targets --workspace -- -D warnings

hack-clippy: (_target-installed target)
    cargo hack clippy {{ _target-option }} --all-targets --workspace --each-feature -- -D warnings

# Runs all lints (fmt, clippy, deny)
lint: check-fmt clippy check-deny

# Extract dependencies
chef-prepare:
    cargo chef prepare --recipe-path recipe.json

# Compile dependencies
chef-cook *flags: (_target-installed target)
    cargo chef cook --recipe-path recipe.json {{ _target-option }} {{ _features }} "$@"

build *flags: (_target-installed target)
    cargo {{ _cargo_build }} {{ _target-option }} {{ _features }} "$@"

build-tools *flags: (_target-installed target)
    cd {{justfile_directory()}}/tools/xtask; cargo build {{ _target-option }} {{ _features }} "$@"

# Might be able to use cross-rs at some point but for now it could not handle a container image that
# has a rust toolchain installed. Alternatively, we can create a separate cross-rs builder image.
cross-build *flags:
    #!/usr/bin/env bash
    if [[ {{ target }} =~ "linux" ]]; then
      docker run --rm -it -v `pwd`:/restate:Z -w /restate {{ dev_tools_image }} just _resolved_target={{ target }} features={{ features }} build "$@"
    elif [[ {{ target }} =~ "darwin" ]]; then
      if [[ {{ os() }} != "macos" ]]; then
        echo "Cannot built macos target on non-macos host";
      else
        just _resolved_target={{ target }} features={{ features }} build "$@";
      fi
    else
      echo "Unsupported target: {{ target }}";
    fi

print-target:
    @echo {{ _resolved_target }}

run *flags: (_target-installed target)
    cargo run {{ _target-option }} "$@"

test: (_target-installed target)
    # remove possible old test ports
    rm -rf {{RESTATE_TEST_PORTS_POOL}}
    cargo nextest run {{ _target-option }} {{ _test_features }}

test-package package *flags:
    shift && cargo nextest run {{ _test_features }} --no-capture --package {{ package }} "$@"

doctest:
    cargo test --doc

# Runs lints and tests
verify: lint test doctest

docker:
    # podman builds do not work without --platform set, even though it claims to default to host arch
    docker buildx build . --platform linux/{{ _docker_arch }} --file docker/Dockerfile --tag={{ docker_image }} --progress='{{ DOCKER_PROGRESS }}' --build-arg RESTATE_FEATURES={{ features }} --build-arg CARGO_PROFILE={{ profile }} --load

docker-debug:
    # podman builds do not work without --platform set, even though it claims to default to host arch
    docker buildx build . --platform linux/{{ _docker_arch }} --file docker/debug.Dockerfile --tag={{ docker_image }} --progress='{{ DOCKER_PROGRESS }}' --build-arg RESTATE_FEATURES={{ features }} --load

[arg("profile", long)]
docker-local-fedora profile="dev":
    #!/usr/bin/env bash
    set -euo pipefail
    # Build the restate-server binary locally
    just arch={{ _arch }} features={{ features }} build --profile="$1" -p restate-server
    # Stage the binary in a temp dir inside the build context.
    # Hard-link to avoid copying the (large) binary.
    mkdir -p ./.docker-local-cache
    trap 'rm -rf "./.docker-local-cache"' EXIT
    case "$1" in
      dev|test) profile_dir=debug ;;
      release|bench) profile_dir=release ;;
      *) profile_dir="$1" ;;
    esac
    cp -l "target/$profile_dir/restate-server" "./.docker-local-cache/restate-server" 2>/dev/null || cp "target/$profile_dir/restate-server" "./.docker-local-cache/restate-server"
    # Build the Docker image using the local.Dockerfile
    docker buildx build . --platform linux/{{ _docker_arch }} --file docker/local-fedora.Dockerfile --build-arg RESTATE_BINARY_PATH="./.docker-local-cache/restate-server" --tag={{ docker_image }} --progress='{{ DOCKER_PROGRESS }}' --load

notice-file:
    cargo license -d -a --avoid-build-deps --avoid-dev-deps {{ _features }} | (echo "Restate Runtime\nCopyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH <code@restate.dev>\n" && cat) > NOTICE

generate-config-schema:
    cargo xtask generate-config-schema > restate_config_schema.json

check-deny:
    #!/usr/bin/env bash
    # cargo-deny-action runs as a standalone workflow in CI
    if [[ -z "$CI" ]]; then
        cargo deny --all-features check
    fi

flamegraph *flags:
    cargo flamegraph {{ _flamegraph_options }} "$@"

udeps *flags:
    RUSTC_BOOTSTRAP=1 cargo udeps --all-features --all-targets "$@"

_target-installed target:
    #!/usr/bin/env bash
    set -euo pipefail
    if ! rustup target list --installed |grep -qF '{{ target }}' 2>/dev/null ; then
        rustup target add '{{ target }}'
    fi

check-license-headers:
    tools/scripts/check-license-headers
