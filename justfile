default:
    @just --list

check:
    cargo check

test:
    cargo test

run config="hermes.toml":
    cargo run -- --config {{config}}

build:
    cargo build --release

build-linux target="x86_64-unknown-linux-musl":
    #!/usr/bin/env sh
    set -eu

    # Detect musl C compiler: prefer full cross-toolchain, fall back to musl-gcc wrapper.
    if command -v x86_64-unknown-linux-musl-gcc >/dev/null 2>&1; then
        cc=x86_64-unknown-linux-musl-gcc
        cxx=x86_64-unknown-linux-musl-g++
    elif command -v x86_64-linux-musl-gcc >/dev/null 2>&1 && command -v x86_64-linux-musl-g++ >/dev/null 2>&1; then
        cc=x86_64-linux-musl-gcc
        cxx=x86_64-linux-musl-g++
    elif command -v musl-gcc >/dev/null 2>&1; then
        cc=musl-gcc
        cxx="${CXX:-g++}"
    else
        printf 'error: no musl C compiler found. Install musl-tools or a musl cross-toolchain.\n' >&2
        exit 1
    fi

    # Stub curl header to work around librdkafka bug: config.h defines
    # WITH_OAUTHBEARER_OIDC as 0 but source uses #ifdef (checks existence,
    # not value), so curl/curl.h gets included even though curl is disabled.
    stubdir=$(mktemp -d)
    trap 'rm -rf "$stubdir"' EXIT
    mkdir -p "$stubdir/curl"
    touch "$stubdir/curl/curl.h"

    CC_x86_64_unknown_linux_musl="$cc" \
    CXX_x86_64_unknown_linux_musl="$cxx" \
    CMAKE_INCLUDE_PATH="$stubdir" \
    CFLAGS="-I$stubdir" \
    cargo build --release --target {{target}}
