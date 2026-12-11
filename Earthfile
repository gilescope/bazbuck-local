VERSION 0.8

# Local repro of CI's macOS cross-build (Linux + cargo-zigbuild), on Ubuntu LTS:
#
#   rth +macos-cross        # both darwin targets, all targets, as CI's build-macos
#
# It runs .github/install-zigbuild.sh with the GitHub Actions variables it
# expects, so the container and CI set up zig the same way.

FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
ENV LC_ALL=C.UTF-8
ENV TZ=UTC
WORKDIR /src

toolchain:
    RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl build-essential python3-venv && rm -rf /var/lib/apt/lists/*
    ENV RUSTUP_HOME=/opt/rustup
    ENV CARGO_HOME=/opt/cargo
    ENV PATH=/opt/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
    RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none
    # rustup reads the pinned channel from rust-toolchain.toml.
    COPY rust-toolchain.toml .
    RUN rustup toolchain install && rustup target add aarch64-apple-darwin x86_64-apple-darwin
    COPY .github/install-zigbuild.sh .github/install-zigbuild.sh
    COPY .github/zig-macos-include .github/zig-macos-include
    ENV RUNNER_TEMP=/opt
    ENV GITHUB_WORKSPACE=/src
    RUN GITHUB_PATH=/opt/gh-path GITHUB_ENV=/opt/gh-env .github/install-zigbuild.sh
    ENV PATH=/opt/zigbuild/bin:/opt/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

macos-cross:
    FROM +toolchain
    COPY --dir Cargo.toml Cargo.lock .cargo src tests examples README.md ./
    RUN set -a && . /opt/gh-env && set +a && \
        for t in aarch64-apple-darwin x86_64-apple-darwin; do \
            cargo zigbuild --all-targets --locked --target "$t" || exit 1; \
        done
