#!/usr/bin/env bash
# Install cargo-zigbuild + zig (pinned) into a venv on PATH: cross-builds the
# macOS targets on Linux, since hosted macOS runners are often unavailable.
set -euo pipefail
venv="$RUNNER_TEMP/zigbuild"
python3 -m venv "$venv"
"$venv/bin/pip" install --quiet cargo-zigbuild==0.24.1 ziglang==0.17.0.post0
echo "$venv/bin" >> "$GITHUB_PATH"
# zig's macOS headers lack sys/syscall.h, which jemalloc's C build includes.
inc="$GITHUB_WORKSPACE/.github/zig-macos-include"
for t in aarch64_apple_darwin x86_64_apple_darwin; do
  echo "CFLAGS_$t=-I$inc" >> "$GITHUB_ENV"
done
