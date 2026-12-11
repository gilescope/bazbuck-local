#!/usr/bin/env bash
# End-to-end: real buck2 against a real bazbuck-local. Cold build, then warm
# rebuilds after `buck2 clean` that must be 100% cache hits (run.py aborts
# otherwise), including 16 MiB outputs - past the 4 MiB batch limit, so they
# round-trip through ByteStream. Needs buck2 on PATH.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cargo build --release --manifest-path "$ROOT/Cargo.toml"
python3 "$ROOT/bench/run.py" bazbuck-local --reps 1 --config 100:4096 --config 4:16777216
echo "PASS: warm builds were 100% cache hits"
