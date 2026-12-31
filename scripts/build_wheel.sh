#!/usr/bin/env bash
# Build a wheel that contains the compiled wsx._core extension AND the wsx-gateway binary,
# so `pip install django-wsx && wsx run app:app` works with no Rust toolchain on the target.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release -p wsx-gateway
mkdir -p python/wsx/bin
cp target/release/wsx-gateway python/wsx/bin/wsx-gateway

# `include` ships the binary inside the wheel; wsx.cli.find_gateway() looks for wsx/bin/wsx-gateway.
${MATURIN:-maturin} build --release -o dist
