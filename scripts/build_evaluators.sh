#!/usr/bin/env bash
# Builds the local WebAssembly evaluator and guest template modules into priv/:
#   - priv/evaluators/eval_js.wasm  (zero-import ES2023 JavaScript via boa_engine)
#   - priv/evaluators/ftlc.wasm     (self-hosted FTLC C23/C++23 -> wasm32-wasi compiler)
#   - priv/guests/chat_agent.wasm   (built-in conversational + tool-calling guest)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="$ROOT/priv/evaluators"
GUEST_DIR="$ROOT/priv/guests"
FTLC_VERSION="${FTLC_VERSION:-0.5.4}"
mkdir -p "$OUT_DIR" "$GUEST_DIR"

echo "==> Building chat_agent.wasm (Rust -> wasm32-unknown-unknown)..."
(cd "$ROOT/guests/chat_agent" && cargo build --release --target wasm32-unknown-unknown)
cp "$ROOT/guests/chat_agent/target/wasm32-unknown-unknown/release/chat_agent.wasm" "$GUEST_DIR/chat_agent.wasm"

echo "==> Building eval_js.wasm (Rust -> wasm32-unknown-unknown)..."
(cd "$ROOT/guests/eval_js" && cargo build --release --target wasm32-unknown-unknown)
cp "$ROOT/guests/eval_js/target/wasm32-unknown-unknown/release/eval_js.wasm" "$OUT_DIR/eval_js.wasm"

echo "==> Building self-hosted ftlc.wasm (rysana-os/ftlc ${FTLC_VERSION})..."
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

if command -v ftlc >/dev/null 2>&1; then
  FTLC_BIN="$(command -v ftlc)"
else
  ARCH="$(uname -m)"
  case "$ARCH" in
    x86_64)
      ASSET="ftlc-x64-linux"
      EXPECTED_SHA="34b5bee74a1f50a0aeea374d0bfaa38757973dea15dae98f3fb5132285d7d3f7"
      ;;
    aarch64|arm64)
      ASSET="ftlc-a64-linux"
      EXPECTED_SHA="1e63ac208841fcfb80c8973afe1ff97ba67f9b5726decf472aec80c090d60ac5"
      ;;
    *)
      echo "Unsupported architecture for FTLC bootstrap: $ARCH" >&2
      exit 1
      ;;
  esac
  curl -fsSL "https://github.com/rysana-os/ftlc/releases/download/${FTLC_VERSION}/${ASSET}" -o "$WORK/ftlc"
  echo "${EXPECTED_SHA}  $WORK/ftlc" | sha256sum -c -
  chmod +x "$WORK/ftlc"
  FTLC_BIN="$WORK/ftlc"
fi

git clone --depth 1 --branch "${FTLC_VERSION}" https://github.com/rysana-os/ftlc.git "$WORK/ftlc-src"
cd "$WORK/ftlc-src"
mkdir -p build/gen/wasm32-wasi build/wasm32-wasi
"$FTLC_BIN" -std=c++23 -O3 src/tools/mkembed.cpp -o build/mkembed
build/mkembed src build/gen/wasm32-wasi wasm32-wasi
"$FTLC_BIN" -std=c++23 -O3 -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/tools/mkimage.cpp -o build/mkimage-wasm32-wasi
build/mkimage-wasm32-wasi build/gen/wasm32-wasi/libimage.bin build/gen/wasm32-wasi/libimage_embed.cpp
"$FTLC_BIN" -std=c++23 -O3 -Wall -Wextra -Wno-unused-parameter -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/unity.cpp -static -o build/cross-wasm32-wasi
./build/cross-wasm32-wasi -std=c++23 -O3 -Wall -Wextra -Wno-unused-parameter -DFTL_ARCH_WASM32 -DFTL_OS_WASI -Isrc -Ibuild/gen/wasm32-wasi src/unity.cpp -o build/wasm32-wasi/ftlc.wasm

cp build/wasm32-wasi/ftlc.wasm "$OUT_DIR/ftlc.wasm"
ls -lh "$GUEST_DIR/chat_agent.wasm" "$OUT_DIR/eval_js.wasm" "$OUT_DIR/ftlc.wasm"
