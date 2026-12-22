#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"

TMPDIR_SAN="$(mktemp -d "${TMPDIR:-/tmp}/piccolortc-san.XXXXXX")"
trap 'rm -rf "$TMPDIR_SAN"' EXIT

echo "[1/4] Checking qa_signal.h as strict C11..."
clang -std=c11 -fsyntax-only -Wall -Wextra -Werror -Wpedantic \
    "$ROOT/crates/media-signal-ffi/include/qa_signal.h"

echo "[2/4] Building host media-signal-ffi staticlib..."
cargo build --manifest-path "$ROOT/Cargo.toml" -p media-signal-ffi --release

STATICLIB="$ROOT/target/release/libmedia_signal_ffi.a"
if [[ ! -f "$STATICLIB" ]]; then
    echo "error: expected staticlib at $STATICLIB" >&2
    exit 1
fi

OS="$(uname -s)"
TEST_SRC="$ROOT/tests/c/signal_ffi_san_test.m"
COMMON_FLAGS=(-g -O1 -Wall -Wextra -Werror -I"$ROOT/crates/media-signal-ffi/include")

if [[ "$OS" == "Darwin" ]]; then
    SRCS=("$TEST_SRC" "$ROOT/ios/QASignalKitBridge/QASignalTransportBridge.m")
    EXTRA_FLAGS=(-fobjc-arc -I"$ROOT/ios/QASignalKitBridge/include")
    LIBS=(-framework Foundation -framework Network -framework Security -lpthread -lm)
else
    SRCS=(-x c -std=c11 "$TEST_SRC")
    EXTRA_FLAGS=()
    LIBS=(-lpthread -ldl -lm)
fi

echo "[3/4] Running ASan + UBSan..."
clang "${COMMON_FLAGS[@]}" "${EXTRA_FLAGS[@]}" -fsanitize=address,undefined \
    "${SRCS[@]}" "$STATICLIB" "${LIBS[@]}" -o "$TMPDIR_SAN/san_asan"
"$TMPDIR_SAN/san_asan"

echo "[4/4] Running TSan..."
clang "${COMMON_FLAGS[@]}" "${EXTRA_FLAGS[@]}" -fsanitize=thread \
    "${SRCS[@]}" "$STATICLIB" "${LIBS[@]}" -o "$TMPDIR_SAN/san_tsan"
"$TMPDIR_SAN/san_tsan"

echo "All sanitizer checks passed."
