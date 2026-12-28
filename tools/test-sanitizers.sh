#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"

TMPDIR_SAN="$(mktemp -d "${TMPDIR:-/tmp}/piccolortc-san.XXXXXX")"
trap 'rm -rf "$TMPDIR_SAN"' EXIT

SAN_TARGET="$ROOT/target/sanitizers"

echo "[1/4] Checking qa_signal.h and qa_opus.h as strict C11..."
clang -std=c11 -fsyntax-only -Wall -Wextra -Werror -Wpedantic \
    "$ROOT/crates/media-signal-ffi/include/qa_signal.h"
clang -std=c11 -fsyntax-only -Wall -Wextra -Werror -Wpedantic \
    "$ROOT/ios/PiccoloOpus/include/qa_opus.h"

echo "[2/4] Building host media-signal-ffi staticlib and plain libopus..."
cargo build --manifest-path "$ROOT/Cargo.toml" --target-dir "$SAN_TARGET" -p media-signal-ffi --release
cargo build --manifest-path "$ROOT/Cargo.toml" --target-dir "$SAN_TARGET" -p media-codec-opus --release

STATICLIB="$SAN_TARGET/release/libmedia_signal_ffi.a"
if [[ ! -f "$STATICLIB" ]]; then
    echo "error: expected staticlib at $STATICLIB" >&2
    exit 1
fi
OPUSLIB=""
for lib in "$SAN_TARGET"/release/build/media-codec-opus-*/out/libopus.a; do
    if [[ -f "$lib" && ( -z "$OPUSLIB" || "$lib" -nt "$OPUSLIB" ) ]]; then
        OPUSLIB="$lib"
    fi
done
if [[ -z "$OPUSLIB" ]]; then
    echo "error: expected plain libopus.a under $SAN_TARGET/release/build/media-codec-opus-*" >&2
    exit 1
fi

OS="$(uname -s)"
TEST_SRC="$ROOT/tests/c/signal_ffi_san_test.m"
OPUS_WRAP="$ROOT/ios/PiccoloOpus/qa_opus.c"
COMMON_FLAGS=(
    -g -O1 -Wall -Wextra -Werror
    -I"$ROOT/crates/media-signal-ffi/include"
    -I"$ROOT/ios/PiccoloOpus/include"
    -I"$ROOT/third_party/opus-1.6.1/include"
)

if [[ "$OS" == "Darwin" ]]; then
    EXTRA_FLAGS=(-fobjc-arc -I"$ROOT/ios/PiccoloTransportBridge/include")
    LIBS=(-framework Foundation -framework Network -framework Security -lpthread -lm)
    BRIDGE_SRC="$ROOT/ios/PiccoloTransportBridge/PiccoloTransportBridge.m"
else
    EXTRA_FLAGS=()
    LIBS=(-lpthread -ldl -lm)
    BRIDGE_SRC=""
fi

run_san() {
    local slug="$1"
    local name="$2"
    shift 2
    local san_flags=("$@")
    local out_bin="$TMPDIR_SAN/san_${slug}"
    local wrap_o="$TMPDIR_SAN/qa_opus_${slug}.o"
    echo "$name"
    clang -g -O1 -std=c11 -Wall -Wextra -Werror -Wpedantic "${san_flags[@]}" \
        -I"$ROOT/ios/PiccoloOpus/include" -I"$ROOT/third_party/opus-1.6.1/include" \
        -c "$OPUS_WRAP" -o "$wrap_o"
    if [[ "$OS" == "Darwin" ]]; then
        clang "${COMMON_FLAGS[@]}" "${EXTRA_FLAGS[@]}" "${san_flags[@]}" \
            "$TEST_SRC" "$BRIDGE_SRC" "$wrap_o" "$STATICLIB" "$OPUSLIB" "${LIBS[@]}" -o "$out_bin"
    else
        clang "${COMMON_FLAGS[@]}" "${san_flags[@]}" \
            -x c -std=c11 "$TEST_SRC" -x none "$wrap_o" "$STATICLIB" "$OPUSLIB" "${LIBS[@]}" -o "$out_bin"
    fi
    ASAN_OPTIONS=detect_leaks=0:abort_on_error=1 \
    UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 \
    TSAN_OPTIONS=halt_on_error=1 \
    "$out_bin"
}

run_san "asan" "[3/4] Running ASan + UBSan..." -fsanitize=address,undefined -fno-sanitize-recover=undefined
run_san "tsan" "[4/4] Running TSan..." -fsanitize=thread

echo "All sanitizer checks passed."
