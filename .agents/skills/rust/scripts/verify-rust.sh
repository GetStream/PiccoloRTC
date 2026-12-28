#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
cd "$ROOT"

mode="${1:-fast}"

run_fast() {
  echo "[fast] Checking formatting..."
  cargo fmt --all -- --check
  echo "[fast] Checking media-signal (no_std)..."
  cargo clippy -p media-signal --no-default-features --lib -- -D warnings
  cargo test -p media-signal --no-default-features --lib
  echo "[fast] Checking workspace clippy + tests..."
  cargo clippy --workspace --all-targets -- -D warnings
  cargo test --workspace
  cargo test -p media-base --features tsm
  echo "[fast] Checking zero-alloc jitter buffer..."
  cargo test -p media-base --test jitter_alloc
}

run_miri() {
  echo "[miri] Running Miri on media-rtp, media-base, media-signal-ffi..."
  cargo +nightly miri test -p media-rtp -p media-base -p media-signal-ffi
  echo "[miri] Running Miri on media-protocol..."
  MIRIFLAGS=-Zmiri-disable-isolation cargo +nightly miri test -p media-protocol
}

run_sanitizers() {
  echo "[sanitizers] Running C11 pedantic + ASan/UBSan + TSan..."
  ./tools/test-sanitizers.sh
}

run_jni() {
  echo "[jni] Running Android JNI tests (-Xcheck:jni)..."
  ./tools/test-android-jni.sh
}

run_symbols() {
  echo "[symbols] Verifying iOS XCFramework size budgets and symbol isolation..."
  for lib in ios/QuicAudioSignalCore.xcframework/*/libquicaudio_signal_core.a; do
    bytes=$(stat -f "%z" "$lib")
    echo "$lib: $bytes bytes"
    test "$bytes" -le 230400
    bad=$(nm -gU "$lib" | awk 'NF==3 && $3 !~ /^_qa_signal_/ {print $3}')
    test -z "$bad"
    cnt=$(nm -gU "$lib" | awk 'NF==3 && $3 ~ /^_qa_signal_/ {print $3}' | sort -u | wc -l | tr -d ' ')
    echo "  _qa_signal_* exports: $cnt"
    test "$cnt" -eq 38
  done
  for lib in ios/PiccoloOpusCore.xcframework/*/libpiccolo_opus_core.a; do
    bytes=$(stat -f "%z" "$lib")
    echo "$lib: $bytes bytes"
    test "$bytes" -le 460800
    bad=$(nm -gU "$lib" | awk 'NF==3 && $3 !~ /^_qa_opus_/ {print $3}')
    test -z "$bad"
    cnt=$(nm -gU "$lib" | awk 'NF==3 && $3 ~ /^_qa_opus_/ {print $3}' | sort -u | wc -l | tr -d ' ')
    echo "  _qa_opus_* exports: $cnt"
    test "$cnt" -eq 10
  done
}

case "$mode" in
  fast) run_fast ;;
  miri) run_miri ;;
  sanitizers) run_sanitizers ;;
  jni) run_jni ;;
  symbols) run_symbols ;;
  all)
    run_fast
    run_miri
    run_sanitizers
    run_jni
    if [[ "$(uname -s)" == "Darwin" ]]; then
      run_symbols
    fi
    ;;
  *)
    echo "Usage: $0 [fast|miri|sanitizers|jni|symbols|all]" >&2
    exit 2
    ;;
esac
