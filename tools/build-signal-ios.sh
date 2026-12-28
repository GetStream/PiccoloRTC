#!/usr/bin/env bash
# Build ios/QuicAudioSignalCore.xcframework, the Rust sans-IO Signal v2 core
# (crates/media-signal-ffi) with `--no-default-features --features bare --profile size`
# (no_std, panic = abort), localized via `ld -r -exported_symbols_list` so ONLY
# `_qa_signal_*` symbols are exported (zero collisions with PiccoloOpusCore.xcframework),
# for iOS devices (arm64) and the Apple-silicon simulator (arm64).
#
#   tools/build-signal-ios.sh
set -euo pipefail
unset CDPATH
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
if [ -f ./env.sh ]; then . ./env.sh; fi
export PATH="$HOME/.cargo/bin:$PATH"

export IPHONEOS_DEPLOYMENT_TARGET=15.0
TD=target/signal-ios
for t in aarch64-apple-ios aarch64-apple-ios-sim; do
  echo "== $t"
  cargo rustc -q -p media-signal-ffi --lib --crate-type=staticlib \
    --no-default-features --features bare --profile size \
    --target "$t" --target-dir "$TD" -- -C force-unwind-tables=no
done

W="$TD/xcf"
rm -rf "$W" && mkdir -p "$W/headers/QuicAudioSignalCore" "$W/device" "$W/sim"
cp crates/media-signal-ffi/include/qa_signal.h "$W/headers/QuicAudioSignalCore/"
cat > "$W/headers/QuicAudioSignalCore/module.modulemap" <<'MAP'
module QuicAudioSignalCore {
    header "qa_signal.h"
    export *
}
MAP

localize_archive() {
  local sdk="$1"
  local platform_name="$2"
  local src_a="$3"
  local dst_a="$4"
  local work_dir
  work_dir="$(dirname "$dst_a")"
  local exports="$work_dir/exports.txt"
  local combined_o="$work_dir/combined.o"

  # Xcode's nm can be older than rustc's LLVM and fails on the bitcode embedded in
  # compiler_builtins, so read only the Mach-O symbol tables.
  nm --no-llvm-bc -gU "$src_a" 2>/dev/null | awk '/_qa_signal_/ {print $3}' | sort -u > "$exports"
  if [ ! -s "$exports" ]; then
    echo "error: no _qa_signal_* symbols found in $src_a" >&2
    exit 1
  fi

  local uflags=()
  while IFS= read -r sym; do
    uflags+=(-u "$sym")
  done < "$exports"

  local sdk_path
  sdk_path="$(xcrun --sdk "$sdk" --show-sdk-path)"
  xcrun --sdk "$sdk" ld -r -arch arm64 -platform_version "$platform_name" 15.0 15.0 -syslibroot "$sdk_path" \
    "${uflags[@]}" -exported_symbols_list "$exports" \
    -o "$combined_o" "$src_a"
  xcrun strip -S -x "$combined_o"
  rm -f "$dst_a"
  xcrun ar rcs "$dst_a" "$combined_o"

  # Hard invariant: exported symbol list MUST contain ONLY _qa_signal_* symbols.
  local bad
  bad="$(nm -gU "$dst_a" 2>/dev/null | awk 'NF==3 && $3 !~ /^_qa_signal_/ {print $3}')"
  if [ -n "$bad" ]; then
    echo "error: unexpected exported symbols in $dst_a:" >&2
    echo "$bad" >&2
    exit 1
  fi
  echo "   exported $(wc -l < "$exports" | tr -d ' ') _qa_signal_* symbols from $dst_a"
}

localize_archive iphoneos ios \
  "$TD/aarch64-apple-ios/size/libmedia_signal_ffi.a" \
  "$W/device/libquicaudio_signal_core.a"

localize_archive iphonesimulator ios-simulator \
  "$TD/aarch64-apple-ios-sim/size/libmedia_signal_ffi.a" \
  "$W/sim/libquicaudio_signal_core.a"

OUT=ios/QuicAudioSignalCore.xcframework
rm -rf "$OUT"
xcodebuild -create-xcframework \
  -library "$W/device/libquicaudio_signal_core.a" -headers "$W/headers" \
  -library "$W/sim/libquicaudio_signal_core.a" -headers "$W/headers" \
  -output "$OUT" >/dev/null
src=$(git rev-parse --short HEAD)
if [ -n "$(git status --porcelain -- crates Cargo.toml Cargo.lock)" ]; then
  src="$src+dirty"
fi
printf 'built from %s (features bare, profile size, iOS %s, localized _qa_signal_* only)\n' \
  "$src" "$IPHONEOS_DEPLOYMENT_TARGET" > "$OUT/SOURCE"
echo "== $OUT"
ls -lh "$OUT"/*/libquicaudio_signal_core.a
du -sh "$OUT"/*/libquicaudio_signal_core.a
