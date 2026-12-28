#!/usr/bin/env bash
# Build target/core-ios/PiccoloRTCCore.xcframework.zip, the binary target of the
# GetStream/piccolo-rtc-swift distribution package. Rebuilds both iOS cores from
# source and merges them into one static library per slice. The module names stay
# QuicAudioSignalCore and PiccoloOpusCore, so the Swift sources compile unchanged.
#
#   tools/build-core-ios.sh
set -euo pipefail
unset CDPATH
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

./tools/build-signal-ios.sh
./tools/build-opus-ios.sh

SIGNAL=ios/QuicAudioSignalCore.xcframework
OPUS=ios/PiccoloOpusCore.xcframework
W=target/core-ios
OUT="$W/PiccoloRTCCore.xcframework"
rm -rf "$W"

args=()
for slice in ios-arm64 ios-arm64-simulator; do
  mkdir -p "$W/$slice/headers"
  xcrun ar p "$SIGNAL/$slice/libquicaudio_signal_core.a" combined.o > "$W/$slice/signal.o"
  xcrun ar p "$OPUS/$slice/libpiccolo_opus_core.a" combined.o > "$W/$slice/opus.o"
  lib="$W/$slice/libPiccoloRTCCore.a"
  xcrun ar rcs "$lib" "$W/$slice/signal.o" "$W/$slice/opus.o"
  cp -R "$SIGNAL/$slice/Headers/" "$OPUS/$slice/Headers/" "$W/$slice/headers/"

  # The merge must keep exactly the exports of the two input archives.
  diff <(nm -gU "$SIGNAL/$slice/"*.a "$OPUS/$slice/"*.a | awk 'NF==3 {print $3}' | sort) \
    <(nm -gU "$lib" | awk 'NF==3 {print $3}' | sort)
  args+=(-library "$lib" -headers "$W/$slice/headers")
done

xcodebuild -create-xcframework "${args[@]}" -output "$OUT" >/dev/null
cat "$SIGNAL/SOURCE" "$OPUS/SOURCE" > "$OUT/SOURCE"
cp third_party/opus-1.6.1/COPYING "$OUT/LICENSE-opus"

ditto -c -k --norsrc --noextattr --keepParent "$OUT" "$OUT.zip"
echo "== $OUT.zip"
ls -lh "$OUT"/*/libPiccoloRTCCore.a "$OUT.zip"
echo "checksum: $(swift package compute-checksum "$OUT.zip")"
