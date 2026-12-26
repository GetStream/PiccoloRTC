#!/usr/bin/env bash
# Build ios/PiccoloOpusCore.xcframework: plain libopus 1.6.1 (float + NEON, -Oz,
# zero neural weights) behind the 10-function C11 wrapper ios/PiccoloOpus/qa_opus.c,
# localized via `ld -r -exported_symbols_list` so ONLY `_qa_opus_*` symbols are
# exported (zero raw `_opus_*` collisions), for iOS devices (arm64) and the
# Apple-silicon simulator (arm64).
#
#   tools/build-opus-ios.sh
set -euo pipefail
unset CDPATH
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

export IPHONEOS_DEPLOYMENT_TARGET=15.0
OPUS_SRC="$ROOT/third_party/opus-1.6.1"
WRAP_SRC="$ROOT/ios/PiccoloOpus/qa_opus.c"
WRAP_HDR="$ROOT/ios/PiccoloOpus/include/qa_opus.h"
TD="$ROOT/target/opus-ios"
W="$TD/xcf"

if [ ! -f "$OPUS_SRC/include/opus.h" ]; then
  echo "error: libopus sources not found at $OPUS_SRC" >&2
  exit 1
fi
OPUS_VER="$(sed -n 's/^PACKAGE_VERSION="\([^"]*\)"/\1/p' "$OPUS_SRC/package_version")"
if [ "$OPUS_VER" != "1.6.1" ]; then
  echo "error: expected libopus 1.6.1, got ${OPUS_VER:-missing}" >&2
  exit 1
fi

rm -rf "$TD" && mkdir -p "$W/headers/PiccoloOpusCore" "$W/device" "$W/sim"
cp "$WRAP_HDR" "$W/headers/PiccoloOpusCore/"
cat > "$W/headers/PiccoloOpusCore/module.modulemap" <<'MAP'
module PiccoloOpusCore {
    header "qa_opus.h"
    export *
}
MAP

# Extract plain float + arm64 NEON source lists from upstream *_sources.mk (no DNN/neural files).
SOURCES=()
while IFS= read -r rel; do
  [ -n "$rel" ] && SOURCES+=("$rel")
done < <(python3 - "$OPUS_SRC" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
wanted = [
    "OPUS_SOURCES",
    "OPUS_SOURCES_FLOAT",
    "CELT_SOURCES",
    "SILK_SOURCES",
    "SILK_SOURCES_FLOAT",
    "CELT_SOURCES_ARM_RTCD",
    "SILK_SOURCES_ARM_RTCD",
    "CELT_SOURCES_ARM_NEON_INTR",
    "SILK_SOURCES_ARM_NEON_INTR",
]
lists = {}
for mk in ("opus_sources.mk", "celt_sources.mk", "silk_sources.mk"):
    text = (root / mk).read_text()
    # Join backslash-continued lines.
    text = re.sub(r"\\\n", " ", text)
    for line in text.splitlines():
        m = re.match(r"^\s*([A-Z0-9_]+)\s*=\s*(.*)$", line)
        if m:
            lists[m.group(1)] = [t for t in m.group(2).split() if t.endswith(".c")]

seen = set()
for name in wanted:
    if name not in lists:
        raise SystemExit(f"missing source list {name}")
    for rel in lists[name]:
        if rel not in seen:
            seen.add(rel)
            print(rel)
PY
)

build_slice() {
  local sdk="$1"
  local platform_name="$2"
  local min_flag="$3"
  local dst_a="$4"

  local sdk_path
  sdk_path="$(xcrun --sdk "$sdk" --show-sdk-path)"
  local cc
  cc="$(xcrun --sdk "$sdk" -f clang)"
  local work_dir
  work_dir="$(dirname "$dst_a")"
  local obj_dir="$work_dir/objs"
  mkdir -p "$obj_dir"

  echo "== $sdk (arm64, ${#SOURCES[@]} opus files + qa_opus.c)"

  local common_flags=(
    -arch arm64
    -isysroot "$sdk_path"
    "$min_flag"
    -Oz
    -fvisibility=hidden
    -fno-math-errno
    -I"$OPUS_SRC/include"
    -I"$OPUS_SRC"
    -I"$OPUS_SRC/celt"
    -I"$OPUS_SRC/silk"
    -I"$OPUS_SRC/silk/float"
    -I"$OPUS_SRC/silk/fixed"
    -DOPUS_BUILD
    -DVAR_ARRAYS
    -DHAVE_LRINT
    -DHAVE_LRINTF
    -DENABLE_HARDENING
    -DDISABLE_DEBUG_FLOAT
    -DOPUS_HAVE_RTCD
    -DOPUS_ARM_MAY_HAVE_NEON
    -DOPUS_ARM_MAY_HAVE_NEON_INTR
    -DOPUS_ARM_PRESUME_NEON
    -DOPUS_ARM_PRESUME_NEON_INTR
    -DPACKAGE_VERSION=\""$OPUS_VER"\"
    -w
  )

  # Compile libopus sources in parallel.
  local objs=()
  local jobs=8
  local pids=()
  local i=0
  for rel in "${SOURCES[@]}"; do
    local out_o="$obj_dir/$(echo "$rel" | tr '/' '_').o"
    objs+=("$out_o")
    "$cc" "${common_flags[@]}" -c "$OPUS_SRC/$rel" -o "$out_o" &
    pids+=($!)
    i=$((i + 1))
    if [ "${#pids[@]}" -ge "$jobs" ]; then
      for p in "${pids[@]}"; do wait "$p"; done
      pids=()
    fi
  done
  for p in "${pids[@]}"; do wait "$p"; done

  # Compile thin wrapper strictly as C11 with warnings-as-errors.
  local wrap_o="$obj_dir/qa_opus.o"
  "$cc" -arch arm64 -isysroot "$sdk_path" "$min_flag" -Oz -std=c11 \
    -Wall -Wextra -Werror -Wpedantic \
    -I"$OPUS_SRC/include" -I"$ROOT/ios/PiccoloOpus/include" \
    -c "$WRAP_SRC" -o "$wrap_o"
  objs+=("$wrap_o")

  local raw_a="$work_dir/raw.a"
  rm -f "$raw_a"
  xcrun ar rcs "$raw_a" "${objs[@]}"

  local exports="$work_dir/exports.txt"
  nm -gU "$raw_a" 2>/dev/null | awk '/_qa_opus_/ {print $3}' | sort -u > "$exports"
  local exp_count
  exp_count="$(wc -l < "$exports" | tr -d ' ')"
  if [ "$exp_count" -ne 10 ]; then
    echo "error: expected exactly 10 _qa_opus_* symbols in $raw_a, got $exp_count" >&2
    cat "$exports" >&2
    exit 1
  fi

  local uflags=()
  while IFS= read -r sym; do
    uflags+=(-u "$sym")
  done < "$exports"

  local combined_o="$work_dir/combined.o"
  xcrun --sdk "$sdk" ld -r -arch arm64 -platform_version "$platform_name" 15.0 15.0 \
    -syslibroot "$sdk_path" "${uflags[@]}" -exported_symbols_list "$exports" \
    -o "$combined_o" "$raw_a"
  xcrun strip -S -x "$combined_o"
  rm -f "$dst_a"
  xcrun ar rcs "$dst_a" "$combined_o"

  local bad
  bad="$(nm -gU "$dst_a" 2>/dev/null | awk 'NF==3 && $3 !~ /^_qa_opus_/ {print $3}')"
  if [ -n "$bad" ]; then
    echo "error: unexpected exported symbols in $dst_a:" >&2
    echo "$bad" >&2
    exit 1
  fi
  echo "   exported $exp_count _qa_opus_* symbols from $dst_a"
}

build_slice iphoneos ios "-miphoneos-version-min=15.0" "$W/device/libpiccolo_opus_core.a"
build_slice iphonesimulator ios-simulator "-mios-simulator-version-min=15.0" "$W/sim/libpiccolo_opus_core.a"

OUT=ios/PiccoloOpusCore.xcframework
rm -rf "$OUT"
xcodebuild -create-xcframework \
  -library "$W/device/libpiccolo_opus_core.a" -headers "$W/headers" \
  -library "$W/sim/libpiccolo_opus_core.a" -headers "$W/headers" \
  -output "$OUT" >/dev/null

src=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- ios/PiccoloOpus third_party/opus-1.6.1 || src="$src+dirty"
printf 'built from %s (libopus %s plain float+NEON, -Oz, iOS %s, localized _qa_opus_* only)\n' \
  "$src" "$OPUS_VER" "$IPHONEOS_DEPLOYMENT_TARGET" > "$OUT/SOURCE"

echo "== $OUT"
ls -lh "$OUT"/*/libpiccolo_opus_core.a
gzip -c "$OUT/ios-arm64/libpiccolo_opus_core.a" | wc -c | awk '{printf "   ios-arm64 gzipped: %d bytes (%.1f KiB)\n", $1, $1/1024}'
