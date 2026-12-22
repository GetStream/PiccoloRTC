#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Load local Rust toolchain if present.
if [ -f "$HOME/GolandProjects/quic-audio/env.sh" ]; then
  # shellcheck disable=SC1090
  . "$HOME/GolandProjects/quic-audio/env.sh" >/dev/null 2>&1 || true
fi
export PATH="$HOME/.cargo/bin:$PATH"

# Locate Java runtime (prefer JAVA_HOME, then GoLand JBR, then PATH).
JAVA_BIN=""
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
  JAVA_BIN="$JAVA_HOME/bin/java"
elif [ -x "/Applications/GoLand.app/Contents/jbr/Contents/Home/bin/java" ]; then
  JAVA_BIN="/Applications/GoLand.app/Contents/jbr/Contents/Home/bin/java"
elif command -v java >/dev/null 2>&1; then
  JAVA_BIN="$(command -v java)"
else
  echo "error: java not found (set JAVA_HOME or install a JDK)" >&2
  exit 1
fi
export JAVA_HOME="$(cd "$(dirname "$JAVA_BIN")/.." && pwd)"
export PATH="$JAVA_HOME/bin:$PATH"

# Locate standalone Kotlin compiler (prefer KOTLINC, then PATH).
KOTLINC_CMD=()
COMPILE_FLAGS=(-include-runtime -jvm-target 17 -d)
if [ -n "${KOTLINC:-}" ] && [ -x "$KOTLINC" ]; then
  KOTLINC_CMD=("$KOTLINC")
elif command -v kotlinc >/dev/null 2>&1; then
  KOTLINC_CMD=("$(command -v kotlinc)")
else
  echo "error: kotlinc not found (set KOTLINC or install standalone Kotlin compiler)" >&2
  exit 1
fi

JNI_TARGET="$ROOT/target/android-jni-test"
echo "==> Building media-android cdylib..."
cargo build --target-dir "$JNI_TARGET" -p media-android

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/quicaudio-jni-test.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT
OUT_JAR="$TMP_DIR/jni-test.jar"

SOURCES=(
  android/quicaudio/src/main/kotlin/io/quicaudio/AudioIO.kt
  android/quicaudio/src/main/kotlin/io/quicaudio/AudioTap.kt
  android/quicaudio/src/main/kotlin/io/quicaudio/SignalV2Bridge.kt
  android/quicaudio/src/main/kotlin/io/quicaudio/SignalV2Client.kt
  android/quicaudio/src/main/kotlin/io/quicaudio/FileAudio.kt
  android/quicaudio/src/main/kotlin/io/quicaudio/DeviceAudio.kt
)
while IFS= read -r f; do
  SOURCES+=("$f")
done < <(find android/quicaudio/src/jniTest/kotlin -name '*.kt' | sort)

echo "==> Compiling Kotlin sources and jniTest suite..."
"${KOTLINC_CMD[@]}" "${COMPILE_FLAGS[@]}" "$OUT_JAR" "${SOURCES[@]}"

echo "==> Running SignalV2JniTest with -Xcheck:jni..."
"$JAVA_BIN" -Xcheck:jni -Djava.library.path="$JNI_TARGET/debug" -cp "$OUT_JAR" io.quicaudio.SignalV2JniTest
