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

# Locate Kotlin compiler (prefer KOTLINC, then PATH, then Gradle cache).
KOTLINC_CMD=()
RUN_CP=()
COMPILE_FLAGS=(-jvm-target 17 -d)
if [ -n "${KOTLINC:-}" ] && [ -x "$KOTLINC" ]; then
  KOTLINC_CMD=("$KOTLINC")
  COMPILE_FLAGS=(-include-runtime -jvm-target 17 -d)
elif command -v kotlinc >/dev/null 2>&1; then
  KOTLINC_CMD=("$(command -v kotlinc)")
  COMPILE_FLAGS=(-include-runtime -jvm-target 17 -d)
else
  GRADLE_CACHE="${GRADLE_USER_HOME:-$HOME/.gradle}/caches"
  COMPILER_JAR=""
  STDLIB_JAR=""
  if [ -d "$GRADLE_CACHE" ]; then
    COMPILER_JAR="$(find "$GRADLE_CACHE" -name 'kotlin-compiler-embeddable-*.jar' 2>/dev/null | sort -V | tail -n 1 || true)"
    STDLIB_JAR="$(find "$GRADLE_CACHE" -name 'kotlin-stdlib-*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' 2>/dev/null | sort -V | tail -n 1 || true)"
  fi
  if [ -n "$COMPILER_JAR" ] && [ -n "$STDLIB_JAR" ]; then
    KOTLINC_CMD=("$JAVA_BIN" -cp "$COMPILER_JAR:$STDLIB_JAR" org.jetbrains.kotlin.cli.jvm.K2JVMCompiler)
    COMPILE_FLAGS=(-cp "$STDLIB_JAR" -jvm-target 17 -d)
    RUN_CP=("$STDLIB_JAR")
  else
    echo "error: kotlinc not found (set KOTLINC, install kotlinc, or warm Gradle cache)" >&2
    exit 1
  fi
fi

echo "==> Building media-android cdylib..."
cargo build -p media-android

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

CP="$OUT_JAR"
if [ "${#RUN_CP[@]}" -gt 0 ]; then
  CP="${RUN_CP[0]}:$OUT_JAR"
fi

echo "==> Running SignalV2JniTest with -Xcheck:jni..."
"$JAVA_BIN" -Xcheck:jni -Djava.library.path="$ROOT/target/debug" -cp "$CP" io.quicaudio.SignalV2JniTest
