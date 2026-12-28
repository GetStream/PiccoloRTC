#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Load local Rust toolchain if present.
if [ -f "$ROOT/env.sh" ]; then
  # shellcheck disable=SC1090
  . "$ROOT/env.sh"
fi
export PATH="$HOME/.cargo/bin:$PATH"

# Locate Java runtime (prefer JAVA_HOME, then PATH, then GoLand JBR).
JAVA_BIN=""
if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/java" ]; then
  JAVA_BIN="$JAVA_HOME/bin/java"
elif command -v java >/dev/null 2>&1; then
  JAVA_BIN="$(command -v java)"
elif [ -x "/Applications/GoLand.app/Contents/jbr/Contents/Home/bin/java" ]; then
  JAVA_BIN="/Applications/GoLand.app/Contents/jbr/Contents/Home/bin/java"
else
  echo "error: java not found (set JAVA_HOME or install a JDK)" >&2
  exit 1
fi
JAVA_HOME="$(cd "$(dirname "$JAVA_BIN")/.." && pwd)"
export JAVA_HOME
export PATH="$JAVA_HOME/bin:$PATH"

# Locate standalone Kotlin compiler (prefer KOTLINC, then PATH, then Gradle's cached compiler jar).
KOTLINC_CMD=()
COMPILE_FLAGS=(-include-runtime -jvm-target 17 -d)
RUNTIME_CP=""
if [ -n "${KOTLINC:-}" ] && [ -x "$KOTLINC" ]; then
  KOTLINC_CMD=("$KOTLINC")
elif command -v kotlinc >/dev/null 2>&1; then
  KOTLINC_CMD=("$(command -v kotlinc)")
else
  COMPILER_JAR="$(find "$HOME/.gradle/wrapper/dists" -name 'kotlin-compiler-embeddable-*.jar' 2>/dev/null | sort -V | tail -n 1 || true)"
  if [ -n "$COMPILER_JAR" ]; then
    GRADLE_KOTLIN_LIB="$(dirname "$COMPILER_JAR")"
    STDLIB_JAR="$(find "$GRADLE_KOTLIN_LIB" -maxdepth 1 -name 'kotlin-stdlib-*.jar' -print -quit)"
    KOTLINC_CMD=("$JAVA_BIN" -cp "$GRADLE_KOTLIN_LIB/*" org.jetbrains.kotlin.cli.jvm.K2JVMCompiler)
    COMPILE_FLAGS=(-no-stdlib -cp "$STDLIB_JAR" -jvm-target 17 -d)
    RUNTIME_CP=":$STDLIB_JAR"
  else
    echo "error: kotlinc not found (set KOTLINC or install standalone Kotlin compiler)" >&2
    exit 1
  fi
fi

JNI_TARGET="$ROOT/target/android-jni-test"
echo "==> Building media-android cdylib..."
cargo build --target-dir "$JNI_TARGET" -p media-android

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/piccolo-jni-test.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT
OUT_JAR="$TMP_DIR/jni-test.jar"

SOURCES=(
  android/piccolo/src/main/kotlin/io/getstream/piccolo/AudioIO.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/AudioTap.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/NativeBridge.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/NetworkWatcher.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/PiccoloClient.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/FileAudio.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/DeviceAudio.kt
  android/piccolo/src/main/kotlin/io/getstream/piccolo/PiccoloCall.kt
)
while IFS= read -r f; do
  SOURCES+=("$f")
done < <(find android/piccolo/src/jniTest/kotlin -name '*.kt' | sort)

echo "==> Compiling Kotlin sources and jniTest suite..."
"${KOTLINC_CMD[@]}" "${COMPILE_FLAGS[@]}" "$OUT_JAR" "${SOURCES[@]}"

echo "==> Running PiccoloJniTest with -Xcheck:jni..."
"$JAVA_BIN" -Xcheck:jni -Djava.library.path="$JNI_TARGET/debug" -cp "${OUT_JAR}${RUNTIME_CP}" io.getstream.piccolo.PiccoloJniTest
