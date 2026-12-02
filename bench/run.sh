#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

GRADLE_OPTS="-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC"
JAVA_TOOL_OPTIONS="-Xms32m -Xmx256m -XX:MaxMetaspaceSize=128m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC"
export GRADLE_OPTS
export JAVA_TOOL_OPTIONS

if (($# == 0)); then
  echo "usage: bench/run.sh load|failover ... | jmh [Gradle JMH options]" >&2
  exit 2
fi

if [[ "$1" == "jmh" ]]; then
  shift
  exec ./gradlew :bench:jmh --no-daemon --max-workers=1 --console=plain \
    "-Dorg.gradle.jvmargs=${GRADLE_OPTS}" "$@"
fi

./gradlew :bench:installDist --no-daemon --max-workers=1 --console=plain \
  "-Dorg.gradle.jvmargs=${GRADLE_OPTS}"
exec "${ROOT}/bench/build/install/bench/bin/bench" "$@"
