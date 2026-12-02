#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT="${RAFTKV_CHAOS_PROJECT:-raftkv-chaos}"
DURATION=""
REPORT_LABEL=""
MUTATION="none"
PROFILE="stress"

while (($#)); do
  case "$1" in
    --duration)
      if (($# < 2)); then
        echo "missing value for --duration" >&2
        exit 2
      fi
      DURATION="$2"
      shift 2
      ;;
    --report-label)
      if (($# < 2)); then
        echo "missing value for --report-label" >&2
        exit 2
      fi
      REPORT_LABEL="$2"
      shift 2
      ;;
    --mutation)
      if (($# < 2)); then
        echo "missing value for --mutation" >&2
        exit 2
      fi
      MUTATION="$2"
      shift 2
      ;;
    --profile)
      if (($# < 2)); then
        echo "missing value for --profile" >&2
        exit 2
      fi
      PROFILE="$2"
      shift 2
      ;;
    *)
      echo "usage: chaos/run.sh --duration <time> [--profile stress|standard] [--report-label label] [--mutation local-read]" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$DURATION" ]]; then
  echo "usage: chaos/run.sh --duration <time> [--profile stress|standard] [--report-label label] [--mutation local-read]" >&2
  exit 2
fi
if [[ "$MUTATION" != "none" && "$MUTATION" != "local-read" ]]; then
  echo "unsupported mutation: $MUTATION" >&2
  exit 2
fi
if [[ "$PROFILE" != "stress" && "$PROFILE" != "standard" ]]; then
  echo "unsupported profile: $PROFILE" >&2
  exit 2
fi
if [[ -n "$MUTATION" && "$MUTATION" != "none" && -z "$REPORT_LABEL" ]]; then
  REPORT_LABEL="phase7d-chaos-mutated-$MUTATION"
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker CLI is required." >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "Docker daemon is unavailable; start Docker Desktop and retry." >&2
  exit 1
fi

cd "$ROOT"
GRADLE_CAP_OPTS=(-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ReservedCodeCacheSize=64m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC -XX:HeapBaseMinAddress=4g)
APP_CAP_OPTS=(-Xms32m -Xmx256m -XX:MaxMetaspaceSize=128m -XX:ReservedCodeCacheSize=64m -XX:ActiveProcessorCount=2 -Xss256k -XX:+UseSerialGC -XX:HeapBaseMinAddress=4g)
export JAVA_TOOL_OPTIONS="${APP_CAP_OPTS[*]}"
export GRADLE_OPTS="${GRADLE_CAP_OPTS[*]}"
export RAFTKV_MUTATION="$MUTATION"

COMPOSE=(docker compose --parallel 1 -p "$PROJECT" \
  -f deploy/docker-compose.yml -f chaos/docker-compose.override.yml)
cleanup() {
  local exit_code=$?
  trap - EXIT
  if ((exit_code != 0)); then
    local failure_log="${ROOT}/docs/results/phase6-chaos-failure-$(date -u +%Y%m%dT%H%M%SZ)-docker.log"
    mkdir -p "${ROOT}/docs/results"
    "${COMPOSE[@]}" logs --no-color --timestamps >"$failure_log" 2>&1 || true
    echo "Captured Docker logs: ${failure_log}"
    cat "$failure_log"
  fi
  "${COMPOSE[@]}" down
  exit "$exit_code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if ! command -v timeout >/dev/null 2>&1; then
  echo "GNU timeout is required to enforce the five-minute build limit." >&2
  exit 1
fi

timeout --foreground --signal=TERM --kill-after=15s 5m \
  "${COMPOSE[@]}" down --remove-orphans
timeout --foreground --signal=TERM --kill-after=15s 5m \
  "${COMPOSE[@]}" up --build --no-start
"${COMPOSE[@]}" start n1 n2 n3
timeout --foreground --signal=TERM --kill-after=15s 5m \
  ./gradlew :chaos:installDist --no-daemon --max-workers=1 --console=plain \
  "-Dorg.gradle.jvmargs=${GRADLE_CAP_OPTS[*]}"
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    JAVA_ARGS=(--duration "$DURATION" --project "$PROJECT" --profile "$PROFILE")
    JAVA_ARGS+=(--mutation "$MUTATION")
    if [[ -n "$REPORT_LABEL" ]]; then
      JAVA_ARGS+=(--report-label "$REPORT_LABEL")
    fi
    "$ROOT/chaos/build/install/chaos/bin/chaos.bat" "${JAVA_ARGS[@]}"
    ;;
  *)
    JAVA_ARGS=(--duration "$DURATION" --project "$PROJECT" --mutation "$MUTATION"
      --profile "$PROFILE")
    if [[ -n "$REPORT_LABEL" ]]; then
      JAVA_ARGS+=(--report-label "$REPORT_LABEL")
    fi
    java "${APP_CAP_OPTS[@]}" \
      -cp "$ROOT/chaos/build/install/chaos/lib/*" \
      io.raftkv.chaos.ChaosHarness "${JAVA_ARGS[@]}"
    ;;
esac
