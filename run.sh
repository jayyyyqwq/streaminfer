#!/usr/bin/env bash
# One command to check and run streaminfer.
#   ./run.sh                 # checks, then the default demo
#   SKIP_CHECKS=1 ./run.sh   # demo only
set -euo pipefail
cd "$(dirname "$0")"

if [ "${SKIP_CHECKS:-0}" != "1" ]; then
  echo "== checks"
  ./mvnw -q -B verify
fi

echo "== run"
[ -f target/streaminfer.jar ] || ./mvnw -q -B -DskipTests package
java -jar target/streaminfer.jar demo
