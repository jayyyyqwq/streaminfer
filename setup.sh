#!/usr/bin/env bash
# Install everything streaminfer needs and make sure it builds.
set -euo pipefail
cd "$(dirname "$0")"

command -v java >/dev/null || { echo "Java 21 is required" >&2; exit 1; }
echo "installing dependencies"
./mvnw -q -B dependency:go-offline
echo "checking the build"
./mvnw -q -B -DskipTests package

echo "setup done. next: ./run.sh"
