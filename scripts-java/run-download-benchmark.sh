#!/usr/bin/env bash
# run-download-benchmark.sh — build (if needed) and run DownloadBenchmark
#
# Downloads all tenants from verify-demo.tenants, zips them in-memory,
# repeats RUNS times, and prints per-run and aggregate latency statistics.
#
# Usage:
#   scripts-java/run-download-benchmark.sh           # uses scripts-java/.env
#   scripts-java/run-download-benchmark.sh --rebuild # force mvn package first
#
# Optional env vars (set in .env or export before running):
#   RUNS      — number of full download+zip cycles  (default: 5)
#   DB_NAME   — MongoDB database name               (default: verify-demo)
#   COLL_NAME — collection name                     (default: tenants)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
JAR="$SCRIPT_DIR/target/verify-demo.jar"

# ── Load .env ─────────────────────────────────────────────────────────────────
if [[ -f "$ENV_FILE" ]]; then
    echo "→ Loading config from $ENV_FILE"
    set -o allexport
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +o allexport
else
    echo "WARNING: $ENV_FILE not found — using environment variables as-is."
    echo "         Run:  cp $SCRIPT_DIR/.env.example $ENV_FILE"
    echo "         Then edit $ENV_FILE and set MONGODB_URI."
    echo ""
fi

# ── Guard: MONGODB_URI must be set ────────────────────────────────────────────
if [[ -z "${MONGODB_URI:-}" ]]; then
    echo "ERROR: MONGODB_URI is not set."
    echo "       Set it in $ENV_FILE or export it before running this script."
    exit 1
fi

# ── Build if JAR is missing or --rebuild was requested ───────────────────────
REBUILD=false
for arg in "$@"; do
    [[ "$arg" == "--rebuild" ]] && REBUILD=true
done

if [[ "$REBUILD" == "true" || ! -f "$JAR" ]]; then
    echo "→ Building JAR..."
    (cd "$SCRIPT_DIR" && mvn package -q)
    echo "→ Build complete: $JAR"
fi

# ── Run ───────────────────────────────────────────────────────────────────────
echo "→ Starting DownloadBenchmark  (RUNS=${RUNS:-5}  DB=${DB_NAME:-verify-demo}  COLL=${COLL_NAME:-tenants})..."
echo ""
exec java -cp "$JAR" com.ibm.verify.demo.DownloadBenchmark
