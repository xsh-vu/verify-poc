#!/usr/bin/env bash
# run-tenant-query-benchmark.sh — build (if needed) and run TenantQueryBenchmark
#
# Runs performance analysis and stats collection across queries on `tenants`:
#   1. Hostname lookup
#   2. Plan matching (e.g., ISV_PAID_SUBSCRIPTION_BASE, TRIAL_BASE, CIC_ENTERPRISE)
#   3. ExtendedData key/value filters (e.g., IS_FEDRAMP_TENANT, tms_operations_user)
#   4. Geography & Status filters
#
# Usage:
#   scripts-java/run-tenant-query-benchmark.sh           # uses scripts-java/.env
#   scripts-java/run-tenant-query-benchmark.sh --rebuild # force mvn package first
#
# Optional env vars (set in .env or export before running):
#   WARMUP_ITERATIONS   — warmup runs per query     (default: 50)
#   MEASURE_ITERATIONS  — measured runs per query   (default: 200)
#   DB_NAME             — MongoDB database name     (default: verify-demo)
#   COLL_NAME           — collection name           (default: tenants)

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
    mvn -f "$SCRIPT_DIR/pom.xml" package -DskipTests -q
    echo "  Build complete: $JAR"
fi

# ── Run Benchmark ─────────────────────────────────────────────────────────────
java -cp "$JAR" com.ibm.verify.demo.TenantQueryBenchmark
