#!/usr/bin/env bash
# run-dispatcher.sh — build (if needed) and run TaskDispatcher
#
# Usage:
#   scripts-java/run-dispatcher.sh           # uses scripts-java/.env
#   scripts-java/run-dispatcher.sh --rebuild # force mvn package first
#
# The script looks for a .env file next to itself (scripts-java/.env).
# Copy scripts-java/.env.example → scripts-java/.env and fill in your values.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
JAR="$SCRIPT_DIR/target/verify-demo.jar"

# ── Load .env ─────────────────────────────────────────────────────────────────
if [[ -f "$ENV_FILE" ]]; then
    echo "→ Loading config from $ENV_FILE"
    # Export each non-comment, non-blank line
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
    # Reactor build from the repo root: scripts-java depends on the agent-session
    # module, so build it and its module dependencies together (-pl … -am).
    (cd "$SCRIPT_DIR/.." && mvn -q -pl scripts-java -am package)
    echo "→ Build complete: $JAR"
fi

# ── Run ───────────────────────────────────────────────────────────────────────
echo "→ Starting TaskDispatcher..."
echo ""
exec java -cp "$JAR" com.ibm.verify.demo.TaskDispatcher
