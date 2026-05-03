#!/bin/bash
set -uo pipefail

# Block AWS metadata endpoint at the network level
iptables -A OUTPUT -d 169.254.169.254 -j DROP 2>/dev/null || true
iptables -A OUTPUT -d 169.254.170.2 -j DROP 2>/dev/null || true  # Fargate task metadata

mkdir -p /workspace
cd /workspace

CAST_FILE=/workspace/session.cast

# Record the runner inside an asciinema PTY so we can replay the terminal session.
# --quiet suppresses asciinema's own banner so it doesn't pollute the user-visible logs.
# stdout from the recorded command still streams to the container's stdout, so the
# worker's log_callback continues to receive real-time output.
asciinema rec \
    --quiet \
    --idle-time-limit 2 \
    --command "python3 /app/runner.py" \
    "$CAST_FILE"
RUNNER_EXIT=$?

# Optional: if the worker passed a pre-signed S3 PUT URL, upload directly from
# the sandbox (this is the Fargate path — the sandbox has no AWS creds).
if [ -n "${SESSION_CAST_UPLOAD_URL:-}" ] && [ -f "$CAST_FILE" ]; then
    curl -sS --fail \
        -X PUT \
        -H "Content-Type: application/json" \
        --upload-file "$CAST_FILE" \
        "$SESSION_CAST_UPLOAD_URL" \
        > /dev/null \
        || echo "[entrypoint] WARN: failed to upload session.cast" >&2
fi

exit "$RUNNER_EXIT"
