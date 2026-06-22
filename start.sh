#!/usr/bin/env bash
# One-command launcher.
#
# First run: Google OAuth browser pops up — sign in as
# your-google-account@example.com and click "Allow". After that, credentials.json
# is saved and subsequent runs skip OAuth entirely.
#
# This script starts:
#   • the worker (background) — picks up scrape jobs from Supabase
#   • the dashboard (foreground) — http://127.0.0.1:8081
#
# Ctrl+C cleanly stops both.

set -euo pipefail
cd "$(dirname "$0")"

PY="./venv/bin/python"

[ ! -d venv ] && { echo "venv missing — run: python3 -m venv venv && ./venv/bin/pip install -r requirements.txt"; exit 1; }
[ ! -f us_cities.json ] && "$PY" scripts/generate_cities.py

# Trigger OAuth flow once if credentials.json doesn't exist yet.
if [ ! -f credentials.json ]; then
  echo ""
  echo "[!] First run — your browser will pop up for Google sign-in."
  echo "    Sign in as your-google-account@example.com, then click Allow."
  echo ""
  "$PY" worker.py --once || true
fi

# Start worker in background, dashboard in foreground.
"$PY" worker.py &
WORKER_PID=$!

cleanup() {
  echo ""
  echo "[*] stopping worker (pid $WORKER_PID)..."
  kill "$WORKER_PID" 2>/dev/null || true
  wait "$WORKER_PID" 2>/dev/null || true
}
trap cleanup INT TERM EXIT

# Give worker a moment to connect, then open browser.
sleep 2
( sleep 1 && open "http://127.0.0.1:8081" ) &

"$PY" run_dashboard.py
