#!/usr/bin/env bash
# One-shot local setup: virtualenv + dependencies + .env scaffold.
# Usage:  bash setup.sh
set -e

echo "→ Creating virtualenv (venv/) ..."
python3 -m venv venv
# shellcheck disable=SC1091
source venv/bin/activate

echo "→ Installing dependencies ..."
pip install --quiet --upgrade pip
pip install --quiet -r requirements.txt

if [ ! -f .env ]; then
  cp .env.example .env
  echo "→ Created .env from .env.example."
else
  echo "→ .env already exists — leaving it as-is."
fi

cat <<'EOF'

✅ Setup done. Next steps:

  1) Edit .env and paste your credentials
     (each line in .env.example says where to get the key).

  2) Start the dashboard:
       source venv/bin/activate
       python run_dashboard.py        # http://127.0.0.1:8081  (login: admin / your ADMIN_PASSWORD)

  3) In a SECOND terminal, start the worker:
       source venv/bin/activate
       python worker.py

Database tables are created automatically on first run — no manual SQL.
To deploy on Railway instead, see SETUP.md.
EOF
