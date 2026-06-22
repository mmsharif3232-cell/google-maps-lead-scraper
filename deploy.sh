#!/usr/bin/env bash
# Deploys the worker to a Linux VPS as a systemd service.
#
# Prereq: complete the Google OAuth flow locally first so credentials.json
# exists at the project root — the VPS is headless and cannot do OAuth.

set -euo pipefail

VPS="${VPS:-root@YOUR_VPS_IP}"
REMOTE_DIR="${REMOTE_DIR:-/opt/lead-scraper}"

bold() { printf "\033[1m%s\033[0m\n" "$*"; }

bold "[1/6] Installing system dependencies on $VPS"
ssh "$VPS" bash <<'EOF'
set -e
apt-get update -y
apt-get install -y python3 python3-venv python3-pip git curl
# Playwright runtime deps
apt-get install -y \
    libnss3 libatk1.0-0 libatk-bridge2.0-0 libcups2 libdrm2 \
    libxkbcommon0 libxcomposite1 libxdamage1 libxrandr2 libgbm1 \
    libpango-1.0-0 libcairo2 libasound2 libxshmfence1 || true
mkdir -p /opt/lead-scraper
EOF

bold "[2/6] Copying code to $VPS:$REMOTE_DIR"
scp worker.py app.py requirements.txt us_cities.json "$VPS:$REMOTE_DIR/" 2>/dev/null || \
    echo "  (us_cities.json missing — run: python scripts/generate_cities.py)"
ssh "$VPS" "mkdir -p $REMOTE_DIR/dashboard $REMOTE_DIR/scripts"
scp dashboard/__init__.py dashboard/app.py dashboard/db.py dashboard/sheets.py \
    dashboard/job_queue.py dashboard/verify.py dashboard/clients.json \
    dashboard/models.py dashboard/cloudflare.py "$VPS:$REMOTE_DIR/dashboard/"
scp scripts/__init__.py scripts/scraper.py "$VPS:$REMOTE_DIR/scripts/"

bold "[3/6] Copying secrets (.env, client_secret.json, credentials.json)"
scp .env "$VPS:$REMOTE_DIR/.env" || echo "  WARNING: .env missing"
scp client_secret.json "$VPS:$REMOTE_DIR/client_secret.json" 2>/dev/null || \
    echo "  WARNING: client_secret.json missing"
scp credentials.json "$VPS:$REMOTE_DIR/credentials.json" 2>/dev/null || \
    echo "  WARNING: credentials.json missing — run worker.py locally first to generate it"

bold "[4/6] Installing Python dependencies"
ssh "$VPS" bash <<EOF
set -e
cd $REMOTE_DIR
python3 -m venv venv
./venv/bin/pip install --upgrade pip
./venv/bin/pip install -r requirements.txt
./venv/bin/pip install pg8000
./venv/bin/python -m playwright install chromium || true
EOF

bold "[5/6] Installing systemd service"
scp lead-scraper.service "$VPS:/etc/systemd/system/lead-scraper.service"
ssh "$VPS" bash <<'EOF'
set -e
systemctl daemon-reload
systemctl enable lead-scraper
systemctl restart lead-scraper
sleep 2
systemctl is-active lead-scraper && echo "[OK] lead-scraper is active"
EOF

bold "[6/6] Done"
cat <<EOF

Useful commands:
  ssh $VPS systemctl status lead-scraper
  ssh $VPS journalctl -u lead-scraper -f
  ssh $VPS systemctl restart lead-scraper
EOF
