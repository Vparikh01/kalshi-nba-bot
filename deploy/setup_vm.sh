#!/usr/bin/env bash
# One-time setup of the recorder on a fresh Ubuntu 22.04+/Debian 12 VM (x86_64 or arm64).
# Run as a sudo-capable user:   bash setup_vm.sh <git-repo-url>
# Contains no secrets. You add /opt/knba/.env and the read-only key file afterwards.
set -euo pipefail

REPO_URL="${1:?usage: setup_vm.sh <git-repo-url>}"

sudo apt-get update -y
sudo apt-get install -y git chrony ca-certificates curl
sudo systemctl enable --now chrony   # recv_ns timestamps depend on an NTP-synced clock

# 2 GB swap for 1 GB free-tier machines (skipped if swap already exists)
if ! swapon --show | grep -q .; then
  sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
  sudo mkswap /swapfile && sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
fi

id knba >/dev/null 2>&1 || sudo useradd --create-home --shell /bin/bash knba
sudo mkdir -p /opt/knba && sudo chown knba:knba /opt/knba
sudo -u knba bash -c 'curl -LsSf https://astral.sh/uv/install.sh | sh'
if [ ! -d /opt/knba/.git ]; then
  sudo -u knba git clone "$REPO_URL" /opt/knba
fi
sudo -u knba bash -c 'cd /opt/knba && ~/.local/bin/uv python install 3.12 && ~/.local/bin/uv sync --frozen --no-dev'
sudo -u knba mkdir -p /opt/knba/data/raw /opt/knba/data/spool /opt/knba/data/state /opt/knba/data/curated /home/knba/.kalshi /home/knba/.cache
sudo chmod 700 /home/knba/.kalshi

sudo cp /opt/knba/deploy/systemd/knba-recorder.service /opt/knba/deploy/systemd/knba-summary.service /opt/knba/deploy/systemd/knba-summary.timer /etc/systemd/system/
sudo systemctl daemon-reload
echo
echo "Next: create /opt/knba/.env (from .env.example, mode 600, owner knba) and copy the"
echo "read-only key to /home/knba/.kalshi/prod_read.pem (mode 600), then:"
echo "  sudo systemctl enable --now knba-recorder knba-summary.timer"
