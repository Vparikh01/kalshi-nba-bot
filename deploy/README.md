# Deploying the recorder (free tier)

Budget: $0 (docs/decisions.md D8). Target: one small always-on Linux VM.

| Option | Shape | Notes |
|---|---|---|
| Oracle Cloud Always Free | Ampere A1 (arm64), up to 2 OCPU / 12 GB; or VM.Standard.E2.1.Micro (x86, 1 GB) | A1 capacity is often unavailable; retry, or use E2.1.Micro. 200 GB block storage free. |
| Google Cloud free tier | e2-micro (1 shared vCPU, 1 GB), 30 GB standard disk, us-west1 / us-central1 / us-east1 only | Re-check current terms before creating it; egress beyond the free allowance costs money, so pull data with `rsync` sparingly. |

Ubuntu 22.04+/Debian 12. The recorder needs ~150–300 MB RAM; `setup_vm.sh` adds 2 GB swap.
Run **curation on your own machine**, not the 1 GB VM: a full day of book events doesn't fit in that RAM.

## 1. Create the read-only Kalshi key (once, on kalshi.com)

The WebSocket requires authentication even for public data (D1). Create a **production** API key
with **scopes `["read"]` only**. In the UI, untick every write permission. Via the API, use
`POST /trade-api/v2/api_keys` with `"scopes": ["read"]`. A key created without scopes gets read+write; the
recorder detects that and exits with code 2. Save the private key as `prod_read.pem`.

## 2. Set up the VM

```bash
# on the VM, as your sudo user
curl -LsSf https://raw.githubusercontent.com/<you>/<repo>/main/deploy/setup_vm.sh -o setup_vm.sh
bash setup_vm.sh https://github.com/<you>/<repo>.git
#   (private repo: clone with a deploy key or `gh repo clone` instead, then run the script)

# from your machine: copy the key (never commit it)
scp prod_read.pem <vm>:/tmp/prod_read.pem
# on the VM
sudo install -o knba -g knba -m 600 /tmp/prod_read.pem /home/knba/.kalshi/prod_read.pem && rm /tmp/prod_read.pem
sudo -u knba cp /opt/knba/.env.example /opt/knba/.env && sudo chmod 600 /opt/knba/.env
sudo -u knba nano /opt/knba/.env
#   KALSHI_PROD_READ_API_KEY_ID=<key id>
#   KALSHI_PROD_READ_PRIVATE_KEY_PATH=/home/knba/.kalshi/prod_read.pem
#   ODDS_API_KEY=<optional, free plan>
#   KNBA_ALERT_WEBHOOK=<optional Slack/Discord webhook>
#   ENABLE_LIVE=0
```

## 3. Verify, then start

```bash
cd /opt/knba
sudo -u knba .venv/bin/python -m knba.run.list_markets --env prod   # public data check
sudo -u knba .venv/bin/python -m knba.run.record --log-level INFO   # foreground; Ctrl-C after
#   look for "production key verified read-only" and "subscribed N new markets"
sudo systemctl enable --now knba-recorder knba-summary.timer
```

## 4. Operate

```bash
systemctl status knba-recorder
journalctl -u knba-recorder -f
cat /opt/knba/data/state/heartbeat.json            # counters, gaps, problems, disk
ls /opt/knba/data/state/summaries/                 # daily summaries (00:15 UTC)
sudo systemctl restart knba-recorder               # forced-disconnect test; check gap/resync counters
```

Pull data to your machine for curation (raw files are immutable, so `--ignore-existing` is safe):

```bash
rsync -av --ignore-existing <vm>:/opt/knba/data/raw/ data/raw/
uv run python -m knba.data.curate --date 2026-11-28
```

Update the code: `cd /opt/knba && sudo -u knba git pull && sudo -u knba ~/.local/bin/uv sync --frozen --no-dev && sudo systemctl restart knba-recorder`.

## Docker alternative

```bash
cd /opt/knba && KALSHI_KEY_FILE=/home/knba/.kalshi/prod_read.pem docker compose -f deploy/docker-compose.yml up -d --build
```

Adds ~100 MB RAM; prefer systemd on a 1 GB VM.

## Shadow broker (M5, paper only)

`knba-shadow` runs the strategies in `config/shadow.yaml` on the recorder's live files and
places no orders: it has no order client and needs no keys. It reads `data/raw` and
`data/spool` and can write only `data/state/shadow` (systemd `ReadWritePaths`). It runs at
low CPU and IO priority so the recorder comes first.

First start needs the curated end-of-day book state for the day before `start_hour` (books
are only snapshotted when the recorder subscribes). From your machine, after
`make curate DATE=<that day>`:

```bash
ssh <vm> 'sudo install -d -o knba -g knba /opt/knba/data/state/shadow/seed'
scp data/curated/kalshi/book_state/<day>.json.gz <vm>:/tmp/seed.json.gz
ssh <vm> 'sudo install -o knba -g knba -m 644 /tmp/seed.json.gz /opt/knba/data/state/shadow/seed/book_state-<day>.json.gz'
```

Then on the VM:

```bash
cd /opt/knba && sudo -u knba git pull && sudo -u knba ~/.local/bin/uv sync --frozen --no-dev
sudo cp deploy/systemd/knba-shadow.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now knba-shadow
cat /opt/knba/data/state/shadow/status.json     # lag_s falls to ~10 once caught up
sudo -u knba .venv/bin/python -m knba.broker.shadow --report
```

The recorder does not need a restart for this (no dependency changes). A checkpoint every
5 minutes lets a restart resume where it stopped. After a code change that breaks the
checkpoint, the service exits with code 5; then run it once with `--reset` (this restarts
from `start_hour` and discards the ledger).
