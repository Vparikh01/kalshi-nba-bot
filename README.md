# kalshi-nba-bot

Recorder, research and (paper) market-making for Kalshi NBA markets. Scope and milestones:
`PLAN.md`. Guardrails: `CLAUDE.md`. Verified facts and decisions: `docs/decisions.md`.
Status: `reports/`. **No code in this repo places orders.**

## Quick start

```bash
brew install uv            # or: curl -LsSf https://astral.sh/uv/install.sh | sh
make setup                 # uv sync + data dirs
make lint test
make list-markets          # open NBA markets on prod and demo (public data, no keys)
cp .env.example .env       # add the read-only prod key for the WebSocket recorder
make record                # recorder in the foreground (Ctrl-C flushes and publishes)
uv run python -m knba.run.record --no-ws    # everything except the WebSocket (no key needed)
make curate DATE=2026-11-28
make summary DATE=2026-11-28
```

Network tests (real public APIs): `KNBA_NETWORK_TESTS=1 uv run pytest -m network`.

## Layout

| Path | What |
|---|---|
| `src/knba/clients/` | Kalshi read-only REST + signing, odds (ESPN, Odds API), nba_api wrapper |
| `src/knba/recorder/` | discovery, WebSocket recorder, odds and game-state pollers, writer, health |
| `src/knba/data/` | curation (book reconstruction, top-of-book validation), schemas, look-ahead guard |
| `src/knba/broker/live.py` | disabled stub (CLAUDE.md) |
| `config/` | `settings.yaml`, `fees.yaml`, `risk.yaml` |
| `deploy/` | systemd units, docker-compose, VM setup and runbook |
| `data/` | gitignored; `raw/` is append-only and never edited |
