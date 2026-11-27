# CLAUDE.md: Kalshi NBA bot

Read `PLAN.md` for scope and milestones. These rules override it.

## Hard guardrails
- **Never place, amend or cancel orders against Kalshi production.** Authenticated trading code may only target the demo environment. `broker/live.py` stays a stub that raises `RuntimeError` unless `KALSHI_ENV=prod`, `ENABLE_LIVE=1` and a manual confirmation file exist. Do not create that file, set `ENABLE_LIVE`, or weaken this check.
- Read-only public market data from production is allowed. Public REST needs no keys. The Kalshi WebSocket requires authentication even for public channels, so the recorder may use a production API key created with only the `read` scope; it must refuse to start if that key holds any `write` scope. No production key with write scopes may exist on the recorder VM or in this repo's config.
- Never commit secrets. Keys live in `.env` (gitignored) and private key files outside the repo. Never print key contents in logs.
- Never edit or delete files under `data/raw/`. Raw data is append-only; fixes happen in curation.
- Do not add a dependency on a paid service without noting its cost in `docs/decisions.md`.

## Correctness rules
- No look-ahead: any value used at decision time t must have a receive timestamp < t. Keep the look-ahead test passing.
- Prices are integers in cents (or the API's fixed-point units) internally. No floats for money; use `Decimal` or integer cents.
- Fees come only from `config/fees.yaml` via `sim/fees.py`. No hardcoded fee constants elsewhere.
- One strategy implementation for all brokers. Do not fork strategy logic per environment.
- Backtests are deterministic: fixed seeds, config hash and git SHA written into every report.
- The holdout period defined in `config/settings.yaml` is never used for tuning. Only `run/backtest.py --holdout` reads it.

## Working conventions
- Python 3.12, `uv`, `ruff`, `pytest`. Run `make lint test` before declaring a task done.
- Vendored code (`src/knba/sim/pmb/`) keeps its LICENSE and a `VENDORED.md` noting the upstream commit and every local change.
- Every milestone ends with a short report in `reports/` (what was built, numbers, gate pass/fail).
- Record design decisions and answers to PLAN.md section 6 questions in `docs/decisions.md` with dates and sources.
- When an API behaves differently from the docs, write a failing test that captures the real behavior before working around it.

## Commands
- `make record`: run recorder locally (demo keys not required for public channels).
- `make curate DATE=YYYY-MM-DD`
- `make backtest STRATEGY=maker_fv CONFIG=config/strategies/maker_fv.yaml`
- `make shadow STRATEGY=maker_fv`
- `make test`, `make lint`
