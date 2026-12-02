.PHONY: setup sync record curate validate backtest backtest-holdout shadow shadow-report test lint fmt list-markets summary pull-pbp train-wp

UV ?= uv
DATE ?= $(shell date -u +%Y-%m-%d)
CONFIG ?= config/settings.yaml

setup: sync
	mkdir -p data/raw data/curated data/state data/spool

sync:
	$(UV) sync

record:
	$(UV) run python -m knba.run.record --config $(CONFIG)

curate:
	$(UV) run python -m knba.data.curate --config $(CONFIG) --date $(DATE)

summary:
	$(UV) run python -m knba.recorder.health --config $(CONFIG) --summary --date $(DATE)

list-markets:
	$(UV) run python -m knba.run.list_markets --env prod
	$(UV) run python -m knba.run.list_markets --env demo

pull-pbp:
	$(UV) run python -m knba.data.nba_history --gamelog-only 2020-21 --seasons 2021-22 2022-23 2023-24 2024-25

train-wp:
	$(UV) run python -m knba.models.wp_ingame --config config/settings.yaml

STRATEGY ?= maker_fv
CONFIG ?= config/strategies/$(STRATEGY).yaml

backtest:
	$(UV) run python -m knba.run.backtest --config $(CONFIG)

backtest-holdout:
	$(UV) run python -m knba.run.backtest --config $(CONFIG) --holdout

SHADOW_CONFIG ?= config/shadow.yaml

shadow:
	$(UV) run python -m knba.broker.shadow --config $(SHADOW_CONFIG)

shadow-report:
	$(UV) run python -m knba.broker.shadow --config $(SHADOW_CONFIG) --report

test:
	$(UV) run pytest

lint:
	$(UV) run ruff check src tests
	$(UV) run ruff format --check src tests

fmt:
	$(UV) run ruff format src tests
	$(UV) run ruff check --fix src tests
