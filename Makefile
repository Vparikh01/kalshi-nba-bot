.PHONY: setup sync record curate validate backtest backtest-holdout shadow test lint fmt list-markets summary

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

STRATEGY ?= maker_fv
CONFIG ?= config/strategies/$(STRATEGY).yaml

backtest:
	$(UV) run python -m knba.run.backtest --config $(CONFIG)

backtest-holdout:
	$(UV) run python -m knba.run.backtest --config $(CONFIG) --holdout

shadow:
	@echo "shadow is M5; not implemented yet" && exit 1

test:
	$(UV) run pytest

lint:
	$(UV) run ruff check src tests
	$(UV) run ruff format --check src tests

fmt:
	$(UV) run ruff format src tests
	$(UV) run ruff check --fix src tests
