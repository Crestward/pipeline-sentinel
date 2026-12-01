.PHONY: help test lint typecheck check reset-warehouse lab-verify incidents incidents-test incidents-check dev-dummy

help:
	@echo "make test             run unit tests (no warehouse)"
	@echo "make check            lint + format check + type-check + unit tests (what CI runs)"
	@echo "make reset-warehouse  rebuild the fault lab database from scratch (~30 s)"
	@echo "make lab-verify       is the lab exactly in its clean state?"
	@echo "make incidents        capture train + dev live (210 incidents, ~70 min, no LLM calls; resumable)"
	@echo "make incidents-test   capture the 90 test incidents (Phase 15, task 15.0)"
	@echo "make incidents-check  the committed incident sets reproduce from the seed"
	@echo "make dev-dummy        the dummy config over the dev bundles, scored"
	@echo "Needs warehouse-graph next door (or WAREHOUSE_GRAPH_DIR) with Postgres up and the graph built:"
	@echo "  cd ../warehouse-graph && make graph"

test:
	uv run pytest -q -m "not lab and not checkout"

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run mypy

check: lint typecheck test

reset-warehouse:
	uv run pipeline-sentinel lab reset

lab-verify:
	uv run pipeline-sentinel lab verify

incidents:
	uv run pipeline-sentinel live --split train
	uv run pipeline-sentinel live --split dev --configs dummy-live
	uv run pipeline-sentinel incidents manifest

# Phase 15 only (P2-D8): nothing reads the test incidents before the one test run.
incidents-test:
	uv run pipeline-sentinel live --split test
	uv run pipeline-sentinel incidents manifest

incidents-check:
	uv run pipeline-sentinel incidents check

dev-dummy:
	uv run pipeline-sentinel offline --split dev --config dummy
