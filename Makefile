.PHONY: keys up demo down logs test-unit test-int test-e2e lint contracts

keys:
	uv run scripts/gen_keys.py

up: keys
	docker compose up -d --build --wait

# Idempotent demo data (products, warehouses, stock, demo user) into the running stack
demo:
	uv run scripts/load_demo_data.py

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

test-unit:
	uv run pytest -m unit

test-int:
	uv run pytest -m integration

test-e2e:
	uv run pytest -m e2e tests/e2e

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy libs services/*/src

# Regenerate event JSON Schema snapshots (commit the result deliberately)
contracts:
	uv run python -m shopflow_common.events.export
