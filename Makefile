.PHONY: setup ingest silver gold all test docker-build docker-run docker-test

setup:
	uv venv .venv --python 3.12
	uv pip install --python .venv -r requirements.txt
	uv pip install --python .venv -e .

ingest:
	python -m cedh_pipeline.run ingest

silver:
	python -m cedh_pipeline.run silver

gold:
	python -m cedh_pipeline.run gold

all:
	python -m cedh_pipeline.run all

test:
	pytest -q

docker-build:
	docker compose build

docker-run:
	docker compose run --rm pipeline all

docker-test:
	docker compose run --rm --entrypoint pytest pipeline -q
