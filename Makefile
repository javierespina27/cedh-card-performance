.PHONY: setup ingest silver gold model all test docker-build docker-run docker-test minio-up minio-down airflow-build airflow-up airflow-down airflow-logs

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

model:
	python -m cedh_pipeline.run model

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

minio-up:
	docker compose up -d minio

minio-down:
	docker compose stop minio

airflow-build:
	docker compose --profile airflow build airflow

airflow-up:
	docker compose --profile airflow up -d minio airflow

airflow-down:
	docker compose --profile airflow down

airflow-logs:
	docker compose --profile airflow logs -f airflow
