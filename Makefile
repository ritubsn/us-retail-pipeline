SHELL := /bin/bash
.DEFAULT_GOAL := help

############################################
# Help
############################################
help:
	@echo "Available targets:"
	@echo "  make up                 Start local stack"
	@echo "  make down               Stop local stack"
	@echo "  make rebuild            Rebuild containers"
	@echo "  make build              Build project image"
	@echo "  make logs               Show JSON logs"
	@echo "  make logs-airflow       Tail Airflow logs"
	@echo "  make lint               Run ruff + black checks"
	@echo "  make format             Auto-format code"
	@echo "  make test               Run all tests"
	@echo "  make test-airflow       Run Airflow DAG tests"
	@echo "  make test-spark         Run Spark tests"
	@echo "  make spark-local        Run Spark transform locally"
	@echo "  make terraform-fmt      Format Terraform"
	@echo "  make terraform-validate Validate Terraform"
	@echo "  make terraform-apply    Apply Terraform (manual use)"
	@echo "  make clean              Clean local artifacts"

############################################
# Docker / Airflow
############################################
up:
	docker compose up -d --build

down:
	docker compose down -v

rebuild:
	docker compose down -v
	docker compose up -d --build

build:
	docker compose build

logs-airflow:
	docker compose logs -f airflow-webserver airflow-scheduler

############################################
# Code Quality
############################################
lint:
	ruff check .
	black --check .

format:
	black .
	ruff check . --fix

############################################
# Testing
############################################
test:
	pytest -q

test-airflow:
	pytest airflow/tests -q

test-spark:
	pytest spark/tests -q

############################################
# Spark
############################################
spark-local:
	python -m spark.jobs.transform_us_retail \
		--input-path data/sample/us_retail_sample.csv \
		--output-path data/curated/us_retail

############################################
# Terraform
############################################
terraform-fmt:
	cd terraform && terraform fmt -recursive

terraform-validate:
	cd terraform && terraform init -backend=false && terraform fmt -check -recursive && terraform validate

terraform-apply:
	cd terraform && terraform apply -auto-approve

############################################
# Logs
############################################
logs:
	mkdir -p logs && find logs -type f -name "*.jsonl" -maxdepth 1 -print -exec tail -n 20 {} \;

############################################
# Cleanup
############################################
clean:
	rm -rf logs data/curated/*
	rm -rf .pytest_cache

############################################
# Phony targets
############################################
.PHONY: help up down rebuild build logs logs-airflow \
        lint format test test-airflow test-spark \
        spark-local terraform-fmt terraform-validate terraform-apply clean