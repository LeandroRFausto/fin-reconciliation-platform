.PHONY: help setup lint test gen-data validate-contracts upload-raw tf-init tf-validate tf-plan tf-apply tf-destroy

TF_DIR := infra/terraform
INGESTION_DATE ?= 2026-12-03
RAW_BUCKET ?= gs://fin-recon-leandro-dev-raw

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

setup: ## Sync Python 3.12 environment with uv (including dbt group)
	uv sync --python 3.12 --group dbt

lint: ## Run ruff and sqlfluff
	uv run ruff check .
	@if [ -d warehouse ]; then uv run sqlfluff lint warehouse/; fi

test: ## Run unit test suite
	uv run pytest

gen-data: ## Generate 5M synthetic financial transactions (~400MB Parquet)
	uv run python -m data_generator.generate_transactions --num-transactions 5000000 --output-dir data_local --ingestion-date $(INGESTION_DATE)

validate-contracts: ## Validate generated Parquet datasets against YAML Data Contracts
	uv run python -m contracts.validator --contract contracts/bank_settlement.yaml --input data_local/bank_settlement/ingestion_date=$(INGESTION_DATE) --reference-date $(INGESTION_DATE) --fail-on-invalid
	uv run python -m contracts.validator --contract contracts/erp_orders.yaml --input data_local/erp_orders/ingestion_date=$(INGESTION_DATE) --reference-date $(INGESTION_DATE) --fail-on-invalid
	uv run python -m contracts.validator --contract contracts/gateway_events.yaml --input data_local/gateway_events/ingestion_date=$(INGESTION_DATE) --reference-date $(INGESTION_DATE)

upload-raw: ## Upload generated Parquet partitions to CMEK-encrypted GCS raw bucket
	CLOUDSDK_METRICS_ENVIRONMENT="$${CLOUDSDK_METRICS_ENVIRONMENT:+$${CLOUDSDK_METRICS_ENVIRONMENT} }datacloud.antigravity" gcloud storage cp -r data_local/gateway_events data_local/bank_settlement data_local/erp_orders data_local/merchants_raw data_local/taxas_mdr $(RAW_BUCKET)/

dataform-compile: ## Compile Dataform SQLX project (Bronze -> Silver + Quarentena)
	cd warehouse/dataform && dataform compile

dbt-build: ## Run dbt build (intermediate, SCD2 snapshot, Gold marts, FinOps views, 32 tests)
	cd warehouse/dbt_conciliacao && uv run dbt build --profiles-dir .

apply-policy-tags: ## Apply BigQuery Data Catalog Policy Tags to Gold PII/PCI columns
	uv run python warehouse/bigquery_security/apply_policy_tags.py

dataplex-audit: ## Compute live Gold KPIs and update Dataplex reconciliation-audit Aspect
	uv run python governance/dataplex/update_audit_aspect.py

sync-dataform-gcp: ## Sync warehouse/dataform SQLX files to GCP Dataform workspace
	uv run python orchestration/cloud_workflows/sync_dataform_workspace.py

backfill-drill: ## Run 2x idempotent backfill drill proving 0 duplicates in Silver & Gold
	uv run python orchestration/airflow_local/scripts/run_backfill_idempotency_drill.py

airflow-up: ## Start local Airflow standalone (zero Cloud Composer cost)
	docker compose -f orchestration/airflow_local/docker-compose.yml up -d

airflow-down: ## Stop local Airflow standalone
	docker compose -f orchestration/airflow_local/docker-compose.yml down

tf-init: ## Initialize Terraform providers
	cd $(TF_DIR) && terraform init

tf-validate: ## Format-check and validate Terraform
	cd $(TF_DIR) && terraform fmt -check -recursive && terraform validate

tf-plan: ## Run Terraform plan
	cd $(TF_DIR) && terraform plan

tf-apply: ## Apply Terraform infrastructure
	cd $(TF_DIR) && terraform apply

tf-destroy: ## Destroy Terraform infrastructure (FinOps cleanup)
	cd $(TF_DIR) && terraform destroy
