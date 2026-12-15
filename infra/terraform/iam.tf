# -----------------------------------------------------------------------------
# 5 Segregated Service Accounts (Least Privilege, ZERO Static JSON Keys)
# -----------------------------------------------------------------------------
locals {
  service_accounts = {
    dataflow_worker = {
      account_id   = "sa-dataflow-worker"
      display_name = "Dataflow Worker SA (Least Privilege)"
      description  = "Runs Apache Beam Dataflow Batch/Streaming Flex Templates"
    }
    dataproc_runner = {
      account_id   = "sa-dataproc-runner"
      display_name = "Dataproc Serverless Runner SA (Least Privilege)"
      description  = "Runs PySpark Serverless Batch reconciliation & skew lab"
    }
    dbt_runner = {
      account_id   = "sa-dbt-runner"
      display_name = "dbt Medallion ELT Runner SA (Least Privilege)"
      description  = "Executes unified dbt-bigquery Bronze -> Silver/Quarentena -> Gold & FinOps pipelines"
    }
    workflows_orchestrator = {
      account_id   = "sa-workflows-orchestrator"
      display_name = "Cloud Workflows Orchestrator SA (Least Privilege)"
      description  = "Orchestrates Eventarc -> OIDC Validator -> BigQuery KPI Audit -> Firestore & Alerts"
    }
    ingestion_validator = {
      account_id   = "sa-ingestion-validator"
      display_name = "Ingestion Contract Validator SA (Least Privilege)"
      description  = "Runs OIDC-protected Cloud Run Function validating GCS files against YAML contracts"
    }
  }
}

resource "google_service_account" "platform_sas" {
  for_each = local.service_accounts

  account_id   = each.value.account_id
  display_name = each.value.display_name
  description  = each.value.description

  depends_on = [google_project_service.enabled_apis["iam.googleapis.com"]]
}

# -----------------------------------------------------------------------------
# 1. sa-dataflow-worker (Resource-level GCS, BQ Bronze, Pub/Sub, Firestore)
# -----------------------------------------------------------------------------
resource "google_project_iam_member" "dataflow_worker_role" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_project_iam_member" "dataflow_firestore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_project_iam_member" "dataflow_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_artifact_registry_repository_iam_member" "dataflow_ar_reader" {
  location   = var.region
  repository = google_artifact_registry_repository.flex_templates.repository_id
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_storage_bucket_iam_member" "dataflow_artifacts_viewer" {
  bucket = google_storage_bucket.platform_buckets["artifacts"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_storage_bucket_iam_member" "dataflow_raw_viewer" {
  bucket = google_storage_bucket.platform_buckets["raw"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_storage_bucket_iam_member" "dataflow_staging_admin" {
  bucket = google_storage_bucket.platform_buckets["staging"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_storage_bucket_iam_member" "dataflow_dlq_admin" {
  bucket = google_storage_bucket.platform_buckets["dlq"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_bigquery_dataset_iam_member" "dataflow_bq_bronze_editor" {
  dataset_id = google_bigquery_dataset.layers["bronze"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_pubsub_subscription_iam_member" "dataflow_pubsub_sub" {
  subscription = google_pubsub_subscription.gateway_events_sub.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

resource "google_pubsub_topic_iam_member" "dataflow_pubsub_dlq_pub" {
  topic  = google_pubsub_topic.gateway_events_dlq.name
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.platform_sas["dataflow_worker"].email}"
}

# -----------------------------------------------------------------------------
# 2. sa-dataproc-runner (Resource-level GCS Raw/Staging, BQ Bronze)
# -----------------------------------------------------------------------------
resource "google_project_iam_member" "dataproc_worker_role" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

resource "google_storage_bucket_iam_member" "dataproc_raw_viewer" {
  bucket = google_storage_bucket.platform_buckets["raw"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

resource "google_storage_bucket_iam_member" "dataproc_artifacts_viewer" {
  bucket = google_storage_bucket.platform_buckets["artifacts"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

resource "google_project_iam_member" "dataproc_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

resource "google_storage_bucket_iam_member" "dataproc_staging_admin" {
  bucket = google_storage_bucket.platform_buckets["staging"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dataproc_bq_bronze_editor" {
  dataset_id = google_bigquery_dataset.layers["bronze"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dataproc_runner"].email}"
}

# -----------------------------------------------------------------------------
# 3. sa-dbt-runner (BQ Bronze read, Silver/Quarentena/Gold/FinOps write, Job User)
# -----------------------------------------------------------------------------
resource "google_project_iam_member" "dbt_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_bronze_viewer" {
  dataset_id = google_bigquery_dataset.layers["bronze"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_silver_editor" {
  dataset_id = google_bigquery_dataset.layers["silver"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_quarentena_editor" {
  dataset_id = google_bigquery_dataset.layers["quarentena"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_gold_editor" {
  dataset_id = google_bigquery_dataset.layers["gold"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

resource "google_bigquery_dataset_iam_member" "dbt_finops_editor" {
  dataset_id = google_bigquery_dataset.layers["finops"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.platform_sas["dbt_runner"].email}"
}

# -----------------------------------------------------------------------------
# 4. sa-workflows-orchestrator (OIDC Validator, Secret Webhook, Firestore, BQ)
# -----------------------------------------------------------------------------

resource "google_project_iam_member" "workflows_firestore_user" {
  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_project_iam_member" "workflows_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_project_iam_member" "workflows_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_secret_manager_secret_iam_member" "workflows_webhook_accessor" {
  secret_id = google_secret_manager_secret.alert_webhook_url.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

# -----------------------------------------------------------------------------
# 5. sa-ingestion-validator (GCS Raw read + Logging for OIDC Cloud Run Function)
# -----------------------------------------------------------------------------
resource "google_storage_bucket_iam_member" "validator_raw_viewer" {
  bucket = google_storage_bucket.platform_buckets["raw"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["ingestion_validator"].email}"
}

resource "google_storage_bucket_iam_member" "validator_artifacts_viewer" {
  bucket = google_storage_bucket.platform_buckets["artifacts"].name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.platform_sas["ingestion_validator"].email}"
}

resource "google_project_iam_member" "validator_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.platform_sas["ingestion_validator"].email}"
}
