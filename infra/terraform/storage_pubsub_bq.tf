# -----------------------------------------------------------------------------
# Cloud Storage Buckets (UBLA + Public Access Prevention + Lifecycle + CMEK)
# -----------------------------------------------------------------------------
locals {
  buckets = {
    raw       = { cmek = true }
    staging   = { cmek = false }
    dlq       = { cmek = false }
    artifacts = { cmek = false }
  }
}

resource "google_storage_bucket" "platform_buckets" {
  for_each = local.buckets

  name                        = "${var.project_id}-${each.key}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.common_labels

  dynamic "encryption" {
    for_each = each.value.cmek ? [1] : []
    content {
      default_kms_key_name = google_kms_crypto_key.data_cmek.id
    }
  }

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [
    google_project_service.enabled_apis["storage.googleapis.com"],
    google_kms_crypto_key_iam_member.gcs_cmek_encrypter,
  ]
}

# -----------------------------------------------------------------------------
# Pub/Sub Topics & Subscriptions (Gateway Events + DLQ)
# -----------------------------------------------------------------------------
resource "google_pubsub_topic" "gateway_events" {
  name   = "gateway-events-topic"
  labels = local.common_labels

  depends_on = [google_project_service.enabled_apis["pubsub.googleapis.com"]]
}

resource "google_pubsub_topic" "gateway_events_dlq" {
  name   = "gateway-events-dlq-topic"
  labels = local.common_labels

  depends_on = [google_project_service.enabled_apis["pubsub.googleapis.com"]]
}

resource "google_pubsub_subscription" "gateway_events_sub" {
  name   = "gateway-events-sub"
  topic  = google_pubsub_topic.gateway_events.id
  labels = local.common_labels

  ack_deadline_seconds       = 60
  message_retention_duration = "86400s" # 1 day

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.gateway_events_dlq.id
    max_delivery_attempts = 5
  }
}

resource "google_pubsub_subscription" "gateway_events_dlq_sub" {
  name   = "gateway-events-dlq-sub"
  topic  = google_pubsub_topic.gateway_events_dlq.id
  labels = local.common_labels

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days
}

# -----------------------------------------------------------------------------
# BigQuery Datasets (Medallion + Quarentena + FinOps, CMEK on Silver & Gold)
# -----------------------------------------------------------------------------
locals {
  bq_datasets = {
    bronze     = { cmek = false, desc = "Raw ingested financial transactions (Dataflow / Dataproc)" }
    silver     = { cmek = true, desc = "Cleansed, deduplicated and reconciled operational layer (dbt-bigquery)" }
    gold       = { cmek = true, desc = "Dimensional Star Schema, SCD2 and monthly closing marts (dbt)" }
    quarentena = { cmek = false, desc = "Quarantined invalid records with rejection_reason (dbt-bigquery / DLQ)" }
    finops     = { cmek = false, desc = "BigQuery FinOps views over INFORMATION_SCHEMA.JOBS" }
  }
}

resource "google_bigquery_dataset" "layers" {
  for_each = local.bq_datasets

  dataset_id                 = each.key
  friendly_name              = "Fin Reconciliation - ${title(each.key)}"
  description                = each.value.desc
  location                   = var.region
  delete_contents_on_destroy = true
  labels                     = local.common_labels

  dynamic "default_encryption_configuration" {
    for_each = each.value.cmek ? [1] : []
    content {
      kms_key_name = google_kms_crypto_key.data_cmek.id
    }
  }

  depends_on = [
    google_project_service.enabled_apis["bigquery.googleapis.com"],
    google_kms_crypto_key_iam_member.bq_cmek_encrypter,
  ]
}

# -----------------------------------------------------------------------------
# Firestore Native Database (Pipeline Run State & Observability)
# -----------------------------------------------------------------------------
resource "google_firestore_database" "default" {
  project     = var.project_id
  name        = "(default)"
  location_id = var.region
  type        = "FIRESTORE_NATIVE"

  depends_on = [google_project_service.enabled_apis["firestore.googleapis.com"]]
}

# -----------------------------------------------------------------------------
# Artifact Registry (Docker Repository for Dataflow Flex Templates)
# -----------------------------------------------------------------------------
resource "google_artifact_registry_repository" "flex_templates" {
  location      = var.region
  repository_id = "fin-recon-images"
  description   = "Docker images for Apache Beam Dataflow Flex Templates"
  format        = "DOCKER"
  labels        = local.common_labels

  depends_on = [google_project_service.enabled_apis["artifactregistry.googleapis.com"]]
}
