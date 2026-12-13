# Cloud KMS (CMEK) for regulated data encryption (GCS Raw & BigQuery Silver/Gold)
resource "google_kms_key_ring" "fin_recon" {
  name     = "keyring-fin-recon"
  location = var.region

  depends_on = [
    google_project_service.enabled_apis["cloudkms.googleapis.com"]
  ]
}

resource "google_kms_crypto_key" "data_cmek" {
  name                       = "key-data-cmek"
  key_ring                   = google_kms_key_ring.fin_recon.id
  rotation_period            = "7776000s" # 90 days
  destroy_scheduled_duration = "86400s"   # 24h (dev environment cleanup)
  labels                     = local.common_labels
}

data "google_storage_project_service_account" "gcs_account" {
  project = var.project_id

  depends_on = [
    google_project_service.enabled_apis["storage.googleapis.com"]
  ]
}

# Allow Cloud Storage Service Agent to encrypt/decrypt using CMEK
resource "google_kms_crypto_key_iam_member" "gcs_cmek_encrypter" {
  crypto_key_id = google_kms_crypto_key.data_cmek.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${data.google_storage_project_service_account.gcs_account.email_address}"
}

# Allow BigQuery Encryption Service Agent to encrypt/decrypt using CMEK
resource "google_kms_crypto_key_iam_member" "bq_cmek_encrypter" {
  crypto_key_id = google_kms_crypto_key.data_cmek.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:bq-${var.project_number}@bigquery-encryption.iam.gserviceaccount.com"

  depends_on = [
    google_project_service.enabled_apis["bigquery.googleapis.com"]
  ]
}

# Secret Manager containers (NO secret values hardcoded in Git/Terraform)
resource "google_secret_manager_secret" "alert_webhook_url" {
  secret_id = "alert-webhook-url"
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [
    google_project_service.enabled_apis["secretmanager.googleapis.com"]
  ]
}

resource "google_secret_manager_secret" "databricks_token" {
  secret_id = "databricks-token"
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [
    google_project_service.enabled_apis["secretmanager.googleapis.com"]
  ]
}
