output "project_id" {
  value = var.project_id
}

output "region" {
  value = var.region
}

output "budget_name" {
  value = google_billing_budget.finops_guard.display_name
}

output "kms_key_id" {
  value = google_kms_crypto_key.data_cmek.id
}

output "buckets" {
  value = { for k, v in google_storage_bucket.platform_buckets : k => v.name }
}

output "bigquery_datasets" {
  value = { for k, v in google_bigquery_dataset.layers : k => v.dataset_id }
}

output "service_accounts" {
  value = { for k, v in google_service_account.platform_sas : k => v.email }
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.flex_templates.repository_id}"
}

output "secrets" {
  value = {
    alert_webhook_url = google_secret_manager_secret.alert_webhook_url.secret_id
    databricks_token  = google_secret_manager_secret.databricks_token.secret_id
  }
}

output "policy_tags" {
  value = {
    taxonomy               = google_data_catalog_taxonomy.lgpd_pci_taxonomy.id
    pii_document           = google_data_catalog_policy_tag.pii_document.name
    pci_card               = google_data_catalog_policy_tag.pci_card.name
    financial_bank_account = google_data_catalog_policy_tag.financial_bank_account.name
  }
}

output "orchestration" {
  value = {
    dataform_repository = google_dataform_repository.fin_recon.id
    workflow_id         = google_workflows_workflow.event_driven_reconciliation.id
    eventarc_trigger_id = google_eventarc_trigger.gcs_raw_finalized.id
  }
}
