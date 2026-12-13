# -----------------------------------------------------------------------------
# BigQuery Column-Level Security: Data Catalog Policy Tags & Dynamic Data Masking
# -----------------------------------------------------------------------------
resource "google_data_catalog_taxonomy" "lgpd_pci_taxonomy" {
  provider               = google-beta
  project                = var.project_id
  region                 = var.region
  display_name           = "Fin Reconciliation LGPD PCI Governance"
  description            = "Taxonomy for column-level access control and Dynamic Data Masking (LGPD/PCI)"
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]

  depends_on = [
    google_project_service.enabled_apis["datacatalog.googleapis.com"],
    google_project_service.enabled_apis["bigquerydatapolicy.googleapis.com"],
  ]
}

resource "google_data_catalog_policy_tag" "pii_document" {
  provider     = google-beta
  taxonomy     = google_data_catalog_taxonomy.lgpd_pci_taxonomy.id
  display_name = "LGPD_PII_Document"
  description  = "Customer CPF/CNPJ document hash protected by SHA256 dynamic masking"
}

resource "google_data_catalog_policy_tag" "pci_card" {
  provider     = google-beta
  taxonomy     = google_data_catalog_taxonomy.lgpd_pci_taxonomy.id
  display_name = "PCI_Card_PAN"
  description  = "Masked card PAN protected by default masking for non-privileged readers"
}

resource "google_data_catalog_policy_tag" "financial_bank_account" {
  provider     = google-beta
  taxonomy     = google_data_catalog_taxonomy.lgpd_pci_taxonomy.id
  display_name = "LGPD_Financial_Bank_Account"
  description  = "Merchant settlement bank account protected by SHA256 dynamic masking"
}

variable "enable_org_data_policies" {
  description = "Enable BigQuery DataPolicy dynamic masking resources (requires project inside a GCP Organization)"
  type        = bool
  default     = false
}

resource "google_bigquery_datapolicy_data_policy" "mask_pii_document" {
  count            = var.enable_org_data_policies ? 1 : 0
  provider         = google-beta
  project          = var.project_id
  location         = var.region
  data_policy_id   = "mask_lgpd_pii_document"
  policy_tag       = google_data_catalog_policy_tag.pii_document.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

resource "google_bigquery_datapolicy_data_policy" "mask_pci_card" {
  count            = var.enable_org_data_policies ? 1 : 0
  provider         = google-beta
  project          = var.project_id
  location         = var.region
  data_policy_id   = "mask_pci_card_pan"
  policy_tag       = google_data_catalog_policy_tag.pci_card.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "DEFAULT_MASKING_VALUE"
  }
}

resource "google_bigquery_datapolicy_data_policy" "mask_bank_account" {
  count            = var.enable_org_data_policies ? 1 : 0
  provider         = google-beta
  project          = var.project_id
  location         = var.region
  data_policy_id   = "mask_lgpd_bank_account"
  policy_tag       = google_data_catalog_policy_tag.financial_bank_account.name
  data_policy_type = "DATA_MASKING_POLICY"

  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

# Grant maskedReader role on the data policies when running under a GCP Organization
resource "google_bigquery_datapolicy_data_policy_iam_member" "workflows_masked_doc" {
  count          = var.enable_org_data_policies ? 1 : 0
  provider       = google-beta
  project        = var.project_id
  location       = var.region
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_pii_document[0].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "workflows_masked_card" {
  count          = var.enable_org_data_policies ? 1 : 0
  provider       = google-beta
  project        = var.project_id
  location       = var.region
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_pci_card[0].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "workflows_masked_bank" {
  count          = var.enable_org_data_policies ? 1 : 0
  provider       = google-beta
  project        = var.project_id
  location       = var.region
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_bank_account[0].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

# Allow owner / dbt runner user fine-grained read access so dbt tests & audits succeed
resource "google_data_catalog_taxonomy_iam_member" "owner_fine_grained_reader" {
  provider = google-beta
  project  = var.project_id
  region   = var.region
  taxonomy = google_data_catalog_taxonomy.lgpd_pci_taxonomy.id
  role     = "roles/datacatalog.categoryFineGrainedReader"
  member   = "user:llfausto397@gmail.com"
}
