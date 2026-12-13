# -----------------------------------------------------------------------------
# Phase 6: Event-Driven Orchestration (Dataform Repo + Cloud Workflows + Eventarc)
#          & Cloud Logging / Cloud Monitoring Observability Alerts
# -----------------------------------------------------------------------------

# 1. Additional least-privilege IAM for Eventarc, Workflows, and Dataform REST API
resource "google_project_iam_member" "gcs_agent_pubsub_publisher" {
  project = var.project_id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:service-${var.project_number}@gs-project-accounts.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "eventarc_service_agent_role" {
  project = var.project_id
  role    = "roles/eventarc.serviceAgent"
  member  = "serviceAccount:service-${var.project_number}@gcp-sa-eventarc.iam.gserviceaccount.com"
}

resource "google_storage_bucket_iam_member" "eventarc_raw_bucket_reader" {
  bucket = google_storage_bucket.platform_buckets["raw"].name
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:service-${var.project_number}@gcp-sa-eventarc.iam.gserviceaccount.com"
}

resource "google_project_iam_member" "workflows_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_project_iam_member" "workflows_eventarc_receiver" {
  project = var.project_id
  role    = "roles/eventarc.eventReceiver"
  member  = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_bigquery_dataset_iam_member" "workflows_gold_viewer" {
  dataset_id = google_bigquery_dataset.layers["gold"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_bigquery_dataset_iam_member" "workflows_quarentena_viewer" {
  dataset_id = google_bigquery_dataset.layers["quarentena"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_service_account_iam_member" "workflows_act_as_dataform_runner" {
  service_account_id = google_service_account.platform_sas["dataform_runner"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.platform_sas["workflows_orchestrator"].email}"
}

resource "google_service_account_iam_member" "dataform_agent_token_creator" {
  service_account_id = google_service_account.platform_sas["dataform_runner"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${var.project_number}@gcp-sa-dataform.iam.gserviceaccount.com"
}

resource "google_service_account_iam_member" "dataform_agent_sa_user" {
  service_account_id = google_service_account.platform_sas["dataform_runner"].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:service-${var.project_number}@gcp-sa-dataform.iam.gserviceaccount.com"
}

# 2. GCP Dataform Repository (for OAuth2 REST API compilation & invocation by Cloud Workflows)
resource "google_dataform_repository" "fin_recon" {
  provider        = google-beta
  project         = var.project_id
  region          = var.region
  name            = "fin-recon-dataform"
  display_name    = "Fin Reconciliation Dataform ELT"
  service_account = google_service_account.platform_sas["dataform_runner"].email
  labels          = local.common_labels

  depends_on = [
    google_project_service.enabled_apis["dataform.googleapis.com"],
    google_service_account_iam_member.dataform_agent_token_creator,
    google_service_account_iam_member.dataform_agent_sa_user,
  ]
}

# 3. Cloud Workflows (Event-Driven Reconciliation)
resource "google_workflows_workflow" "event_driven_reconciliation" {
  name            = "event-driven-reconciliation"
  region          = var.region
  description     = "Eventarc-triggered financial contract validation, Dataform REST API ELT, KPI audit and Discord alerts"
  service_account = google_service_account.platform_sas["workflows_orchestrator"].email
  call_log_level  = "LOG_ERRORS_ONLY"
  labels          = local.common_labels
  source_contents = file("${path.module}/../../orchestration/cloud_workflows/event_driven_reconciliation.yaml")

  depends_on = [
    google_project_service.enabled_apis["workflows.googleapis.com"],
    google_project_service.enabled_apis["workflowexecutions.googleapis.com"],
    google_dataform_repository.fin_recon,
  ]
}

# 4. Eventarc Trigger (GCS Raw Object Finalized -> Cloud Workflows)
resource "google_eventarc_trigger" "gcs_raw_finalized" {
  name            = "trigger-gcs-raw-reconciliation"
  location        = var.region
  service_account = google_service_account.platform_sas["workflows_orchestrator"].email
  labels          = local.common_labels

  matching_criteria {
    attribute = "type"
    value     = "google.cloud.storage.object.v1.finalized"
  }

  matching_criteria {
    attribute = "bucket"
    value     = google_storage_bucket.platform_buckets["raw"].name
  }

  destination {
    workflow = google_workflows_workflow.event_driven_reconciliation.id
  }

  depends_on = [
    google_project_service.enabled_apis["eventarc.googleapis.com"],
    google_project_iam_member.gcs_agent_pubsub_publisher,
    google_project_iam_member.eventarc_service_agent_role,
    google_storage_bucket_iam_member.eventarc_raw_bucket_reader,
    google_project_iam_member.workflows_invoker,
    google_project_iam_member.workflows_eventarc_receiver,
    google_workflows_workflow.event_driven_reconciliation,
  ]
}

# -----------------------------------------------------------------------------
# 5. Observability: Log-Based Metrics & Cloud Monitoring Alert Policies
# -----------------------------------------------------------------------------
resource "google_logging_metric" "contract_validation_failures" {
  name        = "fin_recon_contract_validation_failures"
  description = "Counts FAILED_CONTRACT / schema drift events emitted by event-driven reconciliation"
  filter      = "resource.type=\"workflows.googleapis.com/Workflow\" AND jsonPayload.event=\"FAILED_CONTRACT\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.enabled_apis["logging.googleapis.com"]]
}

resource "google_logging_metric" "workflow_execution_errors" {
  name        = "fin_recon_workflow_execution_errors"
  description = "Counts ERROR severity logs in event-driven-reconciliation Cloud Workflow"
  filter      = "resource.type=\"workflows.googleapis.com/Workflow\" AND resource.labels.workflow_id=\"event-driven-reconciliation\" AND severity>=ERROR"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.enabled_apis["logging.googleapis.com"]]
}

resource "google_monitoring_alert_policy" "contract_failure_alert" {
  display_name = "Fin Recon — Data Contract / Schema Drift Failure"
  combiner     = "OR"
  enabled      = true

  documentation {
    mime_type = "text/markdown"
    content   = "A Data Contract gate failure (schema drift or invalid rate > 2%) was detected on gs://fin-recon-leandro-dev-raw. Consult `observability/runbooks/RUNBOOK.md` (RCA-01) and inspect `reconciliation_runs` in Firestore."
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
  }

  conditions {
    display_name = "Log match: FAILED_CONTRACT in event-driven-reconciliation"
    condition_matched_log {
      filter = "resource.type=\"workflows.googleapis.com/Workflow\" AND jsonPayload.event=\"FAILED_CONTRACT\""
    }
  }

  user_labels = local.common_labels
  depends_on  = [google_project_service.enabled_apis["monitoring.googleapis.com"]]
}

resource "google_monitoring_alert_policy" "workflow_error_alert" {
  display_name = "Fin Recon — Cloud Workflow Execution Error"
  combiner     = "OR"
  enabled      = true

  documentation {
    mime_type = "text/markdown"
    content   = "Cloud Workflow `event-driven-reconciliation` logged an ERROR. Check Workflow execution history, Dataform invocation logs, and `observability/runbooks/RUNBOOK.md`."
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
  }

  conditions {
    display_name = "Log match: ERROR severity in event-driven-reconciliation"
    condition_matched_log {
      filter = "resource.type=\"workflows.googleapis.com/Workflow\" AND resource.labels.workflow_id=\"event-driven-reconciliation\" AND severity>=ERROR"
    }
  }

  user_labels = local.common_labels
  depends_on  = [google_project_service.enabled_apis["monitoring.googleapis.com"]]
}
