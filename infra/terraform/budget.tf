# FinOps Guardrail: Billing Budget Alert at 20% (R$60 / ~$10), 50% (R$150 / ~$25), and 100% (R$300 / ~$50)
resource "google_billing_budget" "finops_guard" {
  billing_account = var.billing_account_id
  display_name    = "Fin Reconciliation Platform FinOps Guard (R$60/R$150/R$300)"

  budget_filter {
    projects               = ["projects/${var.project_number}"]
    credit_types_treatment = "INCLUDE_ALL_CREDITS"
  }

  amount {
    specified_amount {
      currency_code = var.budget_currency_code
      units         = tostring(var.budget_amount)
    }
  }

  threshold_rules {
    threshold_percent = 0.2 # $10
    spend_basis       = "CURRENT_SPEND"
  }

  threshold_rules {
    threshold_percent = 0.5 # $25
    spend_basis       = "CURRENT_SPEND"
  }

  threshold_rules {
    threshold_percent = 1.0 # $50
    spend_basis       = "CURRENT_SPEND"
  }

  depends_on = [
    google_project_service.enabled_apis["billingbudgets.googleapis.com"]
  ]
}
