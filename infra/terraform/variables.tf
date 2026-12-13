variable "project_id" {
  description = "GCP Project ID (isolated project for FinOps control)"
  type        = string
  default     = "fin-recon-leandro-dev"
}

variable "project_number" {
  description = "GCP Project Number (used for Budget filter and Google-managed Service Agents)"
  type        = string
  default     = "491590999521"
}

variable "billing_account_id" {
  description = "GCP Billing Account ID linked to the Free Trial (provide via terraform.tfvars, gitignored)"
  type        = string
}

variable "region" {
  description = "Primary GCP region (us-central1 recommended for lowest cost & full service coverage)"
  type        = string
  default     = "us-central1"
}

variable "environment" {
  description = "Environment label"
  type        = string
  default     = "dev"
}

variable "budget_currency_code" {
  description = "Billing account currency code (BRL for this Free Trial account)"
  type        = string
  default     = "BRL"
}

variable "budget_amount" {
  description = "Monthly budget cap in billing account currency (R$ 300 ~= $50 USD; alerts at 20%=R$60, 50%=R$150, 100%=R$300)"
  type        = number
  default     = 300
}

locals {
  common_labels = {
    project    = "fin-reconciliation"
    env        = var.environment
    managed_by = "terraform"
    datacloud  = "antigravity"
  }
}
