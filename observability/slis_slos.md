# SLIs, SLOs & Error Budgets — Financial Reconciliation Platform

> Formal Data Reliability targets covering freshness, availability, financial accuracy, quarantine rate, and layer parity across GCP + Databricks.

## 1. Service Level Indicators (SLIs) & Objectives (SLOs)

| Domínio | SLI (Métrica Mensurável) | SLO (Alvo) | Error Budget (30d) | Fonte de Telemetria | Alerta / Ação |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Freshness** | Latência entre chegada do lote D+1 no GCS `raw` e disponibilidade em `gold.fct_transacoes_conciliadas` | **< 60 min** | 1 violação / mês | Firestore `reconciliation_runs` + Airflow `sla_miss_callback` | Discord Webhook (`⏱️ SLA BREACH`) + Pager/Runbook |
| **Pipeline Availability** | Percentual de execuções diárias/mensais concluídas com sucesso (`SUCCEEDED`) | **≥ 99.5%** | ~3.6h / mês | Cloud Workflows + Airflow + Cloud Monitoring (`fin_recon_workflow_execution_errors`) | Discord Webhook (`🚨 ALERTA CRÍTICO`) + Retry exponencial |
| **Financial Reconciliation Rate** | `COUNTIF(status IN ('CONCILIADO', 'CONCILIADO_LIQUIDACAO_TARDIA')) / COUNT(*)` na Gold | **≥ 97.0%** | Divergência ≤ 3.0% | BigQuery Gold + Dataplex Aspect `reconciliation-audit` | Discord Webhook (`⚠️ SLO WARNING` se divergência > 2%) |
| **Contract / DLQ Quality Rate** | `dlq_rows / (valid_rows + dlq_rows)` na ingestão e quarentena | **< 0.5%** *(gate crítico > 2.0%)* | Até 0.5% isolado em DLQ | Cloud Run OIDC Validator + Dataflow + `quarentena` + Log Metric `fin_recon_contract_validation_failures` | Gate automático bloqueia arquivo > 2% ou schema drift + Discord |
| **Layer Volume & Financial Parity** | `COUNT(Bronze) == COUNT(Gold) + COUNT(Quarentena)` e `SUM(Silver) == SUM(Gold)` | **100.0%** | **0%** *(Zero-Tolerance)* | Dataform `assert_layer_parity_bronze_silver` + dbt `assert_layer_volume_parity` | Falha imediata do pipeline (`ERROR`), bloqueando fechamento contábil |
| **Double-Entry Accounting Invariant** | `ABS((gross_amount - mdr_fee_amount) - settled_net_amount) <= 0.01` para `CONCILIADO` | **100.0%** | **0%** *(Zero-Tolerance)* | dbt `assert_double_entry_accounting` + Dataplex DQ (`ACCURACY: 100.0`) | Bloqueio do fechamento + auditoria imediata |

## 2. Estado Atual Medido (Baseline Dez/2026)

- **Reconciliation Rate:** `97.99%` (SLO ≥ `97.0%` → **`HEALTHY`**)
- **Divergence Amount:** `R$ 31.106,02` (`100.3k` divergências classificadas em `gold.fct_divergencias`)
- **Contract DLQ Rate (Ingestão):** `0.1967%` (`10.000 / 5.085.000`, dentro do SLO < `0.5%`)
- **Quarantine Dedup Rate (Webhooks Silver):** `1.4778%` (`75.000` webhooks duplicados isolados sem contaminar a Gold)
- **Dataplex Auto Data Quality Score:** `100.0 / 100` nas 5 dimensões (`COMPLETENESS`, `VALIDITY`, `CONSISTENCY`, `INTEGRITY`, `ACCURACY`)
- **Layer Volume Parity:** `100.0%` (`5.000.000 Gold + 75.000 Quarentena == 5.075.000 Bronze`)
