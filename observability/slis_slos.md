# SLIs, SLOs & Error Budgets — Financial Reconciliation Platform

> Formal Data Reliability targets covering freshness, availability, financial accuracy, quarantine rate, and layer parity across GCP + Databricks.

## 1. Service Level Indicators (SLIs) & Objectives (SLOs)

| Domínio | SLI (Métrica Mensurável) | SLO (Alvo) | Error Budget (30d) | Fonte de Telemetria | Alerta / Ação |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **Freshness** | Latência entre chegada do lote D+1 no GCS `raw` e disponibilidade em `gold.fct_transacoes_conciliadas` | **< 60 min** | 1 violação / mês | Firestore `reconciliation_runs` + Airflow `sla_miss_callback` | Discord Webhook (`⏱️ SLA BREACH`) + Pager/Runbook |
| **Pipeline Availability** | Percentual de execuções diárias/mensais concluídas com sucesso (`SUCCEEDED`) | **≥ 99.5%** | ~3.6h / mês | Cloud Workflows + Airflow + Cloud Monitoring (`fin_recon_workflow_execution_errors`) | Discord Webhook (`🚨 ALERTA CRÍTICO`) + Retry exponencial |
| **Financial Reconciliation Rate (Volume & R\$)** | `COUNTIF(conciliadas) / COUNT(*)` **e** `SUM(gross conciliado) / SUM(gross total)` na Gold *(sob skew de 60% em mega-merchant, medir em R\$ evita que 0,5% de transações travem parcela desproporcional do caixa)* | **≥ 97.0%** *(lab sintético)* / **≥ 99.5%–99.9%** *(produção bancária)* | Exceções ≤ 3.0% (lab) / ≤ 0.5% (prod) | BigQuery Gold + Dataplex Aspect `reconciliation-audit` | Discord Webhook (`⚠️ SLO WARNING` se divergência > 2%) |
| **Ingestion Acceptance / Effective Invalid Rate** | `(ingestion_dlq_rows + quarantine_invalid_rows) / total_raw_events` *(separa `DUPLICATE_WEBHOOK` idempotente de registros inválidos reais; acoplado ao veredito `HEALTHY` no Dataplex)* | **< 0.5%** *(gate crítico > 2.0%)* | Até 0.5% isolado em DLQ/Quarentena | Firestore (`reconciliation_runs`) + BigQuery `quarentena` + Cloud Run OIDC + Dataflow | Bloqueio automático > 2% ou *schema drift* + status `WARNING`/`BREACH_SLO` no Dataplex |
| **Layer Volume & Financial Parity** | `COUNT(Bronze) == COUNT(Gold) + COUNT(Quarentena)` e `SUM(Silver) == SUM(Gold)` | **100.0%** | **0%** *(Zero-Tolerance)* | Dataform `assert_layer_parity_bronze_silver` + dbt `assert_layer_volume_parity` | Falha imediata do pipeline (`ERROR`), bloqueando fechamento contábil |
| **Global & Line-Level Accounting Balance** | Linha a linha (`ABS((gross - mdr) - settled) <= 0.01` em conciliadas) **+** balanço global nos 5 status (`Expected Net == Settled Net + Chargeback Estornado + Divergência com sinal`) | **100.0%** | **0%** *(Zero-Tolerance)* | dbt `assert_double_entry_accounting` + `assert_global_accounting_balance` + Dataplex DQ (`ACCURACY: 100.0`) | Bloqueio imediato do fechamento contra qualquer bug de `NULL` ou truncamento |

## 2. Estado Atual Medido (Baseline Dez/2026)

- **Ingestion Acceptance Rate (Pré-Bronze):** `99.80%` (`5.075.000 / 5.085.000`) | **Contract DLQ Rate:** `0.1967%` (`10.000 / 5.085.000`, dentro do SLO `< 0.5%`)
- **Gold Reconciliation Rate:** `97.99%` (`4.899.705 / 5.000.000`; SLO de laboratório `≥ 97.0%` calibrado para ~2% de anomalias sintéticas; produção real: `≥ 99.5%–99.9%`) → **`HEALTHY`** *(ambos os SLOs verdes)*
- **Exposição / Divergência Líquida Total:** **`R$ 43.370.542,02`** = `R$ 31.106,02` (`DIVERGENCIA_VALOR` — centavos MDR em 40.120 tx) + **`R$ 43.339.436,00`** (`ORFAO_GATEWAY` — 35.111 vendas aprovadas sem liquidação bancária)
- **Chargebacks Pré-Liquidação (`CHARGEBACK_SEM_LIQUIDACAO`):** `25.064` tx (`R$ 31.567.271,14` brutos / `R$ 30.885.806,65` líquidos estornados antes do repasse bancário → `R$ 0,00` de divergência de repasse)
- **Quarantine Dedup Rate (Webhooks Silver):** `1.4778%` (`75.000` webhooks duplicados isolados em `quarentena.quarentena_transacoes_invalidas` sem contaminar a Gold)
- **Dataplex Auto Data Quality Score:** `100.0 / 100` nas 5 dimensões (`COMPLETENESS`, `VALIDITY`, `CONSISTENCY`, `INTEGRITY`, `ACCURACY`)
- **Layer Volume Parity:** `100.0%` (`5.000.000 Gold + 75.000 Quarentena == 5.075.000 Bronze`)
