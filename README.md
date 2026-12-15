# Plataforma de Conciliação Financeira & Pagamentos (GCP + Databricks)

> Arquitetura **end-to-end** de Engenharia de Dados simulando um ambiente regulado de pagamentos e conciliação bancária (**5.000.000 de transações** cross-month, 5 modalidades, 60% de *data skew* em marketplace, chegadas tardias D+1..D+3, SCD Type 2 de taxas MDR, partidas dobradas, governança Dual-Catalog e FinOps estrito).
>
> **Desenvolvimento assistido por agentes (AI-Native Data Engineering):** esta plataforma foi arquitetada, implementada e validada diretamente em ambientes reais (GCP + Databricks) com apoio de agentes no **Google Antigravity**, utilizando os plugins oficiais **Google Cloud Data Agent Kit (DAK)** e **Databricks** — combinando aceleração agêntica com revisão técnica, testes automatizados e domínio ponta a ponta da arquitetura.

[![CI — Quality, Security, Contracts, Warehouse & IaC](.github/workflows/ci.yml)](.github/workflows/ci.yml)

---

## 1. Visão Arquitetural End-to-End

```mermaid
flowchart LR
  subgraph C1["1. Origem & Contratos"]
    direction TB
    GEN["Gerador 5M Tx<br/>(60% Skew, 5 Produtos,<br/>Virada Nov→Dez)"]
    YAML["Data Contracts YAML<br/>(gateway / bank / erp)"]
  end

  subgraph C2["2. Ingestão & Quarentena"]
    direction TB
    RAW["GCS Raw (CMEK)"]
    CF["Cloud Run OIDC<br/>(validate-gcs-contract)"]
    DFB["Dataflow Flex Batch"]
    DFS["Pub/Sub + Dataflow Stream"]
    DLQ["GCS DLQ & Pub/Sub DLQ"]
  end

  subgraph C3["3. Processamento Distribuído"]
    direction TB
    DP["Dataproc Serverless<br/>(Spark Skew & Small Files Lab)"]
    DBX["Databricks Free Edition<br/>(Lakeflow SDP + DABs)"]
  end

  subgraph C4["4. Warehouse & Modelagem"]
    direction TB
    BRZ["BigQuery Bronze<br/>(6 tabelas)"]
    DFM["Dataform SQLX<br/>(Silver D-3 MERGE + Quarentena)"]
    DBT["dbt-bigquery<br/>(int_ + SCD2 + Gold Star Schema)"]
    FIN["BQ FinOps Views<br/>(INFORMATION_SCHEMA)"]
    BRZ --> DFM --> DBT --> FIN
  end

  subgraph C5["5. Governança & Segurança"]
    direction TB
    KMS["5 SAs (0 JSON Keys)<br/>+ Cloud KMS CMEK (90d)"]
    PT["Policy Tags LGPD/PCI<br/>+ Views Mascaradas"]
    DPX["Dataplex Universal Catalog<br/>(Glossary + Aspects + Auto DQ)"]
    UC["Unity Catalog<br/>(Masking PII/PCI + Volumes)"]
  end

  subgraph C6["6. Orquestração, Consumo & SRE"]
    direction TB
    WF["Eventarc + Cloud Workflows<br/>(OIDC + Dataform API + Discord)"]
    AF["Airflow Local (Docker)<br/>(E2E Multicloud + Backfill 2x)"]
    APP["Databricks Streamlit App<br/>(Análise de Divergências)"]
    OBS["Firestore + Cloud Monitoring<br/>+ Secret Manager + 4 RCAs"]
  end

  C1 --> C2 --> C3 --> C4 --> C5 --> C6
```

Documentação arquitetural completa (ADRs, matriz IAM Privilégio Mínimo e Dual-Catalog): **[`docs/architecture.md`](docs/architecture.md)**.

---

## 2. Stack Tecnológica & Features Aplicadas (GCP, Databricks & Engenharia)

### Google Cloud Platform (GCP)
| Serviço GCP | Features & Recursos Aplicados no Projeto |
| :--- | :--- |
| **BigQuery** | Particionamento por data (`transaction_date`), clusterização multi-coluna, `MERGE` incremental com janela D-3, **CMEK**, **Data Catalog Policy Tags (LGPD/PCI)**, views mascaradas e auditoria FinOps via `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`. |
| **Dataform** | Repositório gerenciado GCP (`fin-recon-dataform`), SQLX declarativo (`${ref()}`), cargas incrementais, tabela de Quarentena, **7 assertions nativas** e disparo remoto via **REST API (`compilationResults` + `workflowInvocations` + polling OAuth2)**. |
| **Dataflow (Apache Beam 2.78)** | **Single-Image Flex Templates** (Batch & Streaming), validação de contratos YAML em runtime, `FixedWindows(60s)` com deduplicação por `event_id`, `FILE_LOADS` para BigQuery, Streaming Engine + `drain` controlado e roteamento para DLQ. |
| **Dataproc Serverless** | Batches PySpark efêmeros (zero cluster ocioso), AQE + `skewJoin`, `BroadcastHashJoin`, Salting 16× em 2 estágios, Predicate Pushdown, prevenção de *small files* (`coalesce` + `maxRecordsPerFile`) e Private Google Access. |
| **Dataplex Universal Catalog** | **Business Glossary** como código (6 termos), **2 Custom Aspect Types** (`data-governance` e `reconciliation-audit` atualizado via REST PATCH), **Auto Data Quality (`100.0/100`) & Data Profile Scans on-demand**, contexto **Agent-Ready (MCP)** e teste controlado de Data Lineage. |
| **Cloud Workflows & Eventarc** | Trigger `google.cloud.storage.object.v1.finalized` no GCS `raw`, invocação autenticada via **OIDC**, integração OAuth2 com Dataform REST API, *polling* com timeout, `switch`/`raise` explícitos e alerta via Webhook. |
| **Cloud Run Functions (2nd Gen)** | Validador HTTP *serverless* protegido por **OIDC** (`--no-allow-unauthenticated`, bloqueando anônimos com HTTP 403) auditando Parquets no GCS contra contratos YAML. |
| **Cloud Storage (GCS) & Pub/Sub** | 4 buckets (`raw` CMEK, `staging`, `dlq`, `artifacts`) com **UBLA**, bloqueio de acesso público (`enforced`) e Lifecycle (30d Nearline → 90d delete); tópico + assinatura Pub/Sub com **Dead-Letter Topic** nativo. |
| **IAM, KMS, Secret Manager & Observability** | **5 Service Accounts** segregadas (**0 chaves JSON**), **Cloud KMS CMEK** (rotação 90d), **Secret Manager** (`alert-webhook-url`), **Firestore Native** (`reconciliation_runs`), **Cloud Logging** (Log-Based Metrics), **Cloud Monitoring** (Alert Policies), **Artifact Registry**, **Cloud Build** e **Billing Budget Alert**. |

### Databricks (Free Edition)
| Componente Databricks | Features & Recursos Aplicados no Projeto |
| :--- | :--- |
| **Unity Catalog** | Catálogo `conciliacao_catalog` (`bronze`, `silver`, `gold`), **Managed Volumes** (`landing_raw`), SQL UDFs de **Column Masking** (`mask_pii_doc`, `mask_card_pan`), view mascarada e privilégios mínimos para o Service Principal do App. |
| **Lakeflow Spark Declarative Pipelines (SDP)** | Materialized Views declarativas em PySpark nativo (**0 Python UDF**), **Expectations** (`@dp.expect_all_or_drop` e `@dp.expect` para partida dobrada) e Liquid Clustering (`cluster_by`). |
| **Databricks Asset Bundles (DABs) & Lakeflow Jobs** | Infraestrutura completa como código (`databricks.yml` + `resources/*.yml`), `bundle validate --strict` (0 avisos) e orquestração via Lakeflow Job. |
| **Databricks Apps & Serverless SQL** | Aplicação interativa **Streamlit** conectada ao **Serverless SQL Warehouse** (`valueFrom: sql-warehouse`) para filtrar divergências por produto/merchant/status e exportar relatórios mascarados. |

### Engenharia de Dados, Qualidade, Orquestração & CI/CD
| Ferramenta | Papel no Projeto |
| :--- | :--- |
| **dbt-bigquery** | Camada `intermediate` (dedup PF/PJ, `LAG()` MDR), **Snapshot SCD Type 2** (`dim_taxas_mdr_snapshot`), Star Schema Gold, arrasto diário (MTD) + virada mensal, 32 testes (partida dobrada, balanço contábil global linha a linha + paridade entre camadas) e `dbt docs`. |
| **Apache Airflow (Docker Local)** | DAG multicloud (`fin_reconciliation_e2e_closing`) com fan-out paralelo, flag de virada mensal, retries exponenciais, SLA 60 min, callbacks Discord, testes `pytest` e **drill de backfill idempotente 2×** (custo cloud \$0). |
| **Terraform, Polars/Pydantic & GitHub Actions** | 100% IaC (`terraform validate`), Data Contracts YAML vetorizados, **Gitleaks** (secret scan), `ruff`, `sqlfluff`, `pytest` (14 testes) e `uv` (Python 3.12). |

---

## 3. Evidência Real da Conciliação & Resultados dos Laboratórios

### Resultado Real da Conciliação 3-Way (`gold.fct_transacoes_conciliadas` — BigQuery)
Saída real consultada diretamente no BigQuery após o processamento completo de **5.085.000** eventos de entrada (`10.000` isolados na DLQ pré-Bronze por quebra de contrato + `75.000` webhooks duplicados isolados em `quarentena.quarentena_transacoes_invalidas` + **`5.000.000` transações únicas processadas e classificadas na Gold: `4.899.705` conciliadas + `100.295` exceções isoladas**):

| `status_conciliacao` | Transações | % | Valor Bruto (R\$) | Líquido Esperado (R\$) | Líquido Liquidado (R\$) | Exposição / Divergência Abs. (`SUM(ABS)`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `CONCILIADO` | `4.311.214` | `86,22%` | `R$ 5.420.826.672,03` | `R$ 5.303.832.878,81` | `R$ 5.303.832.878,81` | `R$ 0,00` |
| `CONCILIADO_LIQUIDACAO_TARDIA` *(D+1..D+3)* | `588.491` | `11,77%` | `R$ 740.769.003,84` | `R$ 724.778.650,57` | `R$ 724.778.650,57` | `R$ 0,00` |
| `DIVERGENCIA_VALOR` *(centavos MDR)* | `40.120` | `0,80%` | `R$ 50.387.470,32` | `R$ 49.300.061,64` | `R$ 49.268.955,62` | `R$ 31.106,02` |
| `ORFAO_GATEWAY` *(sem crédito bancário)* | `35.111` | `0,70%` | `R$ 44.300.888,04` | `R$ 43.339.436,00` | `R$ 0,00` | `R$ 43.339.436,00` |
| `CHARGEBACK_SEM_LIQUIDACAO` *(estorno pré-liquidação)* | `25.064` | `0,50%` | `R$ 31.567.271,14` | `R$ 30.885.806,65` *(estornado)* | `R$ 0,00` | `R$ 0,00` *(estorno)* |
| **TOTAL GOLD (`0` duplicatas)** | **`5.000.000`** | **`100,00%`** | **`R$ 6.287.851.305,37`** | **`R$ 6.152.136.833,67`** | **`R$ 6.077.880.485,00`** | **`R$ 43.370.542,02`** |

- **KPIs Acoplados de Saúde (sem mascarar perdas na DLQ):**
  - **Cobertura de Ingestão (Pré-Bronze):** **`99,80%`** aceitos (`5.075.000 / 5.085.000`) | **Taxa de DLQ Contratual:** **`0,1967%`** (`10.000` registros, SLO `< 0,5%`).
  - **Taxa de Conciliação na Gold:** **`97,99%`** (`4.899.705 / 5.000.000`), com **`R\$ 43.370.542,02`** em exposição/divergência *(base líquida, `SUM(ABS)`)* (`R\$ 31.106,02` de centavos MDR + `R\$ 43.339.436,00` de órfãos sem crédito bancário) e **`R\$ 30.885.806,65` líquidos (`R\$ 31.567.271,14` brutos)** em chargebacks estornados antes da liquidação.
  - **Nota de Calibração de SLO & Faixas de Alerta:** o alvo `≥ 97,0%` no Dataplex Aspect (`reconciliation-audit`, exigindo **simultaneamente** conciliação `≥ 97%` **e** DLQ pré-Bronze + inválidos reais na Quarentena `< 0,5%` para `HEALTHY`) é calibrado para os ~2% de anomalias injetadas propositalmente no gerador sintético; em produção bancária/adquirente real, o SLO típico de conciliação automática (por volume e por R\$) é **`≥ 99,5%–99,9%`**. No Cloud Workflows, mantivemos uma faixa de **alerta preventivo no Discord acima de `2,0%` de exceções** (`divergence_rate_pct: 2,01%` → `WARNING_DIVERGENCE`), avisando o time operacional antes de atingir a quebra do SLO (`< 97,0%`).
- **Provas de Integridade & Confiabilidade:** `dbt build` **`PASS=45 WARN=0 ERROR=0`** (partida dobrada linha a linha + **balanço contábil global linha a linha nos 5 status** `Expected Net == Settled + Chargeback + Divergence` + paridade entre camadas `100%`), Dataform **`7/7` assertions**, Dataplex Auto Data Quality **`100.0 / 100`** (`7/7` regras aprovadas em 5 dimensões sobre `250.431` linhas amostradas, incluindo `global-5-status-accounting-balance`), Cloud Workflows **`9f9f1463` `SUCCEEDED`** (Dataform REST API, `divergence_brl: 43370542.02`, `dlq_rate_pct: 0.1967`) + **`01cde874` `FAILED_CONTRACT`** (< 4s bloqueando *schema drift* com alerta Discord real) e **backfill idempotente 2×** mantendo exatamente `5.000.000` linhas e `0` duplicatas.

### Evidências Visuais em Nuvem (Databricks & GCP)

**1. Databricks App (Streamlit + Unity Catalog + Lakeflow SDP — 1,25M transações / mascaramento LGPD/PCI):**
![Databricks App — Auditoria de Divergências Financeiras](docs/assets/databricks_app.png)

**2. Dataplex Auto Data Quality (`dq-gold-reconciliation` — Overall Score `100%`, `7/7` regras aprovadas em `250.431` linhas, incluindo `global-5-status-accounting-balance`):**
![Dataplex Auto Data Quality — Score 100%](docs/assets/dataplex_governance.png)

**3. Cloud Workflows Event-Driven (`event-driven-reconciliation`, execução `9f9f1463` — `dlq_rate_pct: 0.1967`, `divergence_brl: 43370542.02`):**
> *Nota:* `status: WARNING_DIVERGENCE` é um alerta operacional preventivo no Discord para atuação nas exceções (`2,01% > 2,0%`), mesmo com o pipeline `HEALTHY` face aos SLOs sintéticos do Dataplex (`conciliação ≥ 97,0%` e `DLQ + inválidos < 0,5%`).
![Cloud Workflows — Execução Event-Driven e Saída de KPIs](docs/assets/workflows_discord.png)

### Spark Tuning Lab — Data Skew (60%) & Small Files ([`docs/lab_spark_skew.md`](docs/lab_spark_skew.md))
| Métrica (Dataproc Serverless — 5.075.000 transações) | Baseline | Optimized (AQE + Broadcast + Salting 16x + `coalesce`) | Ganho Real |
| :--- | :---: | :---: | :---: |
| **Tempo de Execução Spark** | `94.03 s` | `72.62 s` | **-22.8%** |
| **Consumo DCU (`milliDcuSeconds`)** | `1.256.100` | `995.400` | **-20.8%** |
| **Shuffle Storage (`GB-s`)** | `127.200` | `100.800` | **-20.8%** |
| **Arquivos Parquet Gerados (*Small Files*)** | `200` | `9` | **-95.5%** |
| **Estratégia de Join (Plano Físico)** | `2× SortMergeJoin` + `4× Sort` | `2× BroadcastHashJoin` (`0 Sort`, `0 Python UDF`) | Eliminação de ordenação |

### BigQuery FinOps Lab ([`docs/lab_bq_finops.md`](docs/lab_bq_finops.md))
| Experimento (Sem Cache — 5.000.000 transações) | Antes | Depois | Redução Real |
| :--- | :---: | :---: | :---: |
| **Exp 1 (`SELECT *` + `FORMAT_DATE` vs. Partition Pruning + Clustering)** | `95.451 MiB` / `271 slot-ms` | `8.753 MiB` / `50 slot-ms` | **-90.8% bytes** / **-81.5% slots** |
| **Exp 2 (3-Way Join BI vs. Mart Materializado `fct_fechamento_mensal_saldos`)** | `502.133 MiB` / `23.086 slot-ms` | `0.010 MiB` / `38 slot-ms` | **-99.998% bytes** / **-99.84% slots** |

### Segurança & Governança Validada
- **IAM & Criptografia:** **5 Service Accounts** segregadas com **0 chaves JSON estáticas** (`USER_MANAGED = 0`), **Cloud KMS CMEK** (rotação 90d) em `raw`/`silver`/`gold`, 4 buckets com `UBLA=True` + bloqueio público forçado, **Secret Manager** + **Gitleaks** (`0 leaks`).
- **LGPD/PCI:** **Policy Tags** aplicadas no BigQuery (`LGPD_PII_Document`, `PCI_Card_PAN`, `LGPD_Financial_Bank_Account`) + mascaramento dinâmico no BigQuery (`vw_transacoes_conciliadas_masked`) e no **Unity Catalog** (`vw_reconciliation_masked`).

---

## 4. Estrutura do Repositório

| Diretório | Responsabilidade |
| :--- | :--- |
| [`infra/terraform/`](infra/terraform/) | IaC completo: 5 SAs Least Privilege, CMEK KMS, Secret Manager, 4 Buckets GCS, Pub/Sub + DLQ, 5 Datasets BQ, Policy Tags, Dataform Repo, Cloud Workflows, Eventarc, Log Metrics, Alert Policies e Budget Alert (BRL) |
| [`contracts/`](contracts/) | Data Contracts declarativos YAML (`gateway_events`, `bank_settlement`, `erp_orders`) + engine vetorizada Polars/Pydantic |
| [`data_generator/`](data_generator/) | Gerador vetorizado de 5M transações (cross-month Nov→Dez, 60% skew, 5 modalidades, anomalias controladas) |
| [`ingestion/`](ingestion/) | Apache Beam `2.78.0` Single-Image Flex Templates (Batch & Streaming + Pub/Sub DLQ + Firestore) e Cloud Run Function OIDC |
| [`processing/`](processing/) | Databricks Asset Bundle (Unity Catalog, Lakeflow SDP, Job, Streamlit App) + Dataproc Serverless Spark Skew Lab |
| [`warehouse/`](warehouse/) | **Dataform** (Bronze → Silver D-3 MERGE + Quarentena + 7 Assertions) e **dbt-bigquery** (`int_`, SCD2 MDR, Gold Star Schema, Arrasto Diário/Virada Mensal, FinOps Views) |
| [`governance/dataplex/`](governance/dataplex/) | Business Glossary (6 termos), 2 Custom Aspect Types (`data-governance`, `reconciliation-audit`), `update_audit_aspect.py` e Scans On-Demand |
| [`orchestration/`](orchestration/) | Cloud Workflows + Eventarc (event-driven + Dataform REST API + Discord) e Airflow Local (Docker Compose + E2E DAG + Backfill Idempotente) |
| [`observability/`](observability/) | SLIs/SLOs, Cloud Monitoring, [`RUNBOOK.md`](observability/runbooks/RUNBOOK.md) e **4 RCAs simulados na prática** (`rca_01` a `rca_04`) |
| [`docs/`](docs/) | [`architecture.md`](docs/architecture.md), [`implementation_plan.md`](docs/implementation_plan.md), [`lab_spark_skew.md`](docs/lab_spark_skew.md), [`lab_bq_finops.md`](docs/lab_bq_finops.md) |

---

## 5. Como Reproduzir Localmente

```bash
# 1. Preparar ambiente Python 3.12 (uv)
make setup

# 2. Lint (Ruff + SQLFluff) e suíte completa de testes unitários
make lint
make test

# 3. Gerar dataset sintético (5M transações) e validar Data Contracts
make gen-data
make validate-contracts

# 4. Provisionar infraestrutura GCP (Terraform)
# Antes: copie infra/terraform/terraform.tfvars.example -> infra/terraform/terraform.tfvars e preencha billing_account_id
make tf-init && make tf-validate && make tf-apply

# 5. Executar Dataform (Silver + Quarentena) e dbt (Gold Star Schema + SCD2 + Testes)
make dataform-compile
make dbt-build

# 6. Atualizar auditoria viva no Dataplex e rodar drill de backfill idempotente 2x
make dataplex-audit
make backfill-drill

# 7. Subir Apache Airflow local (custo cloud $0.00)
make airflow-up
```

---

## 6. Runbook & 4 RCAs Reais Documentados
- [`observability/slis_slos.md`](observability/slis_slos.md) — Metas formais de Freshness, Availability, Reconciliation Rate, DLQ e Layer Parity.
- [`observability/runbooks/RUNBOOK.md`](observability/runbooks/RUNBOOK.md) — Protocolo de triagem em 5 minutos e remediação.
- [`rca_01_schema_drift.md`](observability/runbooks/rca_01_schema_drift.md) — Schema drift bloqueado em < 4s pelo Eventarc + Cloud Workflows + OIDC Function + alerta Discord real.
- [`rca_02_spark_data_skew.md`](observability/runbooks/rca_02_spark_data_skew.md) — Mitigação de 60% *skew* e 200 *small files* no Dataproc Serverless.
- [`rca_03_bq_full_table_scan.md`](observability/runbooks/rca_03_bq_full_table_scan.md) — Eliminação de Full Table Scan (-90.8%) e recomputação BI (-99.998%) via `INFORMATION_SCHEMA`.
- [`rca_04_merge_duplicate_late_arrival.md`](observability/runbooks/rca_04_merge_duplicate_late_arrival.md) — Tratamento de duplicidade no `MERGE` + chegada tardia D-3 + prova de **backfill idempotente 2x (0 duplicatas)**.
