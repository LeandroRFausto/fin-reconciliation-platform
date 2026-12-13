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

## 2. Resultados Reais Medidos (Laboratórios & Qualidade)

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

### Data Reliability, Governança & Segurança
- **Taxa de Conciliação Financeira:** `97.99%` (`SLO ≥ 97.0%`, `status: HEALTHY` no Dataplex Aspect `reconciliation-audit`).
- **Paridade Volumétrica & Contábil entre Camadas:** **100%** (`5.000.000 Gold + 75.000 Quarentena == 5.075.000 Bronze`; `ABS((gross - mdr) - settled_net) <= 0.01`).
- **Dataplex Auto Data Quality (`dq-gold-reconciliation`):** **Score `100.0 / 100`** nas 5 dimensões (`COMPLETENESS`, `VALIDITY`, `CONSISTENCY`, `INTEGRITY`, `ACCURACY`) em 250.473 linhas amostradas.
- **Testes Automatizados:** `44/44` verdes no `dbt build` (12 modelos, 1 snapshot SCD2, 31 testes), `7/7` assertions no Dataform, testes `pytest` (Gerador, Contratos, Beam `DirectRunner`, Cloud Run OIDC e Airflow DAGs).
- **Segurança:** **5 Service Accounts** segregadas com **0 chaves JSON estáticas** (`USER_MANAGED = 0`), **Cloud KMS CMEK** (90 dias) em `raw`/`silver`/`gold`, **Policy Tags LGPD/PCI**, mascaramento no BigQuery e Unity Catalog, **Secret Manager** + **Gitleaks** no CI.

---

## 3. Estrutura do Repositório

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

## 4. Como Reproduzir Localmente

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

## 5. Runbook & 4 RCAs Reais Documentados
- [`observability/slis_slos.md`](observability/slis_slos.md) — Metas formais de Freshness, Availability, Reconciliation Rate, DLQ e Layer Parity.
- [`observability/runbooks/RUNBOOK.md`](observability/runbooks/RUNBOOK.md) — Protocolo de triagem em 5 minutos e remediação.
- [`rca_01_schema_drift.md`](observability/runbooks/rca_01_schema_drift.md) — Schema drift bloqueado em < 4s pelo Eventarc + Cloud Workflows + OIDC Function + alerta Discord real.
- [`rca_02_spark_data_skew.md`](observability/runbooks/rca_02_spark_data_skew.md) — Mitigação de 60% *skew* e 200 *small files* no Dataproc Serverless.
- [`rca_03_bq_full_table_scan.md`](observability/runbooks/rca_03_bq_full_table_scan.md) — Eliminação de Full Table Scan (-90.8%) e recomputação BI (-99.998%) via `INFORMATION_SCHEMA`.
- [`rca_04_merge_duplicate_late_arrival.md`](observability/runbooks/rca_04_merge_duplicate_late_arrival.md) — Tratamento de duplicidade no `MERGE` + chegada tardia D-3 + prova de **backfill idempotente 2x (0 duplicatas)**.
