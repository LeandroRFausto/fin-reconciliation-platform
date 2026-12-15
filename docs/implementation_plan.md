# Plano de Execução — Plataforma de Conciliação Financeira & Pagamentos (GCP + Databricks)

> **Nota de Evolução Arquitetural (Pós-Fase 6 — ADR-001):** Este documento preserva o plano inicial de construção por fases. Na refatoração arquitetural final (ver [`docs/architecture.md`](architecture.md#adr-001--unificação-do-elt-no-bigquery-em-dbt-bigquery-sem-sobreposição-com-dataform)), a camada ELT no BigQuery foi **100% unificada em `dbt-bigquery`** (74 nós: 16 modelos Bronze → Silver/Quarentena → Gold + 1 snapshot SCD2 + 57 testes), eliminando a sobreposição operacional com Dataform e substituindo `sa-dataform-runner` por `sa-dbt-runner`.

## Objetivo do Projeto

Projetar e construir uma plataforma de dados de nível Sênior voltada para **conciliação financeira e contábil de pagamentos em alta volumetria (5M a 10M de transações, ~400 MB em Parquet)**, exercitando na prática os plugins **Data Agent Kit (GCP)** e **Databricks** no Antigravity e cobrindo 100% dos pilares técnicos, regulatórios e operacionais esperados de um(a) **Engenheiro(a) de Dados Sênior em GCP**:

- **Contratos de dados (*Data Contracts* YAML)** e geração sintética multi-produto (`PIX`, `CREDITO_AVISTA`, `CREDITO_PARCELADO`, `DEBITO`, `BOLETO`) com anomalias financeiras, *late-arriving data*, duplicidade PF/PJ e *data skew* proposital;
- **Segurança & Privilégio Mínimo (ambiente regulado):** Service Accounts segregadas por função com permissões no nível de recurso, **zero chaves JSON estáticas** (OIDC/OAuth2 + impersonation), **Cloud KMS (CMEK)** em GCS/BigQuery, **Secret Manager**, **Policy Tags / Dynamic Data Masking (LGPD/PCI)** e auditoria de segurança no GCS;
- **Ingestão Batch & Streaming dirigida por Contratos** em **Apache Beam / Dataflow Flex Templates**, **Pub/Sub** e **GCS** (com DLQ classificada por `rejection_reason`, Lifecycle Policies e estado operacional em **Firestore**);
- **Processamento distribuído dual-engine** (**Databricks Free Edition** com Unity Catalog, Lakeflow SDP/Jobs, DABs e Databricks App + **Dataproc Serverless** no GCP) com laboratório documentado de *Spark Performance Tuning* (AQE, broadcast join, salting, prevenção de *small files*, *predicate pushdown* e zero Python UDF no *hot path*);
- **ELT e Modelagem Dimensional** com fronteira clara entre **Dataform** (Bronze → Silver operacional + tabela de Quarentena/DLQ + assertions de domínio) e **dbt-bigquery** (`int_` + Gold Star Schema + SCD Type 2 + arrasto diário, virada mensal, janela D-3 para *late-arriving data*, deduplicação PF/PJ, invariantes contábeis e gate automático de volumetria entre camadas), além de laboratório de FinOps no BigQuery (`INFORMATION_SCHEMA.JOBS`, Query Plan e materialização intermediária);
- **Governança Dual-Catalog & Agent-Ready** (**Dataplex Universal Catalog** com Business Glossary, Aspect Types, **Auto Data Quality & Data Profile Scans on-demand** e teste pontual de **Data Lineage** + **Unity Catalog**);
- **Orquestração híbrida FinOps-first** (**Eventarc + Cloud Run Function OIDC + Cloud Workflows** compilando/invocando Dataform via REST API com polling/timeout + **Apache Airflow local via Docker/Astro CLI** com alertas via Webhook), observabilidade (SLIs/SLOs, Firestore, Cloud Logging/Monitoring), Runbook com **4 cenários reais de RCA** (incluindo backfill idempotente), IaC (Terraform + DABs) e CI/CD com *secret scanning* (`gitleaks`).

---

## Arquitetura de Referência (7 Camadas)

```mermaid
flowchart TD
    subgraph S1["1. Fontes Sintéticas & Data Contracts"]
        GEN["Gerador Python (Polars/PyArrow)\n5M-10M tx (~400MB) + Multi-Produto + Anomalias + Skew"]
        DC["Data Contracts\n(YAML / JSON Schema + Validador)"]
        GEN --> DC
    end

    subgraph S2["2. Ingestão Batch, Streaming & Event-Driven (GCP)"]
        PS["Pub/Sub Topic\n(Eventos Gateway)"]
        DLQ["Pub/Sub / GCS DLQ\n(Quarentena + rejection_reason)"]
        BEAM["Apache Beam (Python)\nContract-Driven Flex Template (Batch & Streaming)"]
        GCS["Cloud Storage (Raw / Landing)\nCMEK (Cloud KMS) + Lifecycle + Security Audit"]
        EV["Eventarc + Cloud Run Function (OIDC)\nValidação na Chegada de Arquivo"]
        FS["Firestore\n(Estado & Métricas de Execução)"]
        DC --> PS
        DC --> GCS
        PS --> BEAM
        GCS --> BEAM
        GCS --> EV
        BEAM --> DLQ
        BEAM --> GCS
        BEAM --> FS
    end

    subgraph S3["3. Lakehouse & Processamento Distribuído"]
        BRIDGE["Airflow Local (Docker/Astro)\nBridge GCS <-> UC Volumes\n(Contorna egress restrito Free Edition)"]
        DBX["Databricks Free Edition\nUnity Catalog (Bronze/Silver/Gold)\nLakeflow SDP + Jobs + DABs + App"]
        DPROC["GCP Dataproc Serverless\nPySpark Batch + Spark Skew & Small Files Lab"]
        GCS --> BRIDGE
        BRIDGE --> DBX
        GCS --> DPROC
    end

    subgraph S4["4. ELT, Modelagem & FinOps (GCP)"]
        BQB["BigQuery Bronze\n(Particionado/Clusterizado)"]
        DF["Dataform (Git + REST API)\nBronze -> Silver + Quarentena\nMERGE D-3 + Partition Pruning + Assertions"]
        DBT["dbt-bigquery (int_ / marts)\nGold Star Schema + SCD2 + PF/PJ\nArrasto Diário / Virada Mensal + Volumetria"]
        FIN["BigQuery FinOps & Security Lab\nINFORMATION_SCHEMA + Query Plan\nCMEK + Policy Tags / Dynamic Masking"]
        BEAM --> BQB
        DPROC --> BQB
        BQB --> DF
        DF --> DBT
        DBT --> FIN
    end

    subgraph S5["5. Governança Dual-Catalog & Agent-Ready"]
        DPX["Dataplex Universal Catalog\nGlossary + Aspect Types\nData Quality & Profile Scans + Lineage Pontual"]
        UC["Unity Catalog\nLineage Nativo + Column Masking PII"]
        DBT --> DPX
        DBX --> UC
    end

    subgraph S6["6. Orquestração, Observabilidade & SRE"]
        AF["Airflow Local (DAGs + pytest)\nArrasto Diário / Virada Mensal + Backfill"]
        WF["Google Cloud Workflows (OAuth2/OIDC)\nDataform Polling + Guard + Alertas Webhook"]
        OBS["Cloud Logging / Monitoring + Secret Manager\nSLIs/SLOs + Runbook + 4 RCAs"]
        EV --> WF
        WF --> DF
        WF --> FS
        AF --> BEAM
        AF --> DPROC
        AF --> DBX
        AF --> DF
        AF --> DBT
        AF --> DPX
        WF --> OBS
        AF --> OBS
    end

    subgraph S7["7. Engenharia, Segurança, IaC & CI/CD"]
        IAC["Terraform (5 SAs Least Privilege, KMS, Secret Mgr) + DABs"]
        CI["GitHub Actions\n(gitleaks, ruff, sqlfluff, pytest, dbt, dataform, dab)"]
    end
```

---

## Ambiente Validado & Regras de FinOps

> [!NOTE]
> **1. Ambiente Linux & Plugins Prontos (Validado em Ubuntu 26.04.1 LTS):**
> - **Workspace:** `/home/leandro/projetos/fin-reconciliation-platform`
> - **Projeto GCP Isolado:** `fin-recon-leandro-dev` (Billing Account Free Trial configurada via `infra/terraform/terraform.tfvars`, fora do Git)
> - **Região GCP:** `us-central1`
> - **CLIs Instaladas:** `gcloud` (`595.0.0`), `bq`, `gsutil`, `terraform` (`v1.14.0`), `docker` (`29.1.3`) + `docker compose` (`2.40.3`), `uv` (`0.13.14` + Python `3.12.16`), `databricks` (`v1.31.0`), `astro` (`1.48.1`), `dataform` (`3.2.1`), `gh` (`2.46.0`), `node` (`v22.22.1`), `git`, `make`, `jq`.
> - **Plugins Antigravity:** **Data Agent Kit** configurado (`BigQuery`, `Knowledge Catalog`, `Cloud Storage`, `Apache Spark`, `Dataflow`) e **Databricks** instalado.
> - **Pendência pontual para a Fase 3:** autenticação do `databricks` CLI no workspace Databricks Free Edition (faremos ao iniciar a Fase 3).

> [!WARNING]
> **2. Regras Inegociáveis de FinOps (Proteção dos \$300 do Free Trial):**
> - **Orçamento obrigatório na Fase 0:** Billing Budget Alert configurado em **\$10 / \$25 / \$50** antes de subir qualquer recurso pago.
> - **Zero Cloud Composer e Zero Bancos/Clusters 24/7:** toda orquestração Airflow roda localmente em Docker/Astro CLI; nada de Cloud SQL/Datastream ligados continuamente.
> - **Dataflow Streaming controlado:** sempre executar com `max_num_workers=2`, coletar evidências em 15–20 min e executar `gcloud dataflow jobs drain` / `cancel` imediatamente ao final.
> - **Dataplex Data Quality / Profile Scans on-demand:** executar apenas sob demanda (sem agendamento recorrente) para validar e capturar evidências.
> - **Dataplex Data Lineage controlado:** habilitar `datalineage.googleapis.com` apenas durante o teste da Fase 5, capturar evidências e **desabilitar a API** logo em seguida para evitar cobrança contínua.
> - **Limpeza garantida:** toda infra em Terraform (`terraform destroy`) dentro do projeto isolado `fin-recon-leandro-dev`.

---

## Matriz de Rastreabilidade (Questionário Sênior Q1–Q20 → Entregáveis)

| Questões | Tema Central | Cobertura Direta no Projeto |
| :---: | :--- | :--- |
| **Q1, Q2** | Arquitetura GCP, IAM Least Privilege, KMS (CMEK), Secret Manager, OIDC | `infra/terraform/` (5 SAs segregadas sem chaves estáticas, Cloud KMS CMEK, Secret Manager), Eventarc + Workflows + OIDC, `docs/architecture.md` |
| **Q3** | Dataform (`${ref()}`, assertions, quarentena, Git, API polling/timeout) | `warehouse/dataform/` (Bronze → Silver + Quarentena + assertions) + `orchestration/cloud_workflows/` (`compilationResult` + `workflowInvocation` com polling) |
| **Q4, Q16** | Apache Spark, Dataproc, Parquet/Delta, skew, *small files*, broadcast, zero UDF | `processing/dataproc_spark/`, `processing/databricks_dab/`, `docs/lab_spark_skew.md` |
| **Q5** | Dataflow / Beam Batch (Flex Template YAML) & Streaming + DLQ + Firestore | `ingestion/beam_pipeline/` (contract-driven batch + streaming Pub/Sub + DLQ + registro de estado no Firestore) |
| **Q6, Q7** | Eventarc + Cloud Workflows, Airflow DAGs, arrasto diário, virada mensal, alertas Webhook, backfill | `orchestration/cloud_workflows/`, `orchestration/airflow_local/` (DAGs, callbacks Webhook via Secret Manager, testes de integridade e backfill idempotente) |
| **Q8, Q9, Q18** | dbt (`int_`, `fct_`, `dim_`), SCD2, PF/PJ dedup, window functions, conciliação financeira/contábil | `warehouse/dbt_conciliacao/` (SCD2 taxas MDR, PF/PJ `ROW_NUMBER`/`LAG`/`LEAD`, arrasto diário, virada mensal, partida dobrada, gate de volumetria) |
| **Q10** | Git, feature branches, PR review, CI/CD, prevenção de vazamento de secrets | `.github/PULL_REQUEST_TEMPLATE.md` (checklist FinOps/segurança), `.github/workflows/ci.yml` (`gitleaks`, `ruff`, `sqlfluff`, `pytest`, `dbt`, `dataform`, `dab`) |
| **Q11, Q19** | Qualidade, Governança, Dataplex Quality/Profile Scans, Quarentena, Data Reliability | `governance/dataplex/` (Glossary, Aspect Types, Data Quality & Profile Scans, Lineage pontual), `contracts/`, `observability/slis_slos.md` |
| **Q12, Q13, Q14** | Troubleshooting/RCA, Query Plan, FinOps (bytes scanned, materialização intermediária) | `observability/runbooks/` (4 RCAs reais incluindo MERGE/duplicidade e backfill), `docs/lab_bq_finops.md`, `warehouse/dbt_conciliacao/models/finops/` |
| **Q15, Q17, Q20** | Pipelines críticos multi-fonte/multi-produto, Lakehouse Medallion, alta volumetria | Gerador 5M–10M multi-produto (`PIX`/`CREDITO`/`DEBITO`/`BOLETO`), Dual-Lakehouse (GCP + Databricks), incremental MERGE D-3 e gate de volumetria |

---

## Estrutura Alvo do Repositório

```text
fin-reconciliation-platform/
├── .github/
│   ├── PULL_REQUEST_TEMPLATE.md         # Checklist: FinOps, contratos, testes dbt/Dataform, IAM/segurança
│   └── workflows/
│       └── ci.yml                       # gitleaks, ruff, sqlfluff, pytest, dbt parse, dataform compile, dab validate
├── infra/
│   └── terraform/                       # Budget Alert, APIs, 5 SAs Least Privilege, KMS (CMEK), Secret Manager,
│                                        # GCS + lifecycle, Pub/Sub + DLQ, BQ datasets, Firestore, Artifact Registry,
│                                        # Cloud Run Function (OIDC), Eventarc, Cloud Workflows
├── contracts/                           # Data Contracts YAML / JSON Schema (gateway, bank_settlement, erp_orders) + validator.py
├── data_generator/                      # Gerador vetorizado Polars/PyArrow (5M-10M tx, multi-produto, PF/PJ, anomalias, skew)
├── ingestion/
│   ├── beam_pipeline/                   # Apache Beam Python contract-driven + DLQ + Firestore state + Dockerfile Flex Template + pytest
│   ├── validator_function/              # Cloud Run Function (2nd gen, OIDC) disparada via Eventarc/Workflows na chegada no GCS
│   └── scripts/                         # Publicador controlado de eventos no Pub/Sub
├── processing/
│   ├── databricks_dab/                  # Databricks Asset Bundle (UC setup, Lakeflow SDP, Jobs, PySpark engine, App)
│   └── dataproc_spark/                  # PySpark Batch para Dataproc Serverless + Spark Skew & Small Files Tuning Lab
├── warehouse/
│   ├── dataform/                        # ELT operacional Bronze -> Silver + Quarentena/DLQ (SQLX, MERGE D-3, assertions)
│   ├── dbt_conciliacao/                 # Analytics Engineering Gold (int_, Star Schema, SCD2, PF/PJ, virada mensal, volumetria, FinOps)
│   └── bigquery_security/               # Policy Tags + Dynamic Data Masking (LGPD/PCI)
├── governance/
│   └── dataplex/                        # Business Glossary, Aspect Types, Auto Data Quality & Profile Scans, Lineage check
├── orchestration/
│   ├── airflow_local/                   # Astro CLI / Docker Compose Airflow + DAGs (arrasto diário, virada mensal, bridge) + pytest
│   └── cloud_workflows/                 # YAML Cloud Workflows (Eventarc GCS -> OIDC Function -> Dataform REST API polling -> Alertas)
├── observability/
│   ├── slis_slos.md                     # Definição formal de SLIs/SLOs de dados e Data Reliability
│   ├── monitoring/                      # Alert policies / log-based metrics (Terraform/JSON)
│   └── runbooks/                        # Runbook operacional + 4 RCAs simulados (schema drift, skew, full scan, MERGE/backfill)
├── docs/
│   ├── implementation_plan.md           # Este plano de execução
│   ├── architecture.md                  # ADRs, segurança/IAM, decisões Dataform vs dbt, dual-catalog, evidências visuais
│   ├── lab_spark_skew.md                # Antes vs. Depois (AQE, broadcast join, salting, small files, zero UDF)
│   └── lab_bq_finops.md                 # Antes vs. Depois (Query Plan, partition/clustering, materialização intermediária, INFORMATION_SCHEMA)
├── pyproject.toml                       # Dependências gerenciadas com uv (Python 3.12) + config ruff/pytest
├── .sqlfluff                            # Lint SQL BigQuery
├── .gitleaks.toml                       # Regras anti-vazamento de credenciais (.env, *.tfvars, SA JSON keys)
└── Makefile                             # Atalhos reprodutíveis por fase
```

---

## Plano Detalhado por Fases (Fase 0 a Fase 6)

### Fase 0 — Fundação, Segurança Least Privilege, FinOps e IaC Base

**Objetivo:** Estruturar o repositório com travas de qualidade/segurança, ativar o **Billing Budget Alert** e provisionar toda a infraestrutura base via Terraform seguindo **privilégio mínimo**, **zero chaves estáticas**, **CMEK (Cloud KMS)** e **Secret Manager**.

**Entregáveis:**
- `[NEW]` Estrutura inicial do repositório + `pyproject.toml` (`uv`, Python 3.12), `.gitignore` (bloqueando `.env`, `*.tfvars`, `*credentials*.json`), `.sqlfluff`, `.gitleaks.toml`, `Makefile`, `.github/PULL_REQUEST_TEMPLATE.md` (checklist de FinOps, contratos, testes e segurança).
- `[NEW]` `infra/terraform/`:
  - **FinOps obrigatório:** **Billing Budget Alert em \$10 / \$25 / \$50** sobre `fin-recon-leandro-dev`;
  - **APIs habilitadas:** BigQuery, Storage, Pub/Sub, Dataflow, Dataproc, Dataform, Dataplex, Cloud KMS, Secret Manager, Firestore, Cloud Workflows, Eventarc, Cloud Run, Cloud Build, Artifact Registry, Cloud Logging/Monitoring;
  - **Segurança — 5 Service Accounts segregadas (privilégio mínimo no nível de recurso, sem chaves JSON):**
    1. `sa-dataflow-worker` (leitura GCS `raw`, escrita GCS `staging`/`dlq`, escrita BQ `bronze`, consumo/publicação Pub/Sub, escrita Firestore estado);
    2. `sa-dataproc-runner` (leitura GCS `raw`, escrita GCS `staging`, escrita BQ `bronze`, `dataproc.worker`);
    3. `sa-dataform-runner` (leitura BQ `bronze`, leitura/escrita BQ `silver` e `quarentena`);
    4. `sa-workflows-orchestrator` (invocação OIDC na Cloud Run Function, invocação Dataform REST API, leitura Secret Manager para webhook, escrita Firestore);
    5. `sa-ingestion-validator` (leitura GCS `raw` para a Cloud Run Function de validação de contratos);
  - **Criptografia & Segredos:** **Cloud KMS** (`keyring-fin-recon` + `key-data-cmek` com rotação 90d) aplicada como **CMEK** no bucket `raw` e datasets BigQuery `silver`/`gold`; **Secret Manager** com placeholders de segredos (`alert-webhook-url`, `databricks-token`);
  - **Storage & Mensageria & Warehouse Base:** GCS buckets `raw` (CMEK), `staging`, `dlq`, `artifacts` com **Uniform Bucket-Level Access**, bloqueio de acesso público e **Lifecycle Policies** (30d Nearline / 90d delete); Pub/Sub topic + subscription + DLQ; BigQuery datasets `bronze`, `silver`, `gold`, `quarentena`, `finops`; banco **Firestore** `(default)` em modo Native; **Artifact Registry** para imagens Dataflow Flex Template.

**Skills / Plugins utilizados:** `enforcing-resource-attribution`, `gcs-security-assessment`, `accidental-data-loss-prevention`.

**Estimativa de Créditos GCP:** **\$0.06 – \$0.25** (Cloud KMS ~\$0.06/mês; demais recursos cobertos pelo Always Free).

**Critérios de Pronto:**
- [ ] Billing Budget Alert ativo em \$10 / \$25 / \$50 no projeto `fin-recon-leandro-dev`.
- [ ] `terraform fmt -check && terraform validate && terraform apply` executados com sucesso.
- [ ] 5 Service Accounts criadas sem nenhuma chave JSON estática + CMEK (KMS) validada no bucket `raw` e datasets BQ + Secret Manager e Firestore ativos.
- [ ] `gcs-security-assessment` sem vulnerabilidades críticas (sem acesso público, UBLA ativo, CMEK habilitada).

---

### Fase 1 — Gerador Sintético de Alta Volumetria + Data Contracts

**Objetivo:** Construir o simulador financeiro realista (5M–10M transações, ~400 MB em Parquet) multi-produto com anomalias controladas, *late-arriving data*, registros PF/PJ e *data skew* proposital, validado por **Data Contracts** versionados antes da ingestão.

**Entregáveis:**
- `[NEW]` `contracts/gateway_events.yaml`, `contracts/bank_settlement.yaml`, `contracts/erp_orders.yaml` (contratos declarativos com schema, tipos decimais precisos, regras de domínio, SLAs, classificação PII/LGPD e ownership).
- `[NEW]` `contracts/validator.py` (validador reutilizável em CI, local, Cloud Run Function e Apache Beam Flex Template).
- `[NEW]` `data_generator/generate_transactions.py` usando **Polars + PyArrow** gerando:
  - 3 fontes correlacionadas (`gateway_events` JSONL/Parquet, `bank_settlement` CSV/Parquet D+1/D+2, `erp_orders` Parquet) cobrindo **5 modalidades/produtos** (`PIX`, `CREDITO_AVISTA`, `CREDITO_PARCELADO`, `DEBITO`, `BOLETO`) e clientes/merchants **PF/PJ** (CPF/CNPJ sintéticos com casos de duplicidade cadastral);
  - **Anomalias injetadas com taxas configuráveis:** duplicidade de webhook (~1.5%), atraso de liquidação / *late-arriving data* D+1 a D+3 (~12%), divergência de centavos na taxa MDR (~0.8%), estorno/chargeback sem liquidação (~0.5%), transações órfãs no gateway (~0.7%), registros corrompidos/datas futuras/valores negativos para testar DLQ e Quarentena (~0.2%);
  - **Data skew proposital:** 1 grande marketplace (`MERCHANT_MEGA_001`) concentrando **60% do volume** total.
- `[NEW]` `data_generator/tests/test_generator.py` (testes unitários validando volume, distribuição de skew, multi-produto, anomalias e conformidade com contratos).
- Upload do dataset inicial (~400 MB) para `gs://<bucket>-raw/ingestion_date=YYYY-MM-DD/`.

**Estimativa de Créditos GCP:** **\$0.01 – \$0.05** (armazenamento GCS < 1 GB).

**Critérios de Pronto:**
- [ ] Geração de 5M–10M linhas em < 60 segundos localmente (~400 MB em Parquet).
- [ ] 100% dos arquivos válidos passam nos Data Contracts e o lote de falha proposital é barrado com relatório estruturado.
- [ ] Arquivos disponíveis no bucket GCS `raw` (criptografado com CMEK) particionados por `ingestion_date=YYYY-MM-DD`.

---

### Fase 2 — Ingestão Batch, Streaming & Event-Driven (Beam + Dataflow Flex Template + Pub/Sub + Eventarc + Firestore)

**Objetivo:** Implementar pipelines resilientes **dirigidos por contratos YAML** em **Apache Beam (Python)** com **Dead-Letter Queue (DLQ)** classificada por motivo, registro de estado operacional no **Firestore** e validação *event-driven* via **Cloud Run Function (OIDC)** + **Eventarc**.

**Entregáveis:**
- `[NEW]` `ingestion/beam_pipeline/pipeline_batch.py` (lê contrato YAML em runtime → valida schema/regras sobre GCS Raw → grava registros válidos em BigQuery `bronze` + GCS Curated Parquet; roteia inválidos para GCS/Pub/Sub DLQ com `rejection_reason` e `processed_at`; registra resumo de execução no **Firestore** `reconciliation_runs`).
- `[NEW]` `ingestion/beam_pipeline/pipeline_streaming.py` (Pub/Sub → janelamento `FixedWindows` + deduplicação por `event_id` para semântica *at-least-once* → validação contra contrato YAML → BigQuery `bronze_gateway_stream` + DLQ + métricas no Firestore).
- `[NEW]` `ingestion/beam_pipeline/Dockerfile` + `metadata.json` + script de build/deploy do **Dataflow Flex Template** no Artifact Registry/GCS rodando sob `sa-dataflow-worker`.
- `[NEW]` `ingestion/validator_function/` (**Cloud Run Function 2nd gen** com autenticação **OIDC** rodando sob `sa-ingestion-validator` que valida o arquivo recém-chegado no GCS contra o contrato YAML e retorna veredito estruturado para o Cloud Workflows).
- `[NEW]` `ingestion/beam_pipeline/tests/test_beam_pipelines.py` (testes unitários com `TestPipeline` / `DirectRunner` cobrindo caminho feliz, DLQ com `rejection_reason` e janelamento).
- `[NEW]` `ingestion/scripts/publish_sample_events.py` (publicador controlado de eventos no Pub/Sub para o teste curto de streaming).

**Skills / Plugins utilizados:** `gcp-dataflow`, `enforcing-resource-attribution`, `gcs-security-assessment`.

**Estimativa de Créditos GCP:** **\$1.00 – \$2.60**
- Cloud Build / Cloud Run Function / Eventarc / Firestore: **\$0.00** (Always Free).
- Dataflow Batch (~10–15 min com `max_num_workers=4`): ~\$0.50 – \$1.50.
- Dataflow Streaming (execução controlada de ~15–20 min com `max_num_workers=2` + `drain` imediato): ~\$0.50 – \$1.00.

**Critérios de Pronto:**
- [ ] Todos os testes `DirectRunner` passando no `pytest`.
- [ ] 1 execução real de **Dataflow Flex Template Batch** (dirigido por contrato YAML) concluída com sucesso carregando BigQuery `bronze`, roteando ~0.2% inválidos para DLQ e registrando estado no Firestore.
- [ ] 1 execução real de **Dataflow Flex Template Streaming** processando eventos do Pub/Sub, validada no BigQuery e encerrada via `drain` (confirmando 0 jobs ativos depois).
- [ ] Cloud Run Function validando arquivo via OIDC com sucesso (bloqueando chamadas não autenticadas).

---

### Fase 3 — Lakehouse & Processamento Distribuído (Databricks Free Edition + Dataproc Serverless + Spark Tuning Lab)

**Objetivo:** Construir o motor de conciliação distribuído em **PySpark** tanto no **Databricks Free Edition** (Unity Catalog, Lakeflow SDP, Jobs, DABs e Databricks App) quanto no **GCP Dataproc Serverless**, executando e documentando o laboratório de performance contra *data skew* (60% em 1 merchant) e *small files*.

**Entregáveis:**
- `[NEW]` `processing/databricks_dab/databricks.yml` (**Databricks Asset Bundle** completo).
- `[NEW]` `processing/databricks_dab/src/uc_setup.sql` (criação de `conciliacao_catalog` com schemas `bronze`, `silver`, `gold`, Volumes e **Column Masking** para PII como CPF/CNPJ e cartão mascarado).
- `[NEW]` `processing/databricks_dab/src/sdp_reconciliation.py` (**Lakeflow Spark Declarative Pipeline** com `@dp.expect_or_drop` / `@dp.expect` e motor de conciliação usando exclusivamente **funções nativas Spark SQL/DataFrame** — zero Python UDFs no *hot path* — classificando em `CONCILIADO`, `DIVERGENCIA_VALOR`, `ORFAO_GATEWAY`, `PENDENTE_LIQUIDACAO` e `DUPLICADO`).
- `[NEW]` `processing/databricks_dab/resources/reconciliation_job.yml` (**Lakeflow Job** orquestrando ingestão dos Volumes → SDP → auditoria).
- `[NEW]` `processing/databricks_dab/app/` (**Databricks App** em Streamlit/Dash para o time financeiro filtrar divergências por modalidade, merchant, data e status, além de exportar relatório de auditoria).
- `[NEW]` `processing/dataproc_spark/reconcile_batch.py` + `reconcile_skew_baseline.py` + `reconcile_skew_optimized.py` (executados no **Dataproc Serverless Batch** sob `sa-dataproc-runner` via `gcloud dataproc batches submit pyspark`).
- `[NEW]` `docs/lab_spark_skew.md` (evidências Spark UI / plano físico `explain(True)` / métricas de *task duration*, *shuffle spill*, número de arquivos gerados e tempo total: **Antes** vs. **Depois** aplicando **AQE skewJoin**, **Broadcast Join**, **Salting** explícito no `merchant_id`, **predicate pushdown**, **prevenção de *small files*** com `repartition`/`coalesce` + `maxRecordsPerFile` e **zero Python UDF**).

**Skills / Plugins utilizados:** Plugin **Databricks** (`databricks-core`, `databricks-dabs`, `databricks-pipelines`, `databricks-jobs`, `databricks-apps`, `databricks-unity-catalog`), `gcp-spark`, `gcp-spark-observability`, `enforcing-resource-attribution`.

**Estimativa de Créditos GCP:** **\$1.00 – \$3.00**
- Databricks Free Edition: **\$0.00**.
- Dataproc Serverless Batch (2–3 execuções curtas comparando baseline vs. otimizado): **\$1.00 – \$3.00**.

**Critérios de Pronto:**
- [ ] `databricks bundle validate` e `databricks bundle deploy` funcionando via DABs no Databricks Free Edition.
- [ ] Pipeline SDP populando `conciliacao_catalog.bronze/silver/gold` com *Expectations*, Lineage nativo no Unity Catalog e masking de PII verificado.
- [ ] Databricks App acessível e exibindo divergências reais da conciliação.
- [ ] Comparativo **Antes vs. Depois** do Spark Tuning Lab (skew + *small files* + plano físico) documentado com métricas reais do Dataproc Serverless.

---

### Fase 4 — ELT, Modelagem Dimensional, Regras Financeiras & FinOps no GCP (BigQuery + Dataform + dbt)

**Objetivo:** Consolidar a camada analítica no GCP estabelecendo uma **fronteira arquitetural nítida** entre **Dataform** (ELT operacional GCP-native Bronze → Silver + Quarentena) e **dbt-bigquery** (Analytics Engineering `int_` + Gold Star Schema + SCD Type 2 + arrasto diário, virada mensal e testes contábeis), acompanhado de mascaramento LGPD/PCI e laboratório completo de FinOps no BigQuery.

**Entregáveis:**
- `[NEW]` `warehouse/dataform/` (`workflow_settings.yaml`, declarations das tabelas Bronze, modelos SQLX Silver usando `${ref()}` com `type: "incremental"`, `bigquery.partitionBy: "transaction_date"`, `clusterBy: ["merchant_id", "product_type", "status_conciliacao"]`, **`MERGE` com janela de *late-arriving data* D-3 + *partition pruning* explícito**, **tabela de Quarentena (`quarentena_transacoes_invalidas`)** com `rejection_reason` e `processed_at`, além de **assertions nativas** cobrindo `uniqueKey`, `nonNull`, `valor_bruto >= 0` e bloqueio de datas futuras).
- `[NEW]` `warehouse/dbt_conciliacao/`:
  - **Camada Intermediate (`models/intermediate/`):** `int_merchants_pf_pj_dedup` (deduplicação PF/PJ de CPF/CNPJ via `ROW_NUMBER`), `int_transacoes_enriquecidas` (junção multi-fonte Gateway + Liquidação Bancária + ERP com `LAG`/`LEAD` para variação de taxa MDR e janela de chegadas tardias);
  - **Snapshots (SCD Type 2):** `snapshots/dim_taxas_mdr_snapshot.sql` conciliando cada transação pela **taxa MDR vigente na data da transação** (`dbt_valid_from` / `dbt_valid_to`);
  - **Star Schema Gold (`models/marts/`):** `fct_transacoes_conciliadas` (incremental `merge`), `fct_divergencias`, **`fct_fechamento_mensal_saldos` (arrasto diário + virada mensal consolidando saldos por produto/modalidade)**, `dim_merchants`, `dim_adquirentes`, `dim_taxas_mdr`, `dim_calendario`;
  - **Testes contábeis & Gate de Volumetria entre Camadas:** teste singular de partida dobrada (`ABS((valor_bruto - taxa_mdr) - valor_liquido) <= 0.01` para `CONCILIADO`), **teste de reconciliação volumétrica e financeira entre camadas** (`Bronze == Silver Valid + Quarentena == Gold + Pendentes`), testes genéricos (`unique`, `not_null`, `accepted_values`, `relationships`), documentação `.yml` e `dbt docs generate`.
- `[NEW]` `warehouse/bigquery_security/` (Terraform/scripts para **Data Catalog Policy Tags + Dynamic Data Masking** em `customer_document_hash`, `card_pan_masked`, `merchant_bank_account`, somado à CMEK já ativa nos datasets).
- `[NEW]` `warehouse/dbt_conciliacao/models/finops/` (views sobre `region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT` medindo bytes escaneados, `total_bytes_billed`, `total_slot_ms`, custo estimado por camada/modelo/label e análise de *Query Plan*).
- `[NEW]` `docs/lab_bq_finops.md` (comparativo **Antes vs. Depois** com números reais: (1) `SELECT *` sem *partition pruning* vs. tabela particionada + clusterizada + projeção + `MERGE` D-3; (2) view recomputada em cascata vs. **materialização de camada intermediária** para consumo de BI/Looker Studio, com captura de `Query Plan` e redução de bytes/slot-ms).

**Skills / Plugins utilizados:** `dataform-bigquery`, `dbt-bigquery`, `bigquery-optimization`, `bigquery-observability`.

**Estimativa de Créditos GCP:** **\$0.00 – \$0.50** (BigQuery Always Free cobre 1 TB de leitura/mês e 10 GB de storage; Dataform não cobra taxa de orquestração).

**Critérios de Pronto:**
- [ ] `dataform compile` e execução real no GCP populando Silver + Quarentena com todas as *assertions* verdes.
- [ ] `dbt build` (run + snapshot + test) 100% verde no BigQuery, validando SCD2, dedup PF/PJ, arrasto diário/virada mensal, partida dobrada e gate de volumetria entre camadas.
- [ ] Policy Tags / Dynamic Data Masking + CMEK validados.
- [ ] Views de FinOps populadas e `docs/lab_bq_finops.md` documentado com números reais.

---

### Fase 5 — Governança Dual-Catalog, Data Quality Scans & Agent-Ready Context (Dataplex + Unity Catalog)

**Objetivo:** Elevar a maturidade de governança com **Dual-Catalog** (Unity Catalog + Dataplex Universal Catalog), automatizar **Auto Data Quality & Data Profile Scans on-demand**, deixar os ativos **Agent-Ready** e executar validação pontual de **Data Lineage**.

**Entregáveis:**
- `[NEW]` `governance/dataplex/glossary_terms.yaml` + script criando **Business Glossary** no Dataplex com os termos financeiros: *Taxa MDR*, *Liquidação D+1*, *Chargeback*, *Transação Órfã*, *Split de Pagamento*, *Virada Mensal / Arrasto Diário*.
- `[NEW]` `governance/dataplex/aspect_types/` definindo e aplicando 2 **Aspect Types** customizados nas tabelas Silver/Gold do BigQuery:
  - `data_governance` (`owner`, `domain`, `pii_classification`, `sla_freshness_minutes`, `cost_center`);
  - `reconciliation_audit` (`last_run_id`, `reconciliation_rate_pct`, `divergence_amount_brl`, `dlq_rate_pct`, `status`) — atualizado automaticamente ao final de cada fechamento!
- `[NEW]` `governance/dataplex/scans/` definindo e executando **sob demanda (sem schedule recorrente)**:
  - **Dataplex Auto Data Quality Scan** sobre `gold.fct_transacoes_conciliadas` validando as dimensões de qualidade (completude, acurácia, consistência, integridade, tempestividade e unicidade);
  - **Dataplex Data Profile Scan** sobre `silver` gerando perfil estatístico e distribuição de nulos/cardinalidade.
- `[NEW]` `governance/dataplex/update_audit_aspect.py` (script chamado pelo Airflow/Workflows após fechamento diário).
- **Validação Agent-Ready:** busca semântica e `lookup_context` usando a skill `discover-assets` / MCP `dak-kc` sobre o Dataplex comprovando descoberta de contexto de negócio sem ler SQL bruto.
- **Teste Controlado de Data Lineage:** habilitar `datalineage.googleapis.com` → rodar 1 execução encadeada (Dataproc/BQ → Dataform → dbt) → capturar evidências de lineage no Console/API → **desabilitar a API imediatamente** para zerar custo contínuo.

**Skills / Plugins utilizados:** `discover-assets`, `curate-context`, `enforcing-resource-attribution`.

**Estimativa de Créditos GCP:** **\$0.70 – \$3.30** (metadados/glossário ~\$0 + 2 scans Dataplex on-demand ~\$0.20–\$0.80 + poucas horas de Data Lineage antes de desabilitar ~\$0.50–\$2.50).

**Critérios de Pronto:**
- [ ] Termos financeiros criados no Business Glossary e vinculados às tabelas/colunas do BigQuery.
- [ ] Aspect Types `data_governance` e `reconciliation_audit` anexados e consultáveis via Dataplex API e MCP `dak-kc`.
- [ ] Auto Data Quality Scan e Data Profile Scan executados sob demanda com resultados registrados (e sem agendamento ativo).
- [ ] Evidências do Data Lineage coletadas e API `datalineage.googleapis.com` desabilitada ao fim da fase.

---

### Fase 6 — Orquestração Híbrida, Observabilidade, Runbook/4 RCAs e CI/CD

**Objetivo:** Integrar toda a plataforma de ponta a ponta com **Eventarc + Cloud Workflows (event-driven)** + **Apache Airflow local (batch complexo, arrasto diário, virada mensal e bridge Databricks)**, observabilidade com **SLIs/SLOs + alertas via Webhook + Firestore**, **4 simulações reais de falha com RCA** (incluindo backfill idempotente) e CI/CD completo com *secret scanning*.

**Entregáveis:**
- `[NEW]` `orchestration/cloud_workflows/event_driven_reconciliation.yaml`:
  - Disparado via **Eventarc** na chegada de novo arquivo no GCS `raw`;
  - Invoca a **Cloud Run Function de validação via OIDC**;
  - Em caso de sucesso, executa carregamento/disparo do **Dataform via REST API (`compilationResult` → `workflowInvocation` com OAuth2, polling de status e timeout)**;
  - Checa taxa de divergência e taxa de DLQ no BigQuery;
  - Atualiza estado no **Firestore**;
  - Em caso de falha ou divergência > 2%, dispara **alerta via Webhook** (URL lida do **Secret Manager**) usando `switch`/`raise` explícitos.
- `[NEW]` `orchestration/airflow_local/` (Astro CLI / Docker Compose com `apache-airflow-providers-google` e `apache-airflow-providers-databricks`):
  - DAG `dag_financial_reconciliation_e2e.py` (arrasto diário D-1 + flag de fechamento de **virada mensal**):
    1. Validação de Data Contracts;
    2. Disparo do Dataflow Flex Template Batch (ou Dataproc Serverless);
    3. **Bridge FinOps/Free Edition:** sincronização controlada GCS → Databricks Unity Catalog Volume;
    4. Disparo e monitoramento do **Databricks Lakeflow Job**;
    5. Disparo do **Dataform** (Bronze → Silver + Quarentena) e **dbt-bigquery** (Gold + SCD2 + gate de volumetria);
    6. Atualização do Aspect Type `reconciliation_audit` no **Dataplex** e status no **Firestore**;
    7. Retries com backoff exponencial, `on_failure_callback` e `sla_miss_callback` com structured logging JSON + envio de **alerta proativo via Webhook** (URL no Secret Manager).
  - `[NEW]` `orchestration/airflow_local/tests/test_dags.py` (`pytest` validando import, ausência de ciclos, tags, retries, SLA e idempotência).
- `[NEW]` `observability/slis_slos.md` (SLIs/SLOs formais: *Freshness* < 60 min após fechamento D+1, *Pipeline Success Rate* ≥ 99.5%, *Reconciliation Rate* ≥ 97%, *DLQ Rate* < 0.5%, *Layer Volume Parity* = 100%).
- `[NEW]` `observability/monitoring/` (métricas baseadas em log + políticas de alerta no Cloud Logging / Cloud Monitoring via Terraform).
- `[NEW]` `observability/runbooks/RUNBOOK.md` + **4 documentos de RCA simulados na prática**:
  - `rca_01_schema_drift.md` (injeção real de coluna/tipo alterado no gateway → bloqueio no Data Contract / Cloud Run Function / roteamento para DLQ com `rejection_reason` → recuperação);
  - `rca_02_spark_data_skew.md` (detecção de *straggler task* no merchant de 60% + *small files* → mitigação via AQE/Broadcast/Salting/`coalesce`);
  - `rca_03_bq_full_table_scan.md` (detecção via `INFORMATION_SCHEMA.JOBS` + Query Plan → refatoração com *partition pruning*, `require_partition_filter=true` e materialização intermediária);
  - `rca_04_merge_duplicate_late_arrival.md` (simulação de duplicidade de chave no `MERGE` + chegada tardia D-2 → correção da deduplicação/janela incremental → **backfill idempotente reexecutado 2x comprovando 0 duplicatas**).
- `[NEW]` `.github/workflows/ci.yml` executando **`gitleaks` (secret scan)**, `ruff`, `sqlfluff lint`, `pytest` (generator + contracts + beam + validator function + airflow DAGs), `dbt parse`, `dataform compile`, `databricks bundle validate` e `terraform validate`.
- `[NEW]` `README.md` executivo de portfólio com diagrama, matriz de competências GCP/Databricks, números reais dos laboratórios (Spark Tuning & BQ FinOps), capturas de tela e guia de reprodução.

**Estimativa de Créditos GCP:** **\$1.50 – \$4.00** (1 execução E2E completa + simulações controladas dos 4 RCAs; Workflows, Eventarc, Cloud Run, Firestore e Cloud Logging no Always Free).

**Critérios de Pronto:**
- [ ] Fluxo event-driven (GCS → Eventarc → Cloud Workflows → OIDC Function → Dataform REST API polling → Firestore → Webhook) validado em cenário normal e de erro.
- [ ] Execução E2E da DAG no Airflow local concluída com sucesso (GCP + Databricks + Dataplex) + teste de backfill idempotente comprovando 0 duplicatas.
- [ ] 4 cenários de RCA reproduzidos, mitigados e documentados com evidências reais.
- [ ] Pipeline CI do GitHub Actions (incluindo `gitleaks`) 100% verde.

---

## Resumo de Estimativa de Créditos GCP (FinOps)

| Fase | Escopo Principal no GCP | Custo Estimado (USD) |
| :--- | :--- | :---: |
| **Fase 0** | Budget Alert, Terraform base (5 SAs Least Privilege, Cloud KMS CMEK, Secret Mgr, GCS, Pub/Sub, BQ, Firestore) | \$0.06 – \$0.25 |
| **Fase 1** | Upload ~400 MB Parquet multi-produto para GCS Raw (CMEK) | \$0.01 – \$0.05 |
| **Fase 2** | Dataflow Flex Template (1 Batch + 1 Streaming curto com `drain`), Cloud Run Function OIDC, Firestore | \$1.00 – \$2.60 |
| **Fase 3** | Dataproc Serverless Batch (Spark Skew & Small Files Lab) + Databricks Free (\$0) | \$1.00 – \$3.00 |
| **Fase 4** | BigQuery (dentro de 1 TB/mês Always Free) + Dataform + Policy Tags / Masking | \$0.00 – \$0.50 |
| **Fase 5** | Dataplex Glossary/Aspects + 2 Scans (Quality & Profile on-demand) + Data Lineage pontual | \$0.70 – \$3.30 |
| **Fase 6** | Run E2E + Eventarc + Cloud Workflows + Cloud Monitoring + 4 Drills de RCA | \$1.50 – \$4.00 |
| **TOTAL** | **Projeto Completo (7 Camadas + 10 Upgrades Q1–Q20)** | **\$4.27 – \$13.70** *(~4.6% dos \$300)* |

---

## Plano de Verificação Global

### Testes Automatizados (Local + CI)
- `gitleaks detect` (bloqueio de secrets, `.env`, `*.tfvars`, chaves JSON)
- `uv run pytest data_generator/tests contracts/tests ingestion/beam_pipeline/tests ingestion/validator_function/tests orchestration/airflow_local/tests`
- `uv run ruff check .` e `uv run sqlfluff lint warehouse/`
- `dataform compile` (em `warehouse/dataform`)
- `dbt parse` e `dbt build` (em `warehouse/dbt_conciliacao`)
- `databricks bundle validate` (em `processing/databricks_dab`)
- `terraform fmt -check && terraform validate` (em `infra/terraform`)

### Verificação Manual, Segurança & FinOps Pós-Execução
- Conferir no GCP Billing que o Budget Alert (\$10/\$25/\$50) está ativo e o gasto real está dentro da faixa estimada.
- Conferir **0 chaves JSON estáticas** nas 5 Service Accounts (`gcloud iam service-accounts keys list` apenas chaves `SYSTEM_MANAGED`).
- Conferir que **nenhum** job Dataflow Streaming ficou ativo (`gcloud dataflow jobs list --status=active`).
- Conferir que **nenhum** scan agendado do Dataplex ficou recorrente e que `datalineage.googleapis.com` foi desabilitada ao término da Fase 5.
- Testar interativamente o Databricks App e a busca semântica Agent-Ready (`discover-assets` / MCP `dak-kc`) no Dataplex.
