# Arquitetura da Plataforma de Conciliação Financeira (GCP + Databricks)

> Documentação arquitetural de referência: visão de camadas, **Architecture Decision Records (ADRs)**, matriz de IAM Privilégio Mínimo, fronteira Dataform vs. dbt-bigquery, estratégia Dual-Catalog e governança FinOps.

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

---

## 2. Architecture Decision Records (ADRs)

### ADR-001 — Fronteira Dataform (ELT Operacional) vs. dbt-bigquery (Analytics Engineering)
- **Contexto:** Ambas as ferramentas executam ELT declarativo em SQL sobre o BigQuery. Mantê-las sobrepostas gera confusão arquitetural e retrabalho.
- **Decisão:**
  - **Dataform (`warehouse/dataform/`):** responsável pelo **ELT operacional GCP-native** (`Bronze → Silver + Quarentena`), aproveitando integração nativa via REST API com Cloud Workflows + OAuth2, deduplicação de webhooks (`QUALIFY ROW_NUMBER()`), `MERGE` incremental com janela D-3 para chegadas tardias e *assertions* nativas de paridade volumétrica.
  - **dbt-bigquery (`warehouse/dbt_conciliacao/`):** responsável por **Analytics Engineering e modelagem dimensional** (`Intermediate → Gold Star Schema`), **Snapshots SCD Type 2** (`dim_taxas_mdr_snapshot`), deduplicação PF/PJ, **arrasto diário (MTD) e virada mensal** (`fct_fechamento_mensal_saldos`), testes contábeis de partida dobrada e geração de documentação/linhagem (`dbt docs`).
- **Trade-off:** Pequena sobrecarga de manter dois projetos SQL, compensada pela separação clara entre Engenharia de Dados Operacional (GCP-native) e Analytics Engineering (portável/dimensional).

### ADR-002 — Estratégia Dual-Catalog (Dataplex Universal Catalog + Databricks Unity Catalog)
- **Contexto:** Ambientes corporativos multicloud frequentemente operam Databricks (Lakehouse Spark) em conjunto com BigQuery (Enterprise Data Warehouse).
- **Decisão:**
  - **Unity Catalog** governa o Lakehouse no Databricks (`conciliacao_catalog`, Volumes, mascaramento dinâmico de PII/PCI via SQL UDFs e privilégios mínimos para o Service Principal do Streamlit App).
  - **Dataplex Universal Catalog** governa o ecossistema BigQuery/GCP com **Business Glossary** (6 termos financeiros), **Custom Aspect Types** (`data-governance` e `reconciliation-audit` atualizado ao vivo pós-fechamento), **Auto Data Quality & Data Profile Scans on-demand** e descoberta **Agent-Ready** via MCP (`dak-kc`).
- **Trade-off:** Governança federada em vez de ferramenta única; mitigada por contratos YAML compartilhados e scripts declarativos versionados no Git.

### ADR-003 — Orquestração Híbrida (Eventarc + Cloud Workflows vs. Airflow Local)
- **Contexto:** Cloud Composer tem custo fixo mínimo elevado (~US\$ 300+/mês), incompatível com orçamento FinOps enxuto para desenvolvimento, enquanto cargas *event-driven* não precisam de scheduler polling contínuo.
- **Decisão:**
  - **Eventarc + Cloud Workflows (Serverless, \$0 idle):** reage instantaneamente a novos arquivos no GCS `raw`, chama o validador OIDC, dispara Dataform via REST API com polling/timeout, grava auditoria no Firestore e envia alerta real no Discord via Secret Manager.
  - **Apache Airflow Local (Docker Compose, \$0 cloud):** orquestra o fechamento complexo multicloud (arrasto diário D-1, flag de virada mensal, bridge GCS → Databricks Volume, Lakeflow Job, Dataform, dbt, Dataplex Audit) com testes unitários (`pytest`), callbacks de falha/SLA e **backfill idempotente**.

### ADR-004 — Segurança em Camadas (Least Privilege IAM, Zero Chaves JSON, CMEK e LGPD/PCI)
- **Contexto:** Dados financeiros e de pagamento exigem aderência a LGPD, PCI-DSS e regulações bancárias (BACEN/IFRS9).
- **Decisão:**
  - **5 Service Accounts segregadas** com escopo no nível de recurso (bucket/dataset/tópico) e **0 chaves JSON estáticas** (`USER_MANAGED = 0`).
  - **Cloud KMS CMEK** (`key-data-cmek`, rotação 90 dias) em `raw`, `silver` e `gold`.
  - **Secret Manager** para webhooks e tokens (`alert-webhook-url`, `databricks-token`), auditado por **Gitleaks** no CI.
  - **Policy Tags** do Data Catalog (`LGPD_PII_Document`, `PCI_Card_PAN`, `LGPD_Financial_Bank_Account`) + view mascarada `gold.vw_transacoes_conciliadas_masked` (com `BigQuery DataPolicy` parametrizado via `enable_org_data_policies` para ambientes com Organização GCP).

### ADR-005 — FinOps-by-Design (Proteção de Créditos & Zero Recursos Ociosos)
- **Decisão:**
  - Billing Budget Alert ativo em BRL (`R$ 60 / R$ 150 / R$ 300`).
  - **Zero** clusters persistentes: Dataproc Serverless efêmero, Dataflow Streaming drenado imediatamente pós-validação, Dataplex DataScans 100% `onDemand`, `datalineage.googleapis.com` desabilitada após teste controlado, Databricks Free Edition (`$0.00`).
  - BigQuery otimizado com particionamento por `transaction_date`, clusterização `(merchant_id, product_type, status_conciliacao)`, cargas incrementais `MERGE` D-3 e marts materializados (**-99.998% bytes** em consultas de fechamento).

---

## 3. Matriz de IAM — Privilégio Mínimo (5 Service Accounts, 0 Chaves JSON)

| Service Account | Papel Principal | Permissões Escopadas (Resource-Level) | Chaves JSON (`USER_MANAGED`) |
| :--- | :--- | :--- | :---: |
| `sa-dataflow-worker` | Execução Beam Batch & Streaming | `dataflow.worker`, `datastore.user`, `bigquery.jobUser`, `artifactregistry.reader` (`fin-recon-images`), `storage.objectViewer` (`raw`, `artifacts`), `storage.objectAdmin` (`staging`, `dlq`), `bigquery.dataEditor` (`bronze`), `pubsub.subscriber` (`gateway-events-sub`), `pubsub.publisher` (`dlq-topic`) | **0** |
| `sa-dataproc-runner` | Execução Spark Serverless Lab | `dataproc.worker`, `bigquery.jobUser`, `storage.objectViewer` (`raw`, `artifacts`), `storage.objectAdmin` (`staging`), `bigquery.dataEditor` (`bronze`) | **0** |
| `sa-dataform-runner` | ELT Bronze → Silver + Quarentena | `bigquery.jobUser`, `bigquery.dataViewer` (`bronze`), `bigquery.dataEditor` (`silver`, `quarentena`) | **0** |
| `sa-workflows-orchestrator` | Orquestração Eventarc + Workflows | `workflows.invoker`, `eventarc.eventReceiver`, `run.invoker` (`validate-gcs-contract`), `dataform.editor`, `datastore.user`, `bigquery.jobUser`, `bigquery.dataViewer` (`gold`, `quarentena`), `secretmanager.secretAccessor` (`alert-webhook-url`), `iam.serviceAccountUser` (`sa-dataform-runner`) | **0** |
| `sa-ingestion-validator` | Cloud Run Function OIDC | `storage.objectViewer` (`raw`, `artifacts`), `logging.logWriter` | **0** |
