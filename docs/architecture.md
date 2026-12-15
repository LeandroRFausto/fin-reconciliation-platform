# Arquitetura da Plataforma de Conciliação Financeira (GCP + Databricks)

> Documentação arquitetural de referência: visão de camadas, **Architecture Decision Records (ADRs)**, matriz de IAM Privilégio Mínimo, ELT unificado no **dbt-bigquery**, estratégia Dual-Catalog e governança FinOps.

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
    DBX["Databricks Free Edition<br/>(Lakeflow SDP + DABs)"]
    DP["Dataproc Serverless<br/>(Benchmark Spark Skew Lab)"]
  end

  subgraph C4["4. Warehouse & Modelagem (dbt)"]
    direction TB
    BRZ["BigQuery Bronze<br/>(6 tabelas)"]
    SLV["dbt Staging (Silver D-3 MERGE<br/>+ Quarentena)"]
    GLD["dbt Intermediate + SCD2<br/>+ Gold Star Schema (57 testes)"]
    FIN["BQ FinOps Views<br/>(INFORMATION_SCHEMA)"]
    BRZ --> SLV --> GLD --> FIN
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
    WF["Eventarc + Cloud Workflows<br/>(OIDC Gate + KPIs + Discord)"]
    AF["Airflow Local (Docker)<br/>(E2E Multicloud + Backfill 2x)"]
    APP["Databricks Streamlit App<br/>(Análise de Divergências)"]
    OBS["Firestore + Cloud Monitoring<br/>+ Secret Manager + 4 RCAs"]
  end

  C1 --> C2 --> C3 --> C4 --> C5 --> C6
```

---

## 2. Architecture Decision Records (ADRs)

### ADR-001 — Unificação do ELT no BigQuery em `dbt-bigquery` (Sem Sobreposição com Dataform)
- **Contexto:** Manter Dataform e dbt sobre o mesmo BigQuery introduz redundância operacional (dois projetos SQL, dois grafos de dependência e manutenção duplicada).
- **Decisão:** Padronizar **100% do ELT declarativo no BigQuery em `dbt-bigquery`** (`warehouse/dbt_conciliacao/`), cobrindo em **um único DAG contínuo** toda a jornada:
  - **`staging` (`silver`):** `silver_gateway_events`, `silver_bank_settlement`, `silver_erp_orders` com deduplicação determinística (`QUALIFY ROW_NUMBER()`) e `MERGE` incremental com janela lookback D-3;
  - **`quarentena`:** `quarentena_transacoes_invalidas` isolando webhooks duplicados e violações de domínio com `rejection_reason` + `processed_at`;
  - **`intermediate` + `snapshots`:** deduplicação PF/PJ (`int_merchants_pf_pj_dedup`), **SCD Type 2** de taxas MDR (`dim_taxas_mdr_snapshot`) e enriquecimento 3-way com `COALESCE` defensivo nos dois lados;
  - **`marts` (`gold`) + `finops`:** Star Schema completo, arrasto diário (MTD) e virada mensal (`fct_fechamento_mensal_saldos`), **57 testes automatizados** (partida dobrada linha a linha, balanço contábil global nos 5 status e paridade entre camadas) e linhagem unificada em `dbt docs`.
- **Trade-off:** Abre mão da execução nativa de SQLX via REST API do Dataform no Cloud Workflows, mas ganha um único grafo versionado, portabilidade multicloud e menor custo cognitivo/operacional — deixando o Cloud Workflows focado no portão *event-driven* de ingestão e auditoria.

### ADR-002 — Estratégia Dual-Catalog (Dataplex Universal Catalog + Databricks Unity Catalog)
- **Contexto:** Ambientes corporativos multicloud frequentemente operam Databricks (Lakehouse Spark) em conjunto com BigQuery (Enterprise Data Warehouse).
- **Decisão:**
  - **Unity Catalog** governa o Lakehouse no Databricks (`conciliacao_catalog`, Volumes, mascaramento dinâmico de PII/PCI via SQL UDFs e privilégios mínimos para o Service Principal do Streamlit App).
  - **Dataplex Universal Catalog** governa o ecossistema BigQuery/GCP com **Business Glossary** (6 termos financeiros), **Custom Aspect Types** (`data-governance` e `reconciliation-audit` atualizado ao vivo pós-fechamento), **Auto Data Quality & Data Profile Scans on-demand** e descoberta **Agent-Ready** via MCP (`dak-kc`).
- **Trade-off:** Governança federada em vez de ferramenta única; mitigada por contratos YAML compartilhados e scripts declarativos versionados no Git.

### ADR-003 — Orquestração Híbrida (Eventarc + Cloud Workflows vs. Airflow Local)
- **Contexto:** Cloud Composer tem custo fixo mínimo elevado (~US\$ 300+/mês), incompatível com orçamento FinOps enxuto para desenvolvimento, enquanto cargas *event-driven* não precisam de scheduler polling contínuo.
- **Decisão:**
  - **Eventarc + Cloud Workflows (Serverless, \$0 idle):** reage instantaneamente a novos arquivos no GCS `raw`, chama o validador OIDC (`validate-gcs-contract`), bloqueia *schema drift* na entrada, audita KPIs no BigQuery/Firestore e envia alertas reais no Discord via Secret Manager.
  - **Apache Airflow Local (Docker Compose, \$0 cloud):** orquestra o fechamento complexo multicloud (arrasto diário D-1, flag de virada mensal, bridge GCS → Databricks Volume, Lakeflow Job, `dbt build` unificado Bronze → Gold e Dataplex Audit) com testes unitários (`pytest`), callbacks de falha/SLA e **backfill idempotente**.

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
| `sa-dbt-runner` | ELT Unificado dbt (Bronze → Gold) | `bigquery.jobUser`, `bigquery.dataViewer` (`bronze`), `bigquery.dataEditor` (`silver`, `quarentena`, `gold`, `finops`) | **0** |
| `sa-workflows-orchestrator` | Orquestração Eventarc + Workflows | `workflows.invoker`, `eventarc.eventReceiver`, `run.invoker` (`validate-gcs-contract`), `datastore.user`, `bigquery.jobUser`, `bigquery.dataViewer` (`gold`, `quarentena`), `secretmanager.secretAccessor` (`alert-webhook-url`) | **0** |
| `sa-ingestion-validator` | Cloud Run Function OIDC | `storage.objectViewer` (`raw`, `artifacts`), `logging.logWriter` | **0** |
