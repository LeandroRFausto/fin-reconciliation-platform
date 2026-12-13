# Runbook Operacional SRE — Plataforma de Conciliação Financeira

> Procedimento padrão de triagem, diagnóstico, mitigação e reprocessamento idempotente para incidentes na plataforma GCP + Databricks.

---

## 1. Protocolo Padrão de Triagem (Primeiros 5 Minutos)

1. **Identifique o gatilho do alerta** no canal Discord (`🚨 ALERTA CRÍTICO`, `⚠️ SLO WARNING`, `⏱️ SLA BREACH`) ou no Cloud Monitoring.
2. **Capture os identificadores:** `execution_id` / `run_id`, `gcs_uri`, `stage` ou `task_id` afetado.
3. **Verifique o estado no Firestore** (`reconciliation_runs/{run_id}`) e o último aspecto de auditoria no Dataplex (`reconciliation-audit`).
4. **Inspecione logs estruturados** no Cloud Logging (`resource.type="workflows.googleapis.com/Workflow"` ou `cloud_run_revision` ou logs da task Airflow).
5. **Classifique o incidente** na matriz abaixo e siga o procedimento específico.

---

## 2. Matriz de Incidentes & Remediação

### Cenário A — Quebra de Contrato / Schema Drift (`FAILED_CONTRACT` / DLQ > 2%)
- **Sintoma:** Cloud Workflow interrompido no estágio `DATA_CONTRACT_GATE`, alerta Discord com `missing_columns` ou `invalid_rate_pct > 2.0%`.
- **Diagnóstico:**
  - Inspecione o campo `rejection_breakdown` nos logs do `event-driven-reconciliation` ou na resposta da Cloud Run Function `validate-gcs-contract`.
  - Liste objetos corrompidos no bucket DLQ: `gcloud storage ls gs://fin-recon-leandro-dev-dlq/`.
- **Ação:**
  1. Confirme se houve alteração não anunciada na origem (gateway/adquirente).
  2. Nunca desabilite o gate contratual em produção. Acione o produtor para reenvio do arquivo conforme contrato YAML (`contracts/*.yaml`) **ou** versionar o contrato (`v1.1`) via Pull Request.
  3. Após chegada do arquivo corrigido no bucket `raw`, o Eventarc reprocessa automaticamente de forma idempotente.
- **Referência:** [`rca_01_schema_drift.md`](rca_01_schema_drift.md)

### Cenário B — Lentidão / Straggler Task / Small Files no Spark (Dataproc / Databricks)
- **Sintoma:** Job PySpark excedendo SLA (> 20 min) com 1 task presa em 99% ou centenas de arquivos pequenos no staging/Lakehouse.
- **Diagnóstico:**
  - Inspecione o plano físico (`df.explain(True)`) e métricas `batchUsage` do Dataproc Serverless (`milliDcuSeconds`, `shuffleStorageGbSeconds`).
  - Verifique distribuição por `merchant_id` (ex.: `MERCHANT_MEGA_001` concentrando 60% do volume).
- **Ação:**
  1. Confirme AQE ativo (`spark.sql.adaptive.enabled=true`, `skewJoin.enabled=true`).
  2. Aplique `broadcast()` nas tabelas dimensão pequenas e **Salting em 2 estágios** nas chaves altamente concentradas.
  3. Substitua `.repartition(N)` excessivo por `.coalesce(8)` + `maxRecordsPerFile`.
- **Referência:** [`rca_02_spark_data_skew.md`](rca_02_spark_data_skew.md)

### Cenário C — Pico de Custo / Full Table Scan no BigQuery (FinOps)
- **Sintoma:** Alerta de Budget (R\$ 60 / R\$ 150 / R\$ 300) ou disparo de bytes escaneados em `finops.vw_bq_jobs_cost_audit`.
- **Diagnóstico:**
  ```sql
  SELECT job_id, user_email, gb_billed, estimated_cost_usd, query_snippet
  FROM `fin-recon-leandro-dev.finops.vw_bq_jobs_cost_audit`
  ORDER BY gb_billed DESC
  LIMIT 10;
  ```
- **Ação:**
  1. Identifique `SELECT *` ou funções aplicadas à coluna de partição (`FORMAT_DATE(transaction_date)`), que anulam *partition pruning*.
  2. Direcione consultas de BI para o mart pré-agregado `gold.fct_fechamento_mensal_saldos` em vez de recalcular 3-way joins sobre `silver`.
  3. Ative `require_partition_filter = true` nas tabelas fato de alto volume.
- **Referência:** [`rca_03_bq_full_table_scan.md`](rca_03_bq_full_table_scan.md)

### Cenário D — Duplicidade no MERGE / Chegada Tardia (Late-Arriving Data) & Backfill Idempotente
- **Sintoma:** Falha de unicidade (`uniqueKey` no Dataform ou `unique` no dbt) ou divergência temporária por liquidação bancária chegando em D+2/D+3.
- **Diagnóstico:**
  - Consulte `quarentena.quarentena_transacoes_invalidas` agrupando por `rejection_reason`.
  - Verifique `assert_layer_parity_bronze_silver` e `assert_layer_volume_parity`.
- **Ação (Backfill Idempotente):**
  1. Garanta deduplicação determinística antes do `MERGE` (`QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY event_timestamp DESC) = 1`).
  2. Reexecute o pipeline para a janela afetada (lookback D-3):
     ```bash
     cd warehouse/dataform && dataform run
     cd ../dbt_conciliacao && uv run dbt build --profiles-dir .
     ```
  3. Valide paridade 100% e **0 duplicatas** em `silver` e `gold`.
- **Referência:** [`rca_04_merge_duplicate_late_arrival.md`](rca_04_merge_duplicate_late_arrival.md)

---

## 3. Verificação FinOps de Encerramento Pós-Incidente
```bash
# Confirmar 0 Dataflow ativos, 0 Dataproc ativos, Data Lineage desligada
gcloud dataflow jobs list --project=fin-recon-leandro-dev --region=us-central1 --status=active
gcloud dataproc batches list --project=fin-recon-leandro-dev --region=us-central1 --filter="state=RUNNING"
gcloud services list --enabled --project=fin-recon-leandro-dev --filter="config.name:datalineage.googleapis.com"
```
