# RCA-01 — Quebra de Contrato (Schema Drift) na Ingestão Event-Driven

- **Severidade:** SEV-1 (Bloqueio preventivo da ingestão — risco de corrupção da camada Silver/Gold)
- **Serviços Afetados:** GCS `raw` (CMEK) → Eventarc (`trigger-gcs-raw-reconciliation`) → Cloud Workflows (`event-driven-reconciliation`) → Cloud Run OIDC (`validate-gcs-contract`) → Firestore & Discord Webhook
- **Execução Real Auditada:** `01cde874-c825-4ad8-a3c6-eefda80ed242` (`2026-12-11T21:22:26Z`)

## 1. Resumo do Incidente
Foi simulada a chegada de um lote Parquet corrompido por *schema drift* do gateway (`gs://fin-recon-leandro-dev-raw/gateway_events/probe_rca01/schema_drift_probe.parquet`), no qual colunas obrigatórias (`gross_amount`, `mdr_rate_applied`, `mdr_fee_amount`, `net_amount`, `currency`, `gateway_status`, `installments`, `transaction_ts`, `ingestion_date`) foram omitidas e `product_type` recebeu um domínio inválido (`CRYPTO_INVALIDO`).

## 2. Linha do Tempo Real (Detecção em < 4 segundos)
1. **`21:22:26.699Z`**: Objeto gravado no GCS `raw` com criptografia CMEK (`key-data-cmek/cryptoKeyVersions/1`).
2. **`21:22:26.900Z` (+201 ms)**: Trigger Eventarc `trigger-gcs-raw-reconciliation` disparou automaticamente o Cloud Workflow `event-driven-reconciliation`.
3. **`21:22:29.646Z` (+2.7 s)**: A Cloud Run Function OIDC `validate-gcs-contract` validou o Parquet contra `contracts/gateway_events.yaml` (`v1.0.0`) e retornou:
   - `status: FAILED`, `passed: false`, `invalid_rate_pct: 100`, `invalid_rows: 2 / 2`
   - `missing_columns: ["installments","gross_amount","mdr_rate_applied","mdr_fee_amount","net_amount","currency","gateway_status","transaction_ts","ingestion_date"]`
4. **`21:22:30.888Z` (+3.9 s)**: O passo `check_contract_gate` (`switch`) do Cloud Workflow:
   - Emitiu log estruturado `severity=ERROR`, `jsonPayload.event="FAILED_CONTRACT"` (alimentando a métrica `fin_recon_contract_validation_failures` e a Alert Policy `6526424581981482258`);
   - Gravou o documento `wf_01cde874-c825-4ad8-a3c6-eefda80ed242` (`status: FAILED_DATA_CONTRACT_GATE`) no **Firestore**;
   - Leu o secret `alert-webhook-url` no **Secret Manager** e enviou **alerta crítico em tempo real no Discord**;
   - Interrompeu o fluxo via `raise` (`code: FAILED_CONTRACT`) **antes** de compilar/invocar o Dataform, impedindo contaminação da Silver e Gold.

## 3. Causa Raiz
Mudança de contrato (*breaking schema change*) no arquivo emitido pelo produtor do gateway sem versionamento prévio em `contracts/gateway_events.yaml`.

## 4. Remediação & Recuperação
1. Remoção/quarentena do arquivo inválido no prefixo de chegada e notificação ao produtor com o payload estruturado `rejection_breakdown`.
2. Reenvio de arquivo aderente ao contrato YAML, validado automaticamente pelo Eventarc + Cloud Workflows (`status: PASSED` → Dataform REST API `SUCCEEDED` → Firestore `SUCCEEDED`).

## 5. Ações Preventivas
- **Shift-Left Contracts:** Data Contracts YAML versionados no Git + validação automática no CI (`pytest contracts/tests`).
- **Defense in Depth:** Validação dupla na entrada (Cloud Run OIDC no fluxo event-driven) e no processamento em lote/streaming (Apache Beam roteando anomalias isoladas para `gs://fin-recon-leandro-dev-dlq` com `rejection_reason`).
