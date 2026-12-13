# Cloud Logging & Cloud Monitoring (Observability as Code)

Os recursos de monitoramento nativo na GCP são provisionados via Terraform em [`infra/terraform/orchestration_monitoring.tf`](../../infra/terraform/orchestration_monitoring.tf):

## 1. Log-Based Metrics (Cloud Logging)
- **`fin_recon_contract_validation_failures`**: contabiliza eventos estruturados `jsonPayload.event="FAILED_CONTRACT"` emitidos pelo Cloud Workflow `event-driven-reconciliation` quando há *schema drift* ou taxa de rejeição > 2%.
- **`fin_recon_workflow_execution_errors`**: contabiliza logs `severity>=ERROR` emitidos pelo workflow `event-driven-reconciliation`.

## 2. Alert Policies (Cloud Monitoring)
- **`Fin Recon — Data Contract / Schema Drift Failure`**: alerta baseado em correspondência de log (`condition_matched_log`, rate limit 300s) referenciando o `RUNBOOK.md` (RCA-01).
- **`Fin Recon — Cloud Workflow Execution Error`**: alerta imediato em qualquer erro de execução no fluxo *event-driven*.

## 3. Alertas Ativos via Webhook (Secret Manager)
- Tanto o **Cloud Workflows** quanto os callbacks do **Apache Airflow** (`on_failure_callback`, `sla_miss_callback`) resolvem a URL do webhook em runtime a partir do **Secret Manager** (`projects/fin-recon-leandro-dev/secrets/alert-webhook-url/versions/latest`), sem jamais expor credenciais no código ou no Git.

## 4. Auditoria de Estado Operacional
- **Firestore (`reconciliation_runs`)**: registra histórico unificado de execuções do Dataflow Batch, Dataflow Streaming e Cloud Workflows (`run_id`, `mode`, `status`, `valid_count`, `dlq_count`, `reconciliation_rate_pct`, `divergence_brl`).
- **Dataplex Aspect (`reconciliation-audit`)**: espelha o estado vivo do último fechamento diretamente no catálogo corporativo.
