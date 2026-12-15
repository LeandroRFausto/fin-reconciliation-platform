# RCA-04 — Duplicidade de Chave no MERGE, Chegada Tardia (Late-Arriving D+1..D+3) & Prova de Backfill Idempotente

- **Severidade:** SEV-1 (Risco de duplicação contábil no fechamento financeiro mensal)
- **Serviços Afetados:** `dbt-bigquery` unificado (`silver_gateway_events`, `quarentena_transacoes_invalidas`, `gold.fct_transacoes_conciliadas`, `gold.fct_fechamento_mensal_saldos`) + Airflow Local
- **Script Reproduzível:** [`orchestration/airflow_local/scripts/run_backfill_idempotency_drill.py`](../../orchestration/airflow_local/scripts/run_backfill_idempotency_drill.py)

## 1. Resumo do Incidente Simulado
No domínio de pagamentos, dois fenômenos ocorrem simultaneamente em produção:
1. **Reenvio de webhooks duplicados (~1.5% = `75.000` registros em `bronze.gateway_events`):** sem deduplicação determinística antes do `MERGE`, o BigQuery falha com `UPDATE/MERGE must match at most one source row for each target row` ou duplica linhas na tabela fato.
2. **Chegadas tardias de liquidação bancária (`late-arriving data`, ~11.8% = `597.383` transações liquidadas em D+1..D+3):** uma janela incremental rígida (`transaction_date = CURRENT_DATE()`) deixa transações permanentemente marcadas como `ORFAO_GATEWAY` mesmo após o banco liquidar em D+2.

## 2. Solução Arquitetural Implementada
1. **Deduplicação determinística + Quarentena no dbt (`silver_gateway_events.sql` e `quarentena_transacoes_invalidas.sql`):**
   - `QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY transaction_ts ASC, event_id ASC) = 1` garante unicidade absoluta antes do `MERGE`.
   - Os `75.000` webhooks duplicados são isolados em `quarentena.quarentena_transacoes_invalidas` (`rejection_reason = 'DUPLICATE_WEBHOOK'`), mantendo paridade 100% (`5.000.000 + 75.000 == 5.075.000`).
2. **Janela Incremental Lookback D-3 (`MERGE` + Partition Pruning):**
   - Tanto `silver` quanto `gold.fct_transacoes_conciliadas` (`incremental_strategy='merge'`, `unique_key='transaction_id'`) reavaliam os últimos 3 dias (`DATE_SUB(MAX(transaction_date), INTERVAL 3 DAY)`), promovendo automaticamente transações liquidadas tardiamente para `CONCILIADO_LIQUIDACAO_TARDIA` sem *full refresh*.
3. **Gates Contábeis Zero-Tolerance (unificados no dbt):**
   - `assert_layer_parity_bronze_silver` + `assert_layer_volume_parity` + `assert_double_entry_accounting` + `assert_global_accounting_balance`.

## 3. Evidência Real — Drill de Backfill Idempotente (2× Execuções Consecutivas)

Executado via `.venv/bin/python orchestration/airflow_local/scripts/run_backfill_idempotency_drill.py` (rodando `dbt build` unificado **duas vezes consecutivas** sobre o mesmo fechamento `2026-12-03`):

| Camada / Métrica Auditada | Antes do Drill | Após Backfill Ciclo 1 | Após Backfill Ciclo 2 | Status |
| :--- | :---: | :---: | :---: | :---: |
| `silver.silver_gateway_events` (linhas) | `5.000.000` | `5.000.000` | `5.000.000` | **Idêntico** |
| `silver` — duplicatas (`COUNT - COUNT DISTINCT`) | **`0`** | **`0`** | **`0`** | **0 duplicatas** |
| `silver` — soma `gross_amount` (BRL) | `R$ 6.287.851.305,37` | `R$ 6.287.851.305,37` | `R$ 6.287.851.305,37` | **Paridade exata** |
| `quarentena.quarentena_transacoes_invalidas` | `75.000` | `75.000` | `75.000` | **Idêntico** |
| `gold.fct_transacoes_conciliadas` (linhas) | `5.000.000` | `5.000.000` | `5.000.000` | **Idêntico** |
| `gold` — duplicatas (`COUNT - COUNT DISTINCT`) | **`0`** | **`0`** | **`0`** | **0 duplicatas** |
| `gold` — soma `gross_amount` (BRL) | `R$ 6.287.851.305,37` | `R$ 6.287.851.305,37` | `R$ 6.287.851.305,37` | **Paridade exata** |
| `gold` — divergência/exposição líquida (`BRL`) | `R$ 43.370.542,02` *(MDR `R$ 31.106,02` + Órfãos `R$ 43.339.436,00`)* | `R$ 43.370.542,02` | `R$ 43.370.542,02` | **Idêntico** |
| `gold.fct_fechamento_mensal_saldos` (linhas / soma) | `150` / `R$ 6.287.851.305,37` | `150` / `R$ 6.287.851.305,37` | `150` / `R$ 6.287.851.305,37` | **Idêntico** |
| `dbt build` unificado (16 modelos + SCD2 + 57 testes) | — | `PASS=74 WARN=0 ERROR=0` | `PASS=74 WARN=0 ERROR=0` | **100% Verde** |

## 4. Ações Preventivas
- Toda DAG Airflow (`fin_reconciliation_e2e_closing`) recebe `reference_date` determinístico (`catchup=False`, `max_active_runs=1`), permitindo `clear` / backfill seguro sem risco de duplicação contábil.
- Paridade volumétrica e financeira entre camadas é validada em 100% das execuções (`dbt` + `Dataplex`).
