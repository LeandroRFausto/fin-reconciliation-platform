# RCA-03 — Pico de Bytes Escaneados (Full Table Scan) e Recomputação de BI no BigQuery

- **Severidade:** SEV-2 (Risco FinOps — consumo acelerado de slots e bytes faturáveis)
- **Serviço Afetado:** BigQuery (`fin-recon-leandro-dev`, `us-central1`)
- **Evidência Técnica Completa:** [`docs/lab_bq_finops.md`](../../docs/lab_bq_finops.md)

## 1. Resumo do Incidente
Auditoria na view `finops.vw_bq_jobs_cost_audit` (sobre `region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`) identificou dois padrões ofensores de custo e latência em consultas analíticas sobre os 5.000.000 de transações:
1. Consultas exploratórias usando `SELECT *` e `FORMAT_DATE('%Y-%m-%d', transaction_date) = '2026-12-03'` (`Job 083fb6ca-9747-42af-8061-de5033c80c72`).
2. Painel de fechamento recomputando um 3-Way Join (`gateway_events × bank_settlement × erp_orders`) diretamente sobre a camada Bronze a cada atualização (`Job 206bda4e-7f33-44ca-b7e4-d6b8554c711c`).

## 2. Causa Raiz
1. **Quebra de *Partition Pruning*:** Envolver a coluna particionada `transaction_date` dentro de `FORMAT_DATE()` impede o otimizador do BigQuery de podar partições, forçando leitura de todas as datas combinada com `SELECT *` (lendo todas as colunas no armazenamento colunar Capacitor).
2. **Ausência de camada Gold pré-agregada no consumo de BI:** Recomputar 3-Way Joins sobre 5M de registros por sessão de dashboard desperdiça `502.133 MiB` e `23.086 slot-ms` para produzir apenas 50 linhas agregadas.

## 3. Mitigação Implementada
1. Refatoração das queries operacionais com **filtro nativo na coluna particionada** (`transaction_date = DATE '2026-12-03'`), **clusterização** em `(merchant_id, product_type, status_conciliacao)` e **projeção explícita** de colunas (`Job 1618a453-e4e5-4df2-a4db-f190590a38e4`).
2. Direcionamento do consumo de BI/Looker/Databricks App para o mart materializado `gold.fct_fechamento_mensal_saldos` (`Job 31c20a5b-0c21-409f-9a39-045e1f187bae`).
3. Adoção de cargas incrementais `MERGE` com janela D-3 no dbt (`silver` e `gold`), eliminando reprocessamento integral (*full refresh*).

## 4. Resultados Medidos (Sem Cache)
| Experimento | Antes | Depois | Redução Real |
| :--- | :---: | :---: | :---: |
| **Exp 1 — Bytes Processados** | `95.451 MiB` | `8.753 MiB` | **-90.8%** |
| **Exp 1 — Slot-ms** | `271 ms` | `50 ms` | **-81.5%** |
| **Exp 2 — Bytes Processados (BI)** | `502.133 MiB` | `0.010 MiB` | **-99.998%** |
| **Exp 2 — Slot-ms (BI)** | `23.086 ms` | `38 ms` | **-99.84%** |

## 5. Ações Preventivas
- Monitoramento contínuo via `finops.vw_bq_jobs_cost_audit` e `finops.vw_bq_finops_by_layer` com labels de atribuição (`datacloud=antigravity`, `layer=...`).
- Budget Alert ativo em BRL (`R$ 60 / R$ 150 / R$ 300`) + revisão obrigatória de `SELECT *` e *partition pruning* no Pull Request Template (`.github/PULL_REQUEST_TEMPLATE.md`) e SQLFluff no CI.
