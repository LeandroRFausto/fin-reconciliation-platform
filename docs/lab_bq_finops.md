# Laboratório de FinOps & Otimização no BigQuery — Antes vs. Depois

> **Escopo Avaliado:** Projeto **`fin-recon-leandro-dev`**, região **`us-central1`** (`region-us-central1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`).  
> **Metodologia:** Todas as queries executadas com `use_query_cache = False` (sem cache) sobre os **5.000.000** de transações reais, coletando `total_bytes_processed`, `total_bytes_billed` e `slot_millis` diretamente da API do BigQuery e auditados via `finops.vw_bq_jobs_cost_audit` e `finops.vw_bq_finops_by_layer`.

---

## 1. Experimento 1 — Full Table Scan (`SELECT *` + Quebra de Pruning) vs. Partition Pruning + Clustering + Projeção

### Antes (Anti-padrão: `SELECT *` + função `FORMAT_DATE` anulando o *partition pruning*)
```sql
-- Job ID: 083fb6ca-9747-42af-8061-de5033c80c72
SELECT *
FROM `fin-recon-leandro-dev.bronze.gateway_events`
WHERE FORMAT_DATE('%Y-%m-%d', transaction_date) = '2026-12-03'
  AND merchant_id = 'MERCHANT_0002';
```

### Depois (Otimizado: filtro nativo na coluna particionada + clusterização em `merchant_id` + projeção explícita)
```sql
-- Job ID: 1618a453-e4e5-4df2-a4db-f190590a38e4
SELECT
  transaction_id,
  merchant_id,
  product_type,
  gross_amount,
  status_conciliacao
FROM `fin-recon-leandro-dev.gold.fct_transacoes_conciliadas`
WHERE transaction_date = DATE '2026-12-03'
  AND merchant_id = 'MERCHANT_0002';
```

| Métrica Real (Sem Cache) | Antes (Full Scan) | Depois (Pruning + Cluster) | Melhoria de Eficiência |
| :--- | :---: | :---: | :---: |
| **Job ID** | `083fb6ca-9747-42af-8061-de5033c80c72` | `1618a453-e4e5-4df2-a4db-f190590a38e4` | — |
| **Bytes Processados** | `95.451 MiB` (`100.09 MB`) | `8.753 MiB` (`9.18 MB`) | **-90.8%** |
| **Bytes Faturáveis (`bytes_billed`)** | `96.00 MiB` | `10.00 MiB` *(mínimo por tabela)* | **-89.6%** |
| **Consumo de Slots (`slot_ms`)** | `271 ms` | `50 ms` | **-81.5%** |

---

## 2. Experimento 2 — View Recomputada (Join 3-Way em Tempo de BI) vs. Mart Materializado (`gold.fct_fechamento_mensal_saldos`)

### Antes (Anti-padrão: Dashboard BI executando 3-Way Join diretamente sobre a camada Bronze a cada filtro)
```sql
-- Job ID: 206bda4e-7f33-44ca-b7e4-d6b8554c711c
SELECT
  FORMAT_DATE('%Y-%m', g.transaction_date) AS competencia_mes,
  g.product_type,
  g.acquirer_id,
  COUNT(*) AS total_tx,
  ROUND(SUM(g.gross_amount), 2) AS total_gross_brl,
  ROUND(SUM(COALESCE(s.settled_net_amount, 0)), 2) AS total_settled_net_brl
FROM `fin-recon-leandro-dev.bronze.gateway_events` g
LEFT JOIN `fin-recon-leandro-dev.bronze.bank_settlement` s ON g.transaction_id = s.transaction_id
LEFT JOIN `fin-recon-leandro-dev.bronze.erp_orders` e ON g.order_id = e.order_id
GROUP BY 1, 2, 3;
```

### Depois (Otimizado: Consumo do Mart pré-agregado de fechamento mensal + arrasto diário)
```sql
-- Job ID: 31c20a5b-0c21-409f-9a39-045e1f187bae
SELECT
  competencia_mes,
  product_type,
  acquirer_id,
  SUM(total_tx) AS total_tx,
  ROUND(SUM(daily_gross_brl), 2) AS total_gross_brl,
  ROUND(SUM(daily_settled_net_brl), 2) AS total_settled_net_brl
FROM `fin-recon-leandro-dev.gold.fct_fechamento_mensal_saldos`
GROUP BY 1, 2, 3;
```

| Métrica Real (Sem Cache) | Antes (3-Way Join BI) | Depois (Mart Materializado) | Melhoria de Eficiência |
| :--- | :---: | :---: | :---: |
| **Job ID** | `206bda4e-7f33-44ca-b7e4-d6b8554c711c` | `31c20a5b-0c21-409f-9a39-045e1f187bae` | — |
| **Linhas Retornadas** | `50` | `50` | Resultado idêntico |
| **Bytes Processados** | `502.133 MiB` (`526.53 MB`) | `0.010 MiB` (`10.74 KiB`) | **-99.998%** |
| **Consumo de Slots (`slot_ms`)** | `23.086 ms` (`23.1 slot-s`) | `38 ms` | **-99.84%** |

---

## 3. Segurança & Governança Validada na Camada Gold

- **CMEK (`Cloud KMS`):** `gold.fct_transacoes_conciliadas` (`5.000.000` linhas, `2.47 GiB`) criptografada com `projects/fin-recon-leandro-dev/locations/us-central1/keyRings/keyring-fin-recon/cryptoKeys/key-data-cmek`.
- **Policy Tags (`Data Catalog`):** Taxonomia `Fin Reconciliation LGPD PCI Governance` (`1260461281159909955`) aplicada nas colunas `customer_document_hash`, `card_pan_masked`, `merchant_bank_account` e `document_number`.
- **View Governada de Mascaramento (`gold.vw_transacoes_conciliadas_masked`):** saída verificada retornando `***MASKED_4756`, `******-PCI-3756` e `SHA256:6f4b33074e9d`.
- **Observabilidade FinOps (`finops.vw_bq_finops_by_layer`):** todo o consumo acumulado das Fases 2 e 4 no BigQuery somou ~**12.3 GiB** (~1.2% da franquia mensal Always Free de **1 TiB**), mantendo eficiência máxima de faturamento.
