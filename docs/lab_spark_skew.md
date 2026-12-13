# Laboratório de Performance Spark — Data Skew, Broadcast Join, Salting & Small Files (Dataproc Serverless)

> **Ambiente:** Google Cloud Dataproc Serverless Batch (`us-central1`, Runtime `2.2`, `spark.executor.instances=2`, `4` cores driver / `4` cores executor, Service Account `sa-dataproc-runner@fin-recon-leandro-dev.iam.gserviceaccount.com`)  
> **Dataset:** **5.085.000** eventos de gateway (`5.075.000` válidos) × **4.939.825** liquidações bancárias × **500** lojistas (`414.59 MiB` Parquet no GCS `raw` CMEK), com **data skew proposital de 60% em `MERCHANT_MEGA_001`**.

---

## 1. Problema Simulado (Baseline Ingênuo)

No script [reconcile_skew_baseline.py](file:///home/leandro/projetos/fin-reconciliation-platform/processing/dataproc_spark/reconcile_skew_baseline.py) (`batch_id: fin-recon-spark-lab-baseline-01`):
- AQE (`spark.sql.adaptive.enabled`), `skewJoin` e `autoBroadcastJoinThreshold` desabilitados;
- Join distribuído sobre `transaction_id` e `merchant_id` gerou **2× `SortMergeJoin`**, **4× `Sort`** e **4× `Exchange` (200 partições)** — concentrando 60% do shuffle de `merchant_id` em uma única *straggler task* (`MERCHANT_MEGA_001`);
- Escrita com `.repartition(200)` gerando **200 *small files*** (~580 KiB/arquivo) no GCS `staging`.

---

## 2. Otimizações Aplicadas (100% Spark SQL Nativo — Zero Python UDF)

No script [reconcile_skew_optimized.py](file:///home/leandro/projetos/fin-reconciliation-platform/processing/dataproc_spark/reconcile_skew_optimized.py) (`batch_id: fin-recon-spark-lab-optimized-01`):
1. **AQE + Skew Join + Coalesce Dinâmico:** `spark.sql.adaptive.enabled=true`, `spark.sql.adaptive.skewJoin.enabled=true`, `spark.sql.adaptive.coalescePartitions.enabled=true`.
2. **Column Pruning & Predicate Pushdown:** projeção explícita das colunas necessárias e filtros de contrato (`gross_amount >= 0.01`, `product_type IN (...)`, `transaction_date <= 2026-12-03`) empurrados diretamente para o `Scan parquet` antes de qualquer *shuffle*.
3. **BroadcastHashJoin:** `F.broadcast(merch)` + threshold de 32 MB eliminando os dois `SortMergeJoin` e todos os operadores `Sort` do plano físico.
4. **Salting Explícito em 2 Estágios (16 buckets):** `_salt = FLOOR(rand(42) * 16)` na agregação por `merchant_id`, espalhando os ~3M de registros de `MERCHANT_MEGA_001` por 16 partições parciais antes da consolidação final.
5. **Prevenção de *Small Files*:** `.coalesce(8)` + `.option("maxRecordsPerFile", 750000)` na escrita Parquet.
6. **Zero Python UDF no *hot path*:** toda a lógica de classificação das 5 categorias contábeis foi escrita com expressões nativas `pyspark.sql.functions`, evitando sobrecarga de serialização JVM ↔ Python.

---

## 3. Comparativo Real — Antes vs. Depois

| Métrica Real (Dataproc Serverless) | Antes (Baseline) | Depois (Optimized) | Ganho Real |
| :--- | :---: | :---: | :---: |
| **Batch ID** | `fin-recon-spark-lab-baseline-01` | `fin-recon-spark-lab-optimized-01` | — |
| **Tempo de Execução Spark** | `94.03 s` | `72.62 s` | **-22.8%** *(mesmo calculando 2 colunas extras + sumário de status)* |
| **Duração Total do Batch (incl. provisionamento)** | `3m00s` | `2m42s` | **-10.0%** |
| **Consumo de Computação (`milliDcuSeconds`)** | `1.256.100` (`0.349 DCU-h`) | `995.400` (`0.276 DCU-h`) | **-20.8% em custo DCU** |
| **Shuffle Storage (`shuffleStorageGbSeconds`)** | `127.200 GB-s` | `100.800 GB-s` | **-20.8% em shuffle** |
| **Arquivos Parquet Gerados (*Small Files*)** | **200 arquivos** (~0.57 MiB/arq) | **9 arquivos** (~11.9 MiB/arq) | **-95.5% de arquivos** |
| **Tamanho Total em Disco (GCS Staging)** | `113.87 MiB` *(7 colunas)* | `107.09 MiB` *(9 colunas)* | **-6.0% de storage** *(melhor compressão em row-groups maiores)* |
| **Estratégia de Join (Plano Físico)** | `2× SortMergeJoin` + `4× Sort` | `2× BroadcastHashJoin` (`0 Sort`) | Eliminação total de ordenação no join |

---

## 4. Evidência de Plano Físico (`explain(mode="formatted")`)

### Antes (Baseline — `SortMergeJoin` + `Sort` + `Exchange 200`)
```text
* HashAggregate (24)
+- * HashAggregate (23)
   +- * Project (22)
      +- * SortMergeJoin LeftOuter (21)
         :- * Sort (15)
         :  +- Exchange (14)  [hashpartitioning(merchant_id, 200)]
         :     +- * SortMergeJoin LeftOuter (12)
         :        :- * Sort (6) +- Exchange (5)
         :        +- * Sort (11) +- Exchange (10)
         +- * Sort (20) +- Exchange (19)
```

### Depois (Optimized — `AdaptiveSparkPlan` + `BroadcastHashJoin` + Salting 2 Estágios)
```text
AdaptiveSparkPlan (20)
+- HashAggregate (19)                         -- 2o estagio: consolida os 16 buckets de salt
   +- Exchange (18)
      +- HashAggregate (17)
         +- HashAggregate (16)                -- 1o estagio: agrega por (merchant_id, product_type, person_type, _salt)
            +- Exchange (15)                  [hashpartitioning(..., _salt, 64)]
               +- HashAggregate (14)
                  +- Project (13)             [FLOOR(rand(42) * 16.0) AS _salt]
                     +- BroadcastHashJoin LeftOuter BuildRight (12)
                        :- BroadcastHashJoin LeftOuter BuildRight (7)
                        :  :- Filter (2) +- Scan parquet (1)  [PushedFilters + 6 cols]
                        :  +- BroadcastExchange (6)
                        +- BroadcastExchange (11)
```

---

## 5. Classificação de Conciliação Produzida (5.075.000 Transações Válidas)

| Status de Conciliação | Quantidade de Transações | % do Total |
| :--- | :---: | :---: |
| `CONCILIADO` | `4.375.842` | `86.22%` |
| `CONCILIADO_LIQUIDACAO_TARDIA` *(D+1..D+3)* | `597.383` | `11.77%` |
| `DIVERGENCIA_VALOR` *(centavos MDR)* | `40.709` | `0.80%` |
| `ORFAO_GATEWAY` | `35.638` | `0.70%` |
| `CHARGEBACK_SEM_LIQUIDACAO` | `25.428` | `0.50%` |
| **TOTAL VÁLIDO** | **`5.075.000`** | **`100.00%`** |
