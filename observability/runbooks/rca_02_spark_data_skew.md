# RCA-02 — Degradação de Performance Spark por Data Skew (60%) e Small Files

- **Severidade:** SEV-2 (Risco de violação de SLA de fechamento D+1 e aumento de billing Dataproc)
- **Serviço Afetado:** Dataproc Serverless Batch (`us-central1`, SA `sa-dataproc-runner`)
- **Evidência Técnica Completa:** [`docs/lab_spark_skew.md`](../../docs/lab_spark_skew.md)

## 1. Resumo do Incidente
Durante o processamento da conciliação de **5.085.000** eventos de gateway (`5.075.000` válidos) contra liquidações bancárias e cadastro de lojistas, o job baseline (`fin-recon-spark-lab-baseline-01`) apresentou elevada duração de *shuffle*, uma *straggler task* dominante e emissão excessiva de **200 *small files*** no GCS `staging`.

## 2. Causa Raiz
1. **Concentração extrema de chave (*Data Skew*):** O lojista marketplace `MERCHANT_MEGA_001` concentra **60%** (~3,05 milhões) de todas as transações. Com AQE desabilitado, o `hashpartitioning(merchant_id, 200)` enviou 60% dos registros para uma única partição/task.
2. **Join Subótimo (`SortMergeJoin`):** A desativação de *broadcast join* forçou `2× SortMergeJoin` + `4× Sort` + `4× Exchange` mesmo com tabelas dimensão pequenas (`merchants` = 500 linhas, `taxas_mdr` = 50 linhas).
3. **Explosão de *Small Files*:** Escrita com `.repartition(200)` fragmentou `113.87 MiB` em 200 arquivos Parquet de ~`580 KiB` cada, penalizando listagem GCS e leitura downstream.

## 3. Mitigação Implementada (`fin-recon-spark-lab-optimized-01`)
1. Ativação de **AQE** (`spark.sql.adaptive.enabled=true`, `skewJoin.enabled=true`, `coalescePartitions.enabled=true`).
2. **Column Pruning & Predicate Pushdown** empurrados diretamente no `Scan parquet`.
3. **`BroadcastHashJoin`** (`F.broadcast()`) para dimensões pequenas, eliminando `2× SortMergeJoin` e `4× Sort`.
4. **Salting explícito em 2 estágios (16 buckets)** sobre `merchant_id` (`FLOOR(rand(42) * 16)`), distribuindo os ~3M de registros de `MERCHANT_MEGA_001` paralelamente.
5. **Controle de arquivos de saída:** `.coalesce(8)` + `.option("maxRecordsPerFile", 750000)` + **zero Python UDF** (100% Spark SQL nativo).

## 4. Resultados Medidos (Antes vs. Depois)
| Métrica | Baseline | Optimized | Ganho |
| :--- | :---: | :---: | :---: |
| Tempo Spark | `94.03 s` | `72.62 s` | **-22.8%** |
| Consumo DCU (`milliDcuSeconds`) | `1.256.100` | `995.400` | **-20.8%** |
| Shuffle Storage (`GB-s`) | `127.200` | `100.800` | **-20.8%** |
| Arquivos Parquet (*Small Files*) | `200` | `9` | **-95.5%** |
| Storage Staging | `113.87 MiB` | `107.09 MiB` | **-6.0%** |

## 5. Ações Preventivas
- Padrão obrigatório de AQE + `BroadcastHashJoin` + zero Python UDF no *hot path* em todos os jobs PySpark (Dataproc e Databricks Lakeflow SDP).
- Revisão do plano físico (`explain(mode="formatted")`) obrigatória em Code Review para novos joins de alta volumetria.
