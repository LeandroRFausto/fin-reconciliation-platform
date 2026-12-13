"""Idempotent 2x Backfill Drill (RCA-04) — Dataform Silver MERGE D-3 + dbt Gold MERGE.

Executes two consecutive incremental runs for the same reference closing date and proves:
- 0 duplicate transaction_ids in silver.silver_gateway_events and gold.fct_transacoes_conciliadas
- Exact row count & financial total parity between Run 1 and Run 2
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from google.cloud import bigquery

PROJECT_ID = "fin-recon-leandro-dev"
LOCATION = "us-central1"
ROOT = Path(__file__).resolve().parents[3]


def snapshot_warehouse_state(client: bigquery.Client) -> dict:
    sql = """
    WITH silver_s AS (
      SELECT
        COUNT(*) AS rows_cnt,
        COUNT(*) - COUNT(DISTINCT transaction_id) AS dup_tx,
        ROUND(SUM(gross_amount), 2) AS sum_gross
      FROM `fin-recon-leandro-dev.silver.silver_gateway_events`
    ),
    quarantine_s AS (
      SELECT COUNT(*) AS rows_cnt
      FROM `fin-recon-leandro-dev.quarentena.quarentena_transacoes_invalidas`
    ),
    gold_s AS (
      SELECT
        COUNT(*) AS rows_cnt,
        COUNT(*) - COUNT(DISTINCT transaction_id) AS dup_tx,
        ROUND(SUM(gross_amount), 2) AS sum_gross,
        ROUND(SUM(ABS(divergence_amount_brl)), 2) AS sum_div
      FROM `fin-recon-leandro-dev.gold.fct_transacoes_conciliadas`
    ),
    monthly_s AS (
      SELECT COUNT(*) AS rows_cnt, ROUND(SUM(daily_gross_brl), 2) AS sum_gross
      FROM `fin-recon-leandro-dev.gold.fct_fechamento_mensal_saldos`
    )
    SELECT
      s.rows_cnt AS silver_rows,
      s.dup_tx AS silver_dups,
      CAST(s.sum_gross AS FLOAT64) AS silver_sum_gross,
      q.rows_cnt AS quarantine_rows,
      g.rows_cnt AS gold_rows,
      g.dup_tx AS gold_dups,
      CAST(g.sum_gross AS FLOAT64) AS gold_sum_gross,
      CAST(g.sum_div AS FLOAT64) AS gold_sum_div,
      m.rows_cnt AS monthly_rows,
      CAST(m.sum_gross AS FLOAT64) AS monthly_sum_gross
    FROM silver_s s
    CROSS JOIN quarantine_s q
    CROSS JOIN gold_s g
    CROSS JOIN monthly_s m
    """
    cfg = bigquery.QueryJobConfig(labels={"datacloud": "antigravity", "drill": "rca04_backfill"})
    row = next(iter(client.query(sql, job_config=cfg).result()))
    return dict(row.items())


def run_incremental_cycle(cycle_num: int) -> None:
    print(f"\n=== Backfill Cycle {cycle_num}: Dataform (Silver D-3 MERGE) ===")
    r1 = subprocess.run(
        ["dataform", "run"],
        cwd=ROOT / "warehouse" / "dataform",
        capture_output=True,
        text=True,
        check=False,
    )
    if r1.returncode != 0:
        raise RuntimeError(f"Dataform cycle {cycle_num} failed:\n{r1.stdout}\n{r1.stderr}")
    print(f"  [OK] Dataform cycle {cycle_num} succeeded.")

    print(f"=== Backfill Cycle {cycle_num}: dbt build (Gold MERGE + SCD2 + 31 tests) ===")
    r2 = subprocess.run(
        [str(ROOT / ".venv" / "bin" / "dbt"), "build", "--profiles-dir", "."],
        cwd=ROOT / "warehouse" / "dbt_conciliacao",
        capture_output=True,
        text=True,
        check=False,
    )
    if r2.returncode != 0:
        raise RuntimeError(f"dbt cycle {cycle_num} failed:\n{r2.stdout}\n{r2.stderr}")
    summary = [line for line in r2.stdout.splitlines() if "Done." in line or "PASS=" in line]
    print(f"  [OK] dbt cycle {cycle_num}: {' | '.join(summary[-2:])}")


def main() -> None:
    client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    before = snapshot_warehouse_state(client)

    run_incremental_cycle(1)
    after_run_1 = snapshot_warehouse_state(client)

    run_incremental_cycle(2)
    after_run_2 = snapshot_warehouse_state(client)

    assert after_run_1 == before, f"Drift after Run 1: {before} != {after_run_1}"
    assert after_run_2 == after_run_1, f"Non-idempotent Run 2: {after_run_1} != {after_run_2}"
    assert after_run_2["silver_dups"] == 0, "Duplicates found in Silver!"
    assert after_run_2["gold_dups"] == 0, "Duplicates found in Gold!"

    report = {
        "idempotency_verified": True,
        "before": before,
        "after_run_1": after_run_1,
        "after_run_2": after_run_2,
    }
    print("\n=== IDEMPOTENT BACKFILL DRILL REPORT ===")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
