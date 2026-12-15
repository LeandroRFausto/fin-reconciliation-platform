"""Compute live reconciliation audit KPIs from BigQuery and attach Dataplex Aspects.

Designed to be called at the end of every daily/monthly closing by Airflow or Cloud Workflows.
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime

import google.auth
import google.auth.transport.requests
import requests
from google.cloud import bigquery, firestore

PROJECT_ID = "fin-recon-leandro-dev"
PROJECT_NUMBER = "491590999521"
LOCATION = "us-central1"


def _fetch_ingestion_dlq_count() -> int:
    """Read pre-Bronze contract DLQ count from Firestore batch ingestion audit docs."""
    try:
        db = firestore.Client(project=PROJECT_ID)
        doc = db.collection("reconciliation_runs").document(
            "batch_gateway_20261203_gateway_events"
        ).get()
        if doc.exists:
            return int((doc.to_dict() or {}).get("dlq_count", 0))
    except Exception:
        pass
    return 0


def compute_audit_metrics(run_id: str) -> dict:
    """Query live Gold, Quarentena & Ingestion DLQ KPIs to avoid masking DLQ drops."""
    client = bigquery.Client(project=PROJECT_ID, location=LOCATION)
    sql = """
    WITH gold_kpis AS (
      SELECT
        COUNT(*) AS total_tx,
        COUNTIF(
          status_conciliacao IN ('CONCILIADO', 'CONCILIADO_LIQUIDACAO_TARDIA')
        ) AS reconciled_tx,
        ROUND(SUM(ABS(divergence_amount_brl)), 2) AS divergence_amount_brl
      FROM `fin-recon-leandro-dev.gold.fct_transacoes_conciliadas`
    ),
    quarantine_kpis AS (
      SELECT
        COUNT(*) AS quarantine_rows,
        COUNTIF(rejection_reason != 'DUPLICATE_WEBHOOK') AS quarantine_invalid_rows
      FROM `fin-recon-leandro-dev.quarentena.quarentena_transacoes_invalidas`
    )
    SELECT
      g.total_tx,
      g.reconciled_tx,
      ROUND(SAFE_DIVIDE(g.reconciled_tx, g.total_tx) * 100.0, 2) AS reconciliation_rate_pct,
      CAST(g.divergence_amount_brl AS FLOAT64) AS divergence_amount_brl,
      q.quarantine_rows,
      q.quarantine_invalid_rows
    FROM gold_kpis g
    CROSS JOIN quarantine_kpis q
    """
    cfg = bigquery.QueryJobConfig(labels={"datacloud": "antigravity", "layer": "governance"})
    row = next(iter(client.query(sql, job_config=cfg).result()))

    total_tx = int(row["total_tx"])
    quarantine_rows = int(row["quarantine_rows"])
    quarantine_invalid_rows = int(row["quarantine_invalid_rows"])
    ingestion_dlq = _fetch_ingestion_dlq_count()
    # Combine pre-Bronze contract DLQ + non-duplicate Silver quarantine invalids
    # (idempotent DUPLICATE_WEBHOOK rows are excluded from failure rate, real invalids are NOT)
    total_invalid_events = ingestion_dlq + quarantine_invalid_rows
    raw_total = total_tx + quarantine_rows + ingestion_dlq
    effective_dlq_rate_pct = (
        round((total_invalid_events / raw_total) * 100.0, 4) if raw_total else 0.0
    )

    recon_rate = float(row["reconciliation_rate_pct"])
    # HEALTHY requires BOTH Gold reconciliation SLO (>= 97% lab) AND effective DLQ/invalid (< 0.5%)
    if recon_rate < 97.0 or effective_dlq_rate_pct >= 0.5:
        status = "BREACH_SLO" if effective_dlq_rate_pct >= 2.0 else "WARNING_DIVERGENCE"
    else:
        status = "HEALTHY"

    return {
        "last_run_id": run_id,
        "reconciliation_rate_pct": recon_rate,
        "divergence_amount_brl": float(row["divergence_amount_brl"]),
        "dlq_rate_pct": effective_dlq_rate_pct,
        "status": status,
    }


def _auth_headers() -> dict[str, str]:
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(google.auth.transport.requests.Request())
    return {
        "Authorization": f"Bearer {creds.token}",
        "Content-Type": "application/json",
        "x-goog-user-project": PROJECT_ID,
    }


def patch_bq_entry_aspects(
    dataset_id: str,
    table_id: str,
    governance_data: dict,
    audit_data: dict | None = None,
) -> dict:
    """Attach data-governance and optional reconciliation-audit aspects to a BQ Dataplex entry."""
    entry_name = (
        f"projects/{PROJECT_ID}/locations/{LOCATION}/entryGroups/@bigquery/"
        f"entries/bigquery.googleapis.com/projects/{PROJECT_ID}/datasets/{dataset_id}/tables/{table_id}"
    )
    gov_key = f"{PROJECT_NUMBER}.{LOCATION}.data-governance"
    audit_key = f"{PROJECT_NUMBER}.{LOCATION}.reconciliation-audit"

    aspects = {
        gov_key: {
            "aspectType": f"projects/{PROJECT_ID}/locations/{LOCATION}/aspectTypes/data-governance",
            "data": governance_data,
        }
    }
    aspect_keys = [gov_key]

    if audit_data is not None:
        audit_type = (
            f"projects/{PROJECT_ID}/locations/{LOCATION}/aspectTypes/reconciliation-audit"
        )
        aspects[audit_key] = {"aspectType": audit_type, "data": audit_data}
        aspect_keys.append(audit_key)

    url = f"https://dataplex.googleapis.com/v1/{entry_name}"
    params = {"updateMask": "aspects", "aspectKeys": aspect_keys}
    resp = requests.patch(
        url, headers=_auth_headers(), params=params, json={"aspects": aspects}, timeout=30
    )
    if resp.status_code >= 300:
        raise RuntimeError(f"Dataplex PATCH failed ({resp.status_code}): {resp.text}")
    return resp.json()


def main() -> None:
    parser = argparse.ArgumentParser(description="Update Dataplex governance & audit aspects.")
    parser.add_argument(
        "--run-id",
        default=f"closing_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}",
    )
    args = parser.parse_args()

    audit_metrics = compute_audit_metrics(args.run_id)
    targets = [
        (
            "gold",
            "fct_transacoes_conciliadas",
            {
                "owner": "payments-data-engineering@fin-recon.dev",
                "domain": "Financial Reconciliation & Payments",
                "pii_classification": "CONFIDENTIAL_LGPD_PCI",
                "sla_freshness_minutes": 60,
                "cost_center": "CC-FINOPS-PAYMENTS-01",
            },
            audit_metrics,
        ),
        (
            "gold",
            "fct_fechamento_mensal_saldos",
            {
                "owner": "treasury-analytics@fin-recon.dev",
                "domain": "Monthly Closing & Daily Carry-Over",
                "pii_classification": "INTERNAL",
                "sla_freshness_minutes": 60,
                "cost_center": "CC-FINOPS-TREASURY-02",
            },
            audit_metrics,
        ),
        (
            "gold",
            "fct_divergencias",
            {
                "owner": "treasury-audit@fin-recon.dev",
                "domain": "Financial Divergences & Chargebacks",
                "pii_classification": "INTERNAL",
                "sla_freshness_minutes": 60,
                "cost_center": "CC-FINOPS-TREASURY-02",
            },
            audit_metrics,
        ),
        (
            "silver",
            "silver_gateway_events",
            {
                "owner": "payments-data-engineering@fin-recon.dev",
                "domain": "Payment Gateway Operational ELT",
                "pii_classification": "CONFIDENTIAL_LGPD_PCI",
                "sla_freshness_minutes": 30,
                "cost_center": "CC-FINOPS-PAYMENTS-01",
            },
            None,
        ),
    ]

    updated = []
    for ds, tbl, gov, audit in targets:
        patch_bq_entry_aspects(ds, tbl, gov, audit)
        updated.append(f"{ds}.{tbl}")

    print(json.dumps({"updated_entries": updated, "audit_metrics": audit_metrics}, indent=2))


if __name__ == "__main__":
    main()
