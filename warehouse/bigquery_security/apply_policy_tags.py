"""Apply BigQuery Data Catalog Policy Tags (Dynamic Data Masking) to Gold tables."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from google.cloud import bigquery

PROJECT_ID = "fin-recon-leandro-dev"
TF_DIR = Path(__file__).resolve().parents[2] / "infra" / "terraform"


def _load_policy_tags() -> dict[str, str]:
    raw = subprocess.check_output(
        ["terraform", "output", "-json", "policy_tags"],
        cwd=TF_DIR,
        text=True,
    )
    return json.loads(raw)


def apply_policy_tags() -> None:
    tags = _load_policy_tags()
    client = bigquery.Client(project=PROJECT_ID, location="us-central1")

    table_column_map = {
        f"{PROJECT_ID}.gold.fct_transacoes_conciliadas": {
            "customer_document_hash": tags["pii_document"],
            "card_pan_masked": tags["pci_card"],
            "merchant_bank_account": tags["financial_bank_account"],
        },
        f"{PROJECT_ID}.gold.dim_merchants": {
            "document_number": tags["pii_document"],
            "merchant_bank_account": tags["financial_bank_account"],
        },
    }

    for table_id, col_tags in table_column_map.items():
        table = client.get_table(table_id)
        updated_schema = []
        for field in table.schema:
            if field.name in col_tags:
                new_field = bigquery.SchemaField(
                    name=field.name,
                    field_type=field.field_type,
                    mode=field.mode,
                    description=field.description,
                    fields=field.fields,
                    policy_tags=bigquery.PolicyTagList(names=[col_tags[field.name]]),
                )
                updated_schema.append(new_field)
            else:
                updated_schema.append(field)
        table.schema = updated_schema
        client.update_table(table, ["schema"])
        print(f"Applied policy tags on {table_id}: {list(col_tags.keys())}")


if __name__ == "__main__":
    apply_policy_tags()
