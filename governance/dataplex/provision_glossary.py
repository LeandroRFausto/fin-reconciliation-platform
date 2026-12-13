"""Provision Dataplex Business Glossary, Category, Terms, and Custom Aspect Types."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import yaml

PROJECT_ID = "fin-recon-leandro-dev"
LOCATION = "us-central1"
BASE_DIR = Path(__file__).resolve().parent


def _run_gcloud(args: list[str], ignore_already_exists: bool = True) -> None:
    env = os.environ.copy()
    existing = env.get("CLOUDSDK_METRICS_ENVIRONMENT", "")
    env["CLOUDSDK_METRICS_ENVIRONMENT"] = (
        f"{existing} datacloud.antigravity".strip() if existing else "datacloud.antigravity"
    )
    proc = subprocess.run(["gcloud", *args], env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        if ignore_already_exists and "ALREADY_EXISTS" in proc.stderr:
            print(f"[SKIP] Already exists: {' '.join(args[:4])}")
            return
        raise RuntimeError(f"gcloud failed ({proc.returncode}): {proc.stderr}")
    print(f"[OK] {' '.join(args[:5])}")


def provision_glossary() -> None:
    spec = yaml.safe_load((BASE_DIR / "glossary_terms.yaml").read_text(encoding="utf-8"))
    gid = spec["glossary_id"]
    loc = spec["location"]

    _run_gcloud(
        [
            "dataplex",
            "glossaries",
            "create",
            gid,
            f"--location={loc}",
            f"--project={PROJECT_ID}",
            f"--display-name={spec['display_name']}",
            f"--description={spec['description']}",
            "--labels=datacloud=antigravity,phase=phase5",
        ]
    )

    cat = spec["category"]
    glossary_parent = f"projects/{PROJECT_ID}/locations/{loc}/glossaries/{gid}"
    _run_gcloud(
        [
            "dataplex",
            "glossaries",
            "categories",
            "create",
            cat["id"],
            f"--glossary={gid}",
            f"--location={loc}",
            f"--project={PROJECT_ID}",
            f"--parent={glossary_parent}",
            f"--display-name={cat['display_name']}",
            f"--description={cat['description']}",
        ]
    )

    cat_parent = f"{glossary_parent}/categories/{cat['id']}"
    for term in spec["terms"]:
        _run_gcloud(
            [
                "dataplex",
                "glossaries",
                "terms",
                "create",
                term["id"],
                f"--glossary={gid}",
                f"--location={loc}",
                f"--project={PROJECT_ID}",
                f"--parent={cat_parent}",
                f"--display-name={term['display_name']}",
                f"--description={term['description']}",
            ]
        )


def provision_aspect_types() -> None:
    aspect_dir = BASE_DIR / "aspect_types"
    _run_gcloud(
        [
            "dataplex",
            "aspect-types",
            "create",
            "data-governance",
            f"--location={LOCATION}",
            f"--project={PROJECT_ID}",
            "--display-name=Data Governance Metadata",
            "--description=Ownership, domain, LGPD/PCI classification, SLA and cost center",
            f"--metadata-template-file-name={aspect_dir / 'data_governance.json'}",
            "--labels=datacloud=antigravity,phase=phase5",
        ]
    )
    _run_gcloud(
        [
            "dataplex",
            "aspect-types",
            "create",
            "reconciliation-audit",
            f"--location={LOCATION}",
            f"--project={PROJECT_ID}",
            "--display-name=Reconciliation Audit Metrics",
            "--description=Post-closing reconciliation rate, divergence BRL, DLQ rate and SLO",
            f"--metadata-template-file-name={aspect_dir / 'reconciliation_audit.json'}",
            "--labels=datacloud=antigravity,phase=phase5",
        ]
    )


if __name__ == "__main__":
    provision_glossary()
    provision_aspect_types()
    print("Dataplex Glossary (6 terms) and 2 Custom Aspect Types provisioned successfully.")
