"""Sync local warehouse/dataform SQLX project into GCP Dataform workspace via REST API."""

from __future__ import annotations

import base64
from pathlib import Path

import google.auth
import google.auth.transport.requests
import requests

PROJECT_ID = "fin-recon-leandro-dev"
LOCATION = "us-central1"
REPOSITORY_ID = "fin-recon-dataform"
WORKSPACE_ID = "main-sync"
DATAFORM_DIR = Path(__file__).resolve().parents[2] / "warehouse" / "dataform"


def _headers() -> dict[str, str]:
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(google.auth.transport.requests.Request())
    return {
        "Authorization": f"Bearer {creds.token}",
        "Content-Type": "application/json",
        "x-goog-user-project": PROJECT_ID,
    }


def ensure_workspace() -> str:
    base = (
        f"https://dataform.googleapis.com/v1beta1/projects/{PROJECT_ID}"
        f"/locations/{LOCATION}/repositories/{REPOSITORY_ID}"
    )
    ws_name = f"{base}/workspaces/{WORKSPACE_ID}"
    headers = _headers()

    check = requests.get(ws_name, headers=headers, timeout=30)
    if check.status_code == 200:
        print(f"[SKIP] Workspace already exists: {WORKSPACE_ID}")
        return ws_name

    resp = requests.post(
        f"{base}/workspaces",
        headers=headers,
        params={"workspaceId": WORKSPACE_ID},
        json={},
        timeout=30,
    )
    if resp.status_code >= 300:
        raise RuntimeError(f"Create workspace failed ({resp.status_code}): {resp.text}")
    print(f"[OK] Created Dataform workspace: {WORKSPACE_ID}")
    return ws_name


def sync_files(ws_url: str) -> list[str]:
    headers = _headers()
    synced: list[str] = []
    for file_path in sorted(DATAFORM_DIR.rglob("*")):
        if not file_path.is_file():
            continue
        rel = file_path.relative_to(DATAFORM_DIR).as_posix()
        if rel.startswith(".") or "/." in rel:
            continue
        encoded = base64.b64encode(file_path.read_bytes()).decode("ascii")
        resp = requests.post(
            f"{ws_url}:writeFile",
            headers=headers,
            json={"path": rel, "contents": encoded},
            timeout=30,
        )
        if resp.status_code >= 300:
            raise RuntimeError(f"writeFile {rel} failed ({resp.status_code}): {resp.text}")
        synced.append(rel)
        print(f"  [SYNC] {rel}")
    return synced


def main() -> None:
    ws_url = ensure_workspace()
    synced = sync_files(ws_url)
    print(f"Synced {len(synced)} Dataform files to {REPOSITORY_ID}/{WORKSPACE_ID}.")


if __name__ == "__main__":
    main()
