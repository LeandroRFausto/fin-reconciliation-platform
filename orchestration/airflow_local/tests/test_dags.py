"""Unit & static integrity tests for Airflow DAGs.

Runs both with apache-airflow installed (full DagBag validation) and in lightweight
CI environments (AST + contract verification with mocked Airflow primitives).
"""

from __future__ import annotations

import ast
import importlib.util
import sys
import types
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "dag_financial_reconciliation_e2e.py"


def _load_dag_module():
    """Import DAG module using real Airflow if available, else a minimal DAG stub."""
    if "airflow" not in sys.modules and importlib.util.find_spec("airflow") is not None:
        spec = importlib.util.spec_from_file_location("dag_fin_recon", DAG_FILE)
        mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(mod)
        return mod, True

    # Lightweight stub for fast CI / non-Airflow venvs
    airflow_mod = types.ModuleType("airflow")
    operators_mod = types.ModuleType("airflow.operators")
    python_mod = types.ModuleType("airflow.operators.python")

    class _StubTask:
        def __init__(self, task_id: str, python_callable, dag=None, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.downstream_task_ids: set[str] = set()
            self.upstream_task_ids: set[str] = set()
            if _StubDAG.current is not None:
                _StubDAG.current.tasks.append(self)

        def _link(self, other):
            if isinstance(other, list):
                for item in other:
                    self._link(item)
                return other
            self.downstream_task_ids.add(other.task_id)
            other.upstream_task_ids.add(self.task_id)
            return other

        def __rshift__(self, other):
            return self._link(other)

        def __rrshift__(self, other):
            if isinstance(other, list):
                for item in other:
                    item._link(self)
                return self
            return other._link(self)

    class _StubDAG:
        current = None

        def __init__(self, dag_id: str, default_args=None, **kwargs):
            self.dag_id = dag_id
            self.default_args = default_args or {}
            self.tags = kwargs.get("tags", [])
            self.catchup = kwargs.get("catchup", True)
            self.max_active_runs = kwargs.get("max_active_runs", 16)
            self.sla_miss_callback = kwargs.get("sla_miss_callback")
            self.params = kwargs.get("params", {})
            self.tasks: list[_StubTask] = []

        @property
        def task_dict(self):
            return {t.task_id: t for t in self.tasks}

        def __enter__(self):
            _StubDAG.current = self
            return self

        def __exit__(self, *exc):
            _StubDAG.current = None

    airflow_mod.DAG = _StubDAG
    python_mod.PythonOperator = _StubTask
    sys.modules["airflow"] = airflow_mod
    sys.modules["airflow.operators"] = operators_mod
    sys.modules["airflow.operators.python"] = python_mod

    spec = importlib.util.spec_from_file_location("dag_fin_recon_stub", DAG_FILE)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod, False


def test_dag_parses_cleanly_and_has_no_syntax_errors() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None


def test_dag_structure_retries_sla_and_callbacks() -> None:
    mod, _ = _load_dag_module()
    dag = mod.dag

    assert dag.dag_id == "fin_reconciliation_e2e_closing"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.tags) >= {"financial-reconciliation", "gcp", "databricks", "finops"}

    assert dag.default_args["retries"] >= 2
    assert dag.default_args["retry_exponential_backoff"] is True
    assert dag.default_args["sla"] is not None
    assert callable(dag.default_args["on_failure_callback"])
    assert callable(dag.sla_miss_callback)


def test_dag_has_expected_tasks_and_is_acyclic() -> None:
    mod, _ = _load_dag_module()
    dag = mod.dag
    task_dict = dag.task_dict

    expected_tasks = {
        "validate_data_contracts",
        "ingest_or_verify_bronze",
        "sync_gcs_to_databricks_volume",
        "trigger_databricks_lakeflow_job",
        "run_dataform_silver_and_quarantine",
        "run_dbt_gold_marts_and_tests",
        "update_dataplex_audit_and_firestore",
    }
    assert set(task_dict.keys()) == expected_tasks

    # Topological sort (Kahn's algorithm) proves zero cycles
    in_degree = {tid: len(t.upstream_task_ids) for tid, t in task_dict.items()}
    queue = [tid for tid, deg in in_degree.items() if deg == 0]
    visited = 0
    while queue:
        cur = queue.pop(0)
        visited += 1
        for nxt in task_dict[cur].downstream_task_ids:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)
    assert visited == len(task_dict), "Cycle detected in DAG!"


def test_closing_context_detects_monthly_closing_and_is_idempotent() -> None:
    mod, _ = _load_dag_module()

    normal_day = mod._resolve_closing_context(ds="2026-12-03", run_id="r1")
    assert normal_day["reference_date"] == "2026-12-03"
    assert normal_day["competencia_mes"] == "2026-12"
    assert normal_day["is_monthly_closing"] is False

    month_turn = mod._resolve_closing_context(ds="2026-12-01", run_id="r2")
    assert month_turn["is_monthly_closing"] is True

    # Re-running with same logical date yields identical deterministic parameters
    repeat = mod._resolve_closing_context(ds="2026-12-03", run_id="r1")
    assert repeat == normal_day
