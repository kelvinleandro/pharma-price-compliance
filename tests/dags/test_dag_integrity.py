"""Integrity tests for Airflow DAGs (static contract checks + live DagBag checks when available)."""

import ast
import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "dags"
EXPECTED_DAG_FILES = {
    "cmed_catalog_ingestion.py": "cmed_catalog_ingestion",
    "pos_sales_compliance_daily.py": "pos_sales_compliance_daily",
}

AIRFLOW_AVAILABLE = importlib.util.find_spec("airflow") is not None


def _top_level_dag_files() -> list[Path]:
    return sorted(p for p in DAGS_DIR.glob("*.py") if p.is_file())


def _extract_dag_call_keywords(tree: ast.AST) -> dict[str, ast.expr]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            func_name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
            if func_name == "DAG":
                return {kw.arg: kw.value for kw in node.keywords if kw.arg is not None}
    return {}


def test_expected_dag_files_exist_and_parse_cleanly() -> None:
    dag_files = {p.name: p for p in _top_level_dag_files()}
    assert set(dag_files.keys()) == set(EXPECTED_DAG_FILES.keys())

    for filename, expected_dag_id in EXPECTED_DAG_FILES.items():
        source = dag_files[filename].read_text(encoding="utf-8")
        tree = ast.parse(source, filename=filename)
        keywords = _extract_dag_call_keywords(tree)

        assert "dag_id" in keywords, f"{filename} must define dag_id"
        assert ast.literal_eval(keywords["dag_id"]) == expected_dag_id

        assert "tags" in keywords, f"{filename} must define tags"
        tags = ast.literal_eval(keywords["tags"])
        assert isinstance(tags, list) and "fabric" in tags

        assert "max_active_runs" in keywords
        assert ast.literal_eval(keywords["max_active_runs"]) == 1

        assert "DbtTaskGroup" in source, f"{filename} must use Astronomer Cosmos DbtTaskGroup"
        assert "gcp-sa.json" not in source, f"{filename} must not reference legacy GCP credentials"
        assert "GCSToBigQueryOperator" not in source, f"{filename} must not reference GCP operators"


def test_airflowignore_excludes_common_helpers() -> None:
    airflowignore = DAGS_DIR / ".airflowignore"
    assert airflowignore.is_file()
    entries = {line.strip() for line in airflowignore.read_text(encoding="utf-8").splitlines()}
    assert "common/" in entries


def test_cmed_dag_uses_onelake_and_fabric_loader() -> None:
    source = (DAGS_DIR / "cmed_catalog_ingestion.py").read_text(encoding="utf-8")
    assert "fetch_cmed_csv_with_metadata" in source
    assert "upload_dataframe_parquet_to_onelake" in source
    assert "load_cmed_competence_to_bronze" in source


def test_daily_dag_uses_onelake_sensor_and_fabric_idempotent_loader() -> None:
    source = (DAGS_DIR / "pos_sales_compliance_daily.py").read_text(encoding="utf-8")
    assert "@task.sensor" in source
    assert 'mode="reschedule"' in source
    assert "onelake_file_exists" in source
    assert "load_daily_sales_to_bronze" in source


@pytest.mark.skipif(
    not AIRFLOW_AVAILABLE,
    reason="Airflow runtime not installed locally (validated in Docker Airflow 3.4.1 container).",
)
def test_dagbag_loads_without_import_errors_or_cycles() -> None:
    from airflow.models import DagBag

    dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)

    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
    assert set(dagbag.dags.keys()) == set(EXPECTED_DAG_FILES.values())

    for dag_id, dag in dagbag.dags.items():
        assert dag.tags, f"DAG '{dag_id}' must define tags"
        assert dag.default_args.get("owner") == "data-engineering"
        assert dag.max_active_runs == 1
        assert len(dag.tasks) > 0

    cmed_tasks = set(dagbag.dags["cmed_catalog_ingestion"].task_ids)
    assert "prepare_cmed_bronze_object" in cmed_tasks
    assert "load_cmed_to_fabric_bronze" in cmed_tasks
    assert any(task_id.startswith("dbt_cmed_scd2.") for task_id in cmed_tasks)

    sales_tasks = set(dagbag.dags["pos_sales_compliance_daily"].task_ids)
    assert "wait_for_daily_sales_file" in sales_tasks
    assert "load_daily_sales_to_fabric_bronze" in sales_tasks
    assert any(task_id.startswith("dbt_sales_compliance.") for task_id in sales_tasks)
