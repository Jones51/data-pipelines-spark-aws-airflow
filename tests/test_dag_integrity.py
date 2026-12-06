"""DAG integrity tests: every file in dags/ imports cleanly and defines the expected DAGs."""

import importlib.util
from pathlib import Path

import pytest
from airflow.sdk import DAG

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_FILES = sorted(DAGS_DIR.glob("*.py"))

EXPECTED = {
    "average_page_visits": {"produce_page_visits_data", "process_page_visits_data"},
    "bookings_spark_pipeline": {"generate_bookings", "process_listings_and_bookings"},
    "bookings_postgres_pipeline": {
        "read_bookings_from_postgres",
        "wait_for_listings_file",
        "process_listings_and_bookings",
    },
}


def load_module(path: Path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def collect_dags():
    dags = {}
    for path in DAG_FILES:
        module = load_module(path)
        for value in vars(module).values():
            if isinstance(value, DAG):
                assert value.dag_id not in dags, f"duplicate dag_id {value.dag_id}"
                dags[value.dag_id] = value
    return dags


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_dag_file_imports(path):
    load_module(path)


def test_expected_dags_and_tasks():
    dags = collect_dags()
    assert set(dags) == set(EXPECTED)
    for dag_id, task_ids in EXPECTED.items():
        assert set(dags[dag_id].task_ids) == task_ids


def test_spark_dags_point_to_existing_job():
    for dag in collect_dags().values():
        for task in dag.tasks:
            application = getattr(task, "application", None)
            if application:
                assert Path(application).is_file(), f"{dag.dag_id}.{task.task_id}: {application} not found"
