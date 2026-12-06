"""Produce synthetic page-visit data and compute the average number of visits.

A minimal two-task TaskFlow DAG: the first task writes a JSON file per run,
the second reads it back and logs the average.
"""

import json
import os
import random
from datetime import datetime

from airflow.sdk import dag, get_current_context, task

DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", "/tmp/data")


@dag(
    "average_page_visits",
    start_date=datetime(2025, 1, 1),
    schedule="0 0 1 * *",  # 00:00 UTC on the first day of every month
    catchup=False,
    tags=["example"],
)
def average_page_visits():

    def get_data_path():
        context = get_current_context()
        # logical_date is empty on manually triggered runs; run_after is always set.
        run_date = context.get("logical_date") or context["dag_run"].run_after
        return f"{DATA_DIR}/page_visits/{run_date.strftime('%Y-%m-%d_%H%M')}.json"

    @task
    def produce_page_visits_data():
        page_visits = [
            {"id": 1, "name": "Cozy Apartment", "price": 120, "page_visits": random.randint(0, 50)},
            {"id": 2, "name": "Luxury Condo", "price": 300, "page_visits": random.randint(0, 50)},
            {"id": 3, "name": "Modern Studio", "price": 180, "page_visits": random.randint(0, 50)},
            {"id": 4, "name": "Charming Loft", "price": 150, "page_visits": random.randint(0, 50)},
            {"id": 5, "name": "Spacious Villa", "price": 400, "page_visits": random.randint(0, 50)},
        ]
        file_path = get_data_path()
        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with open(file_path, "w") as f:
            json.dump(page_visits, f)

        print(f"Written to file: {file_path}")

    @task
    def process_page_visits_data():
        with open(get_data_path()) as f:
            page_visits = json.load(f)

        average = sum(p["page_visits"] for p in page_visits) / len(page_visits)
        print(f"Average number of page visits {average}")

    produce_page_visits_data() >> process_page_visits_data()


average_page_visits_dag = average_page_visits()
