"""Generate synthetic bookings and count bookings per listing with Spark.

generate_bookings writes one CSV per run; a SparkSubmitOperator then joins it
with the monthly Inside Airbnb listings snapshot and writes the aggregate.
"""

import csv
import os
import random
from datetime import datetime
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import dag, get_current_context, task

DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", "/tmp/data")
SPARK_APP = str(Path(__file__).resolve().parents[1] / "jobs" / "bookings_per_listing.py")

# Jinja expression for the run timestamp. logical_date is empty on manual runs,
# while dag_run.run_after is always set (and equals logical_date on scheduled runs).
RUN_DATE = "dag_run.run_after"

LISTING_IDS = [13913, 17402, 24328, 33332, 116268, 117203, 127652, 127860]
FIELDNAMES = ["booking_id", "listing_id", "user_id", "booking_time", "status"]


@dag(
    "bookings_spark_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    description="Generate bookings and count bookings per listing with Spark",
    tags=["spark"],
)
def bookings_spark_pipeline():

    @task
    def generate_bookings():
        run_date = get_current_context()["dag_run"].run_after
        file_path = f"{DATA_DIR}/bookings/{run_date.strftime('%Y-%m-%d_%H%M')}/bookings.csv"

        bookings = [
            {
                "booking_id": random.randint(1000, 5000),
                "listing_id": random.choice(LISTING_IDS),
                "user_id": random.randint(1000, 5000),
                "booking_time": run_date.strftime("%Y-%m-%d %H:%M:%S"),
                "status": random.choice(["confirmed", "cancelled", "pending"]),
            }
            for _ in range(random.randint(30, 50))
        ]

        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        with open(file_path, "w", newline="") as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=FIELDNAMES)
            writer.writeheader()
            writer.writerows(bookings)

        print(f"Generated bookings data written to {file_path}")

    spark_job = SparkSubmitOperator(
        task_id="process_listings_and_bookings",
        application=SPARK_APP,
        name="listings_bookings_join",
        application_args=[
            "--listings_file", f"{DATA_DIR}/listings/{{{{ {RUN_DATE}.strftime('%Y-%m') }}}}/listings.csv.gz",
            "--bookings_file", f"{DATA_DIR}/bookings/{{{{ {RUN_DATE}.strftime('%Y-%m-%d_%H%M') }}}}/bookings.csv",
            "--output_path", f"{DATA_DIR}/bookings_per_listing/{{{{ {RUN_DATE}.strftime('%Y-%m-%d_%H%M') }}}}",
        ],
        conn_id="spark_booking",
    )

    generate_bookings() >> spark_job


bookings_spark_pipeline_dag = bookings_spark_pipeline()
