"""Extract the last minute of bookings from Postgres and aggregate them with Spark.

1. read_bookings_from_postgres: parameterized query over a one-minute window -> CSV
2. wait_for_listings_file:      FileSensor on the monthly listings snapshot
3. process_listings_and_bookings: spark-submit join + count per listing
"""

import csv
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, get_current_context, task

DATA_DIR = os.environ.get("PIPELINE_DATA_DIR", "/tmp/data")
SPARK_APP = str(Path(__file__).resolve().parents[1] / "jobs" / "bookings_per_listing.py")
RUN_DATE = "dag_run.run_after"

FIELDNAMES = ["booking_id", "listing_id", "user_id", "booking_time", "status"]

QUERY = """
    SELECT booking_id, listing_id, user_id, booking_time, status
    FROM bookings
    WHERE booking_time >= %(start)s
      AND booking_time < %(end)s
"""


@dag(
    "bookings_postgres_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    description="Read bookings from Postgres and count bookings per listing with Spark",
    tags=["spark", "postgres"],
)
def bookings_postgres_pipeline():

    @task
    def read_bookings_from_postgres():
        run_date = get_current_context()["dag_run"].run_after
        file_path = f"{DATA_DIR}/bookings/{run_date.strftime('%Y-%m-%d_%H-%M')}/bookings.csv"

        # run_after is the moment the run fires, so read the minute that has just closed.
        # Timestamps in the bookings table are stored in UTC.
        end = run_date.replace(second=0, microsecond=0, tzinfo=None)
        start = end - timedelta(minutes=1)

        pg_hook = PostgresHook(postgres_conn_id="postgres_bookings")
        records = pg_hook.get_records(QUERY, parameters={"start": start, "end": end})
        print(f"Read {len(records)} from Postgres")

        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        with open(file_path, "w", newline="") as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=FIELDNAMES)
            writer.writeheader()
            for booking_id, listing_id, user_id, booking_time, status in records:
                writer.writerow({
                    "booking_id": booking_id,
                    "listing_id": listing_id,
                    "user_id": user_id,
                    "booking_time": booking_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "status": status,
                })

        print(f"Generated bookings data written to {file_path}")

    wait_for_listings_file = FileSensor(
        task_id="wait_for_listings_file",
        fs_conn_id="local_fs",
        filepath=f"{DATA_DIR}/listings/{{{{ {RUN_DATE}.strftime('%Y-%m') }}}}/listings.csv.gz",
        poke_interval=30,
        timeout=600,
        mode="reschedule",  # frees the worker slot between pokes
    )

    spark_job = SparkSubmitOperator(
        task_id="process_listings_and_bookings",
        application=SPARK_APP,
        name="listings_bookings_join",
        application_args=[
            "--listings_file", f"{DATA_DIR}/listings/{{{{ {RUN_DATE}.strftime('%Y-%m') }}}}/listings.csv.gz",
            "--bookings_file", f"{DATA_DIR}/bookings/{{{{ {RUN_DATE}.strftime('%Y-%m-%d_%H-%M') }}}}/bookings.csv",
            "--output_path", f"{DATA_DIR}/bookings_per_listing/{{{{ {RUN_DATE}.strftime('%Y-%m-%d_%H-%M') }}}}",
        ],
        conn_id="spark_booking",
    )

    read_bookings_from_postgres() >> spark_job
    wait_for_listings_file >> spark_job


bookings_postgres_pipeline_dag = bookings_postgres_pipeline()
