# Inside Airbnb Data Pipelines (v1) — PySpark, AWS Glue and Airflow

[![ci](https://github.com/Jones51/data-pipelines-spark-aws-airflow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Jones51/data-pipelines-spark-aws-airflow/actions/workflows/ci.yml)
![Spark](https://img.shields.io/badge/Apache_Spark-4.x-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-S3_·_Glue_·_Athena-232F3E?logo=amazonwebservices&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)

```mermaid
flowchart LR
    subgraph LOCAL["Local · PySpark"]
        CSV[("Inside Airbnb<br/>listings · reviews")] --> NB["Notebooks<br/>read · clean · aggregate · Spark SQL"]
    end

    subgraph AWS["AWS data lake"]
        RAW[("S3<br/>listings/ · reviews/<br/>date=YYYY-MM")] --> GLUE["Glue Spark job<br/>reviews_per_listing"]
        GLUE --> CURATED[("S3<br/>reviews_per_listing/<br/>date=YYYY-MM")]
        CURATED --> CRAWLER["Glue Crawler"] --> CATALOG["Data Catalog<br/>rental_db"] --> ATHENA["Athena"]
    end

    subgraph ORCH["Orchestration · Airflow 3"]
        PG[("Postgres<br/>bookings")] --> DAG["DAG<br/>bookings_postgres_pipeline"]
        DAG --> SUBMIT["spark-submit<br/>bookings_per_listing"] --> OUT[("bookings per listing")]
    end
```

Batch pipelines over the [Inside Airbnb](https://insideairbnb.com/get-the-data/) London dataset, built in three layers:

- **PySpark** processing of the raw listings and reviews files: schema inspection, cleaning, filtering, aggregations, joins and Spark SQL
- **AWS data lake**: a Glue Spark job reads monthly partitions from S3, writes a curated, partitioned table, a crawler registers it in the Glue Data Catalog and Athena queries it
- **Apache Airflow 3** orchestration: TaskFlow DAGs that extract bookings from Postgres, wait for the monthly listings snapshot with a sensor and run the Spark aggregation with `spark-submit`

> **v1 of this pipeline.** v1 runs Spark locally and on AWS Glue, and Airflow locally. v2 will move the whole flow to AWS, with Airflow orchestrating the cloud jobs end to end ([Roadmap](#%EF%B8%8F-roadmap-v2)).

## 🎯 Business problem

A short-term rental platform publishes a monthly snapshot of its listings and reviews, and receives a continuous stream of bookings. The questions are which listings attract the most reviews each month, and how many bookings each listing receives, minute by minute, enriched with the listing's name and price. The raw files are large, multi-line CSVs (the reviews file alone is ~700 MB uncompressed), so the processing runs on Spark.

## 🧰 What I built

| What I built | How | Where to look |
| --- | --- | --- |
| **Spark processing** | DataFrame API and Spark SQL over multi-line CSVs: schema inspection, price parsing with `regexp_replace`, filters, `distinct`, `groupBy`/`agg`, joins | [`notebooks/`](notebooks/) |
| **Glue Spark job** | `reviews_per_listing`: joins monthly listings and reviews from S3 and writes an idempotent (`overwrite`) monthly partition | [`jobs/reviews_per_listing.py`](jobs/reviews_per_listing.py) |
| **Data lake on S3** | Hive-style `date=YYYY-MM` partitions for raw and curated data, job script under `apps/`, Glue logs under `logs/` | [AWS data lake](#%EF%B8%8F-aws-data-lake) |
| **Catalog + SQL** | Glue Crawler → Data Catalog (`rental_db.reviews_per_listing`, partitioned by `date`) → Athena | [AWS data lake](#%EF%B8%8F-aws-data-lake) |
| **Storage cost control** | S3 lifecycle rule expires Athena query results after 7 days | [screenshot](img/aws-s3-lifecycle-athena-results.png) |
| **Airflow DAGs** | TaskFlow API, `SparkSubmitOperator`, `PostgresHook`, `FileSensor` in `reschedule` mode, templated paths per run | [`dags/`](dags/) |
| **Postgres source** | Docker Compose with credentials from an untracked `.env`, bound to `127.0.0.1`, schema created on first start | [`docker/`](docker/) · [`sql/`](sql/) |
| **CI** | `ruff` lint + DAG integrity tests (every DAG imports, expected tasks, Spark job paths exist) on every push and PR | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) · [`tests/`](tests/) |

---

## ⚡ Spark processing

The notebooks run against the local Inside Airbnb files with a `local[*]` Spark session. The files contain quoted, multi-line text fields, so every read uses the same options:

```python
listings = spark.read.csv(
    "../data/listings.csv.gz",
    header=True, inferSchema=True,
    sep=",", quote='"', escape='"',
    multiLine=True, mode="PERMISSIVE",
)
```

| Notebook | Covers |
| --- | --- |
| [`01_spark_setup`](notebooks/01_spark_setup.ipynb) | local Spark session check |
| [`02_reading_data`](notebooks/02_reading_data.ipynb) | reading multi-line CSVs, inspecting the inferred schema |
| [`03_transformations`](notebooks/03_transformations.ipynb) | `select`, `filter`, `dropna`, parsing `"$1,234.00"` prices into floats, column and SQL-string filters, `distinct`, writing CSV output |
| [`04_aggregations_and_joins`](notebooks/04_aggregations_and_joins.ipynb) | `groupBy` + `count`/`avg`, ordering, joining listings with reviews, reviews per listing |
| [`05_spark_sql`](notebooks/05_spark_sql.ipynb) | temp views and the same aggregations in Spark SQL |

---

## ☁️ AWS data lake

```mermaid
flowchart LR
    subgraph S3["S3 bucket"]
        L["listings/date=YYYY-MM/"]
        R["reviews/date=YYYY-MM/"]
        APP["apps/reviews_per_listing.py"]
        OUT["reviews_per_listing/date=YYYY-MM/"]
        AR["athena-results/<br/>expires after 7 days"]
    end
    L --> JOB["Glue Spark job<br/>(IAM role, no access keys)"]
    R --> JOB
    APP -. script .-> JOB
    JOB --> OUT
    OUT --> CR["Glue Crawler"] --> DB["Data Catalog<br/>rental_db.reviews_per_listing"]
    DB --> ATH["Athena"] --> AR
```

Raw files land in S3 under one prefix per dataset and one Hive-style partition per monthly snapshot. The Glue job receives the paths as job arguments, so the same script processes any month:

```json
{
    "--listings": "s3://<your-bucket>/listings/date=2026-03/2026-03-listings.csv.gz",
    "--reviews":  "s3://<your-bucket>/reviews/date=2026-03/2026-03-reviews.csv.gz",
    "--output":   "s3://<your-bucket>/reviews_per_listing/date=2026-03/"
}
```

The script uses `parse_known_args()` so the extra arguments Glue injects (`--JOB_NAME` and others) do not break it, and writes with `mode("overwrite")` so re-running a month replaces its partition instead of failing.

| Bucket layout | Glue Spark job |
| --- | --- |
| ![S3 bucket with apps, listings, logs, reviews and reviews_per_listing prefixes](img/aws-s3-bucket-layout.png) | ![Glue Studio with the reviews-per-listing Glue ETL job](img/aws-glue-spark-job.png) |

A crawler with its own service role scans the curated prefix and registers the table in the Data Catalog, with `date` detected as the partition key:

![Glue crawler reviews-per-listings-crawler writing to the rental_db database](img/aws-glue-crawler.png)

![Data Catalog table reviews_per_listing: id, name, num_reviews and the date partition](img/aws-glue-data-catalog.png)

The table is then queryable from Athena, for example the most-reviewed listings of a month:

```sql
SELECT id, name, num_reviews
FROM rental_db.reviews_per_listing
WHERE date = '2026-03'
ORDER BY num_reviews DESC
LIMIT 10;
```

Athena writes every result set to `athena-results/`; a lifecycle rule expires those objects after 7 days so query output does not accumulate storage cost.

---

## 🌀 Airflow orchestration

Three TaskFlow DAGs, each adding one concept on top of the previous one:

| DAG | Schedule | Tasks | Shows |
| --- | --- | --- | --- |
| [`average_page_visits`](dags/average_page_visits.py) | monthly, 1st at 00:00 UTC | produce → process | TaskFlow API, per-run file paths from the run context |
| [`bookings_spark_pipeline`](dags/bookings_per_listing.py) | every minute | generate bookings → `spark-submit` | `SparkSubmitOperator`, Jinja-templated arguments |
| [`bookings_postgres_pipeline`](dags/bookings_per_listing_postgres.py) | every minute | Postgres extract + listings sensor → `spark-submit` | `PostgresHook`, `FileSensor`, fan-in dependencies |

```mermaid
flowchart LR
    A["read_bookings_from_postgres<br/>PostgresHook · last closed minute → CSV"] --> C["process_listings_and_bookings<br/>SparkSubmitOperator"]
    B["wait_for_listings_file<br/>FileSensor · monthly snapshot"] --> C
    C --> D[("bookings_per_listing/<br/>YYYY-MM-DD_HH-MM/")]
```

`bookings_postgres_pipeline` reads the bookings of the minute that has just closed with a **parameterized** query, waits for the month's listings snapshot (the sensor runs in `reschedule` mode, so it frees its worker slot between checks) and joins both in Spark ([`jobs/bookings_per_listing.py`](jobs/bookings_per_listing.py)) to count bookings per listing with its name and price.

![Airflow 3 DAG list with the three DAGs and their latest successful runs](img/airflow-dags.png)

![average_page_visits run history in the Airflow 3 UI](img/airflow-dag-average-page-visits.png)

**Airflow 3 notes**, for anyone porting Airflow 2 DAGs:

| Airflow 2 | Airflow 3 (this repo) |
| --- | --- |
| `from airflow.decorators import dag, task` | `from airflow.sdk import dag, task, get_current_context` |
| `from airflow.sensors.filesystem import FileSensor` | `from airflow.providers.standard.sensors.filesystem import FileSensor` |
| `schedule_interval=` | `schedule=` |
| `execution_date` (start of the previous interval) | `dag_run.run_after` (when the run fires; `logical_date` is empty on manual runs) |
| `airflow users create` | the default Simple Auth Manager generates the admin password |
| `airflow webserver` | `airflow api-server` (or `airflow standalone`) |

Because `run_after` is the moment the run fires, the Postgres extract reads the window `[run_after − 1 min, run_after)`, the minute that has just closed.

---

## 🔐 Security and configuration

- **No credentials in the repository.** Postgres credentials live in `docker/.env` (gitignored); [`docker/.env.example`](docker/.env.example) documents the variables. Compose refuses to start without them.
- **Airflow connections** are created from environment variables into Airflow's metadata database, never written to DAG code.
- **Postgres is bound to `127.0.0.1`**, not exposed to the network.
- **Parameterized SQL** in the extract task: values are passed to the driver, not formatted into the query string.
- **AWS access through IAM roles**: the Glue job and the crawler run with service roles; no access keys are used or stored. Job arguments are kept as a template with a `<your-bucket>` placeholder; `aws/glue/job-args.json` is gitignored.
- **Screenshots** have account identifiers removed.

---

## 💻 Run it yourself

You need [uv](https://docs.astral.sh/uv/), Java 17, Docker and the London files from [Inside Airbnb](https://insideairbnb.com/get-the-data/) (`listings.csv.gz`, `reviews.csv.gz`) in `data/`.

### Spark notebooks

```bash
uv sync
uv run jupyter lab
```

On Windows, Spark also needs `winutils.exe` and `hadoop.dll` in `%HADOOP_HOME%\bin` to write files.

### Airflow DAGs

Airflow runs on Linux and macOS; on Windows, use **WSL2**.

```bash
uv sync
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Postgres: set your own password in docker/.env first
cp docker/.env.example docker/.env
docker compose -f docker/docker-compose.yaml up -d

# Connections, reading the credentials from docker/.env
set -a; . docker/.env; set +a
uv run airflow connections add postgres_bookings --conn-type postgres \
    --conn-host localhost --conn-port 5432 --conn-schema "$POSTGRES_DB" \
    --conn-login "$POSTGRES_USER" --conn-password "$POSTGRES_PASSWORD"
uv run airflow connections add spark_booking --conn-type spark \
    --conn-host local --conn-extra '{"deploy_mode": "client"}'
uv run airflow connections add local_fs --conn-type fs --conn-extra '{"path": "/"}'

# Monthly listings snapshot expected by the Spark task
mkdir -p /tmp/data/listings/$(date -u +%Y-%m)
cp data/listings.csv.gz /tmp/data/listings/$(date -u +%Y-%m)/

uv run airflow standalone   # UI on http://localhost:8080
```

`PIPELINE_DATA_DIR` changes the working directory used by the DAGs (default `/tmp/data`). Bookings in Postgres are expected in UTC.

To run a DAG once without the scheduler:

```bash
uv run airflow dags test bookings_postgres_pipeline
```

### AWS Glue job

1. Create an S3 bucket and upload the files to `listings/date=YYYY-MM/` and `reviews/date=YYYY-MM/`.
2. Upload [`jobs/reviews_per_listing.py`](jobs/reviews_per_listing.py) to `apps/` and create a Glue Spark job from it, with a Glue service role.
3. Copy [`aws/glue/job-args.example.json`](aws/glue/job-args.example.json) to `aws/glue/job-args.json`, set your bucket, and pass it as the job arguments.
4. Create a crawler over `reviews_per_listing/` into a `rental_db` database, run it and query the table from Athena.

### Checks

```bash
uv run ruff check .
uv run pytest
```

---

## 🗺️ Roadmap (v2)

v2 turns these pieces into one end-to-end pipeline on AWS:

- Airflow triggering the cloud jobs: S3 sensors for new monthly snapshots, Glue job and crawler operators
- Columnar storage (Parquet) for the curated layer instead of CSV
- Data quality checks between layers
- Infrastructure as code for the bucket, roles, Glue job and crawler
- CI that deploys the job scripts to S3

---

## 📁 Project layout

```text
.
├── .github/workflows/ci.yml   # ruff + DAG integrity tests
├── aws/glue/                  # Glue job arguments template
├── dags/                      # Airflow 3 DAGs
├── docker/                    # Postgres (Compose) + .env.example
├── img/                       # screenshots
├── jobs/                      # Spark jobs: Glue (reviews) and spark-submit (bookings)
├── notebooks/                 # PySpark exploration and transformations
├── sql/                       # Postgres schema
├── tests/                     # DAG integrity tests
└── data/                      # local datasets (gitignored)
```

---

Data: [Inside Airbnb](https://insideairbnb.com/), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The Airflow DAGs build on examples from the [ZTM Data Engineering repository](https://github.com/mushketyk/ztm-data-engineering).
