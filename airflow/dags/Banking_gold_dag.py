import os
import logging

import pendulum

from airflow import DAG
from airflow.decorators import task
from google.cloud import storage

from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator
)

# ===================
# CONFIGURATION
# ===================

PROJECT_ID = 'dev-banking-2026-517204'
BQ_LOCATION = 'US'

COMPOSER_BUCKET = os.environ.get("GCS_BUCKET")

if not COMPOSER_BUCKET:
    raise ValueError("GCS_BUCKET environment variable is not configured")

GOLD_SQL_PATH = (
    f"gs://{COMPOSER_BUCKET}/data/bigquery/gold/"
)

DEFAULT_ARGS = {
    "owner": "data-engineering"
}

# ===================
# HELPERS
# ===================

def read_sql_from_gcs(gcs_uri: str) -> str:

    client = storage.Client()

    bucket, blob_path = gcs_uri.replace("gs://", "").split("/", 1)

    return (
        client.bucket(bucket)
        .blob(blob_path)
        .download_as_text()
    )


def build_bq_config(sql_file):

    return {
        "query": {
            "query": read_sql_from_gcs(sql_file["gcs_path"]),
            "useLegacySql": False
        },

        "labels": {
            "layer": "gold",
            "domain": "banking",
            "env": "dev"
        }
    }


# ===================
# DAG
# ===================

with DAG(

    dag_id="banking_gold_dag",

    description="Silver to Gold (Business KPIs & Analytics) using BigQuery SQL",

    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    default_args=DEFAULT_ARGS,

    tags=["banking", "gold", "bigquery", "analytics"]

) as dag:

    # =====================================
    # DISCOVER GOLD SQL FILES
    # =====================================

    @task
    def discover_sql_files():

        client = storage.Client()

        bucket_name, prefix = (
            GOLD_SQL_PATH.replace("gs://", "").split("/", 1)
        )

        blobs = client.list_blobs(
            bucket_name,
            prefix=prefix
        )

        sql_files = []

        for blob in blobs:

            if blob.name.endswith(".sql"):

                sql_files.append({

                    "file": blob.name.split("/")[-1],

                    "gcs_path": f"gs://{bucket_name}/{blob.name}"

                })

        if not sql_files:

            raise ValueError("No SQL files found for gold layer")

        logging.info("Discovered %s Gold SQL files", len(sql_files))

        return sql_files

    sql_files = discover_sql_files()

    # =====================================
    # EXECUTE GOLD SQL
    # =====================================

    run_gold_sql = BigQueryInsertJobOperator.partial(

        task_id="run_gold_sql",

        project_id=PROJECT_ID,

        location=BQ_LOCATION

    ).expand(

        configuration=sql_files.map(build_bq_config)

    )

    # =====================================
    # TASK DEPENDENCY
    # =====================================

    sql_files >> run_gold_sql