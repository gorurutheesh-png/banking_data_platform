import os
import logging

from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule

from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocStartClusterOperator,
    DataprocStopClusterOperator,
    DataprocSubmitJobOperator
)

# ======================
# CONFIGURATION
# ======================

PROJECT_ID = 'dev-banking-2026-517204'
REGION = 'us-central1'

CLUSTER_NAME = 'banking-cluster'

CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "n2-standard-4",
        "disk_config": {
            "boot_disk_type": "pd-standard",
            "boot_disk_size_gb": 200
        }
    },

    "worker_config": {
        "num_instances": 0,
        "machine_type_uri": "n2-standard-4",
        "disk_config": {
            "boot_disk_type": "pd-standard",
            "boot_disk_size_gb": 200
        }
    },

    "software_config": {
        "image_version": "2.3-debian12",
        "properties": {
            "dataproc:dataproc.allow.zero.workers": "true"
        }
    },

    "endpoint_config": {
        "enable_http_port_access": True
    }
}

# Composer bucket
composer_bucket = os.environ.get("GCS_BUCKET")

if not composer_bucket:
    raise ValueError("GCS_BUCKET environment variable is not configured")

PYSPARK_MAIN = (
    f"gs://{composer_bucket}/data/dataproc/bronze_gcs_to_bq.py"
)

logging.info("PYSPARK_MAIN = %s", PYSPARK_MAIN)

DEFAULT_ARGS = {
    "owner": "data_engineering"
}

# ======================
# DATAPROC JOB CONFIG
# ======================

job_spec = {
    "reference": {
        "project_id": PROJECT_ID
    },
    "placement": {
        "cluster_name": CLUSTER_NAME
    },
    "pyspark_job": {
        "main_python_file_uri": PYSPARK_MAIN
    }
}

# ======================
# DAG DEFINITION
# ======================

with DAG(
    dag_id="banking_bronze_dag",
    description="Start Dataproc cluster and run PySpark ingestion",
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=['dataproc', 'pyspark', 'gcs', 'bigquery']
) as dag:
    create_cluster = DataprocCreateClusterOperator(
    task_id='create_dataproc_cluster',
    project_id=PROJECT_ID,
    region=REGION,
    cluster_name=CLUSTER_NAME,
    cluster_config=CLUSTER_CONFIG,
    use_if_exists=True
    )

    start_cluster = DataprocStartClusterOperator(
        task_id="start_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME
    )

    run_job = DataprocSubmitJobOperator(
        task_id="submit_pyspark_job",
        job=job_spec,
        region=REGION,
        project_id=PROJECT_ID
    )

    stop_cluster = DataprocStopClusterOperator(
        task_id="stop_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule=TriggerRule.ALL_DONE
    )

    create_cluster >> start_cluster >> run_job >> stop_cluster
    