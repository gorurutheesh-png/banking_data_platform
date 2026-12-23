import logging
import os
import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from airflow.providers.apache.beam.operators.beam import BeamRunPythonPipelineOperator
from airflow.providers.apache.beam.hooks.beam import BeamRunnerType

# =====================================
# CONFIGURATION
# =====================================

PROJECT_ID = 'dev-banking-2026-517204'
REGION = 'us-east1'

TEMP_LOCATION = 'gs://banking-temp-devv-bkt/temp/'
STAGING_LOCATION = 'gs://banking-temp-devv-bkt/staging'

composer_bucket = os.environ.get("GCS_BUCKET")

if not composer_bucket:
    raise ValueError("GCS_BUCKET environment variable is not configured")

logging.info("COMPOSER_BUCKET = %s", composer_bucket)

GCS_PYTHON_SCRIPT = (
    f"gs://{composer_bucket}/data/dataflow/cloudsql_cdc_pipeline.py"
)

logging.info("GCS_PYTHON_SCRIPT = %s", GCS_PYTHON_SCRIPT)

DEFAULT_ARGS = {
    "owner": "data-engineering"
}

# =====================================
# DAG DEFINITION
# =====================================

with DAG(
    dag_id="banking_ingestion_dag",
    description="Cloud SQL -> GCS CDC using Apache Beam on Dataflow",
    start_date=pendulum.today("UTC").add(days=-1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["banking", "cdc", "dataflow"]
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    run_dataflow = BeamRunPythonPipelineOperator(
        task_id="cloudsql_cdc_dataflow_job",

        runner=BeamRunnerType.DataflowRunner,

        py_file=GCS_PYTHON_SCRIPT,

        py_interpreter="python3",

        py_system_site_packages=False,

        py_options=[],

        py_requirements=None,

        pipeline_options={
            "tempLocation": TEMP_LOCATION,
            "stagingLocation": STAGING_LOCATION
        },

        dataflow_config={
            "project_id": PROJECT_ID,
            "location": REGION,
            "job_name": "cloudsql-cdc-{{ ds_nodash }}"
        }
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> run_dataflow >> end