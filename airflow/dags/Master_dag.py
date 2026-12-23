import pendulum

from airflow import DAG
from airflow.decorators import task

from airflow.providers.standard.operators.empty import EmptyOperator

from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator
)

# ==========================
# CONFIGURATION
# ==========================

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 0,
    "email_on_failure": True
}

# ==========================
# MASTER DAG
# ==========================

with DAG(

    dag_id="banking-master-dag",

    description="Master DAG orchestrating Banking Data Platform",

    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),

    schedule="@once",

    catchup=False,

    max_active_runs=1,

    default_args=DEFAULT_ARGS,

    tags=['banking', 'master', 'orchestration']

) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    # =================================
    # TRIGGER INGESTION DAG
    # =================================

    trigger_ingestion = TriggerDagRunOperator(

        task_id="trigger_ingestion_dag",

        trigger_dag_id="banking_ingestion_dag",

        wait_for_completion=True,

        poke_interval=30,

        allowed_states=["success"],

        failed_states=["failed"],

        deferrable=True
    )

    # =================================
    # TRIGGER BRONZE DAG
    # =================================

    trigger_bronze = TriggerDagRunOperator(

        task_id="trigger_bronze_dag",

        trigger_dag_id="building_bronze_dag",

        wait_for_completion=True,

        poke_interval=30,

        allowed_states=["success"],

        failed_states=["failed"],

        deferrable=True
    )

    # =================================
    # TRIGGER SILVER DAG
    # =================================

    trigger_silver = TriggerDagRunOperator(

        task_id="trigger_silver_dag",

        trigger_dag_id="banking_silver_dag",

        wait_for_completion=True,

        poke_interval=30,

        allowed_states=["success"],

        failed_states=["failed"],

        deferrable=True
    )

    # =================================
    # TRIGGER GOLD DAG
    # =================================

    trigger_gold = TriggerDagRunOperator(

        task_id="trigger_gold_dag",

        trigger_dag_id="banking_gold_dag",

        wait_for_completion=True,

        poke_interval=30,

        allowed_states=["success"],

        failed_states=["failed"],

        deferrable=True
    )

    end = EmptyOperator(
        task_id="end"
    )

    # =================================
    # WORKFLOW DEPENDENCIES
    # =================================

    start >> trigger_ingestion >> trigger_bronze >> trigger_silver >> trigger_gold >> end