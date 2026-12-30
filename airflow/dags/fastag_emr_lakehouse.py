"""Airflow locally orchestrates short-lived EMR Spark jobs."""
from __future__ import annotations

import os
from datetime import timedelta
import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from fastag_emr_utils import (
    create_emr_cluster,
    run_emr_step,
    terminate_emr_cluster,
    upload_artifacts,
)

PROJECT_DIR = os.getenv("FASTAG_PROJECT_DIR", ".")

with DAG(
    dag_id="fastag_emr_ingestion",
    description="Locally orchestrated, ephemeral EMR Structured Streaming micro-batch",
    start_date=pendulum.datetime(2026, 11, 17, tz="Asia/Kolkata"),
    schedule=None,  # First execute manually; later consider an hourly schedule.
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 0},
    dagrun_timeout=timedelta(hours=3),
    tags=["fastag", "confluent", "emr", "iceberg", "learning"],
) as ingestion_dag:
    # upload = PythonOperator(
    #     task_id="upload_spark_artifacts_to_s3",
    #     python_callable=upload_artifacts,
    # )
    create = PythonOperator(
        task_id="create_emr_cluster",
        python_callable=create_emr_cluster,
        execution_timeout=timedelta(minutes=45),
    )
    process = PythonOperator(
        task_id="run_structured_streaming_available_now",
        python_callable=run_emr_step,
        op_kwargs={"script_name": "spark_stream.py", "script_args": ["--available-now"]},
        execution_timeout=timedelta(hours=2),
    )
    terminate = PythonOperator(
        task_id="terminate_emr_cluster",
        python_callable=terminate_emr_cluster,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    create >> process >> terminate

with DAG(
    dag_id="fastag_emr_iceberg_maintenance",
    description="Manual EMR compaction and snapshot expiry; run while ingestion is paused",
    start_date=pendulum.datetime(2026, 11, 17, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 0},
    dagrun_timeout=timedelta(hours=3),
    tags=["fastag", "emr", "iceberg", "maintenance"],
) as maintenance_dag:
    upload_maintenance = PythonOperator(
        task_id="upload_spark_artifacts_to_s3",
        python_callable=upload_artifacts,
    )
    create_maintenance = PythonOperator(
        task_id="create_emr_cluster",
        python_callable=create_emr_cluster,
        execution_timeout=timedelta(minutes=45),
    )
    compact = PythonOperator(
        task_id="compact_and_expire_iceberg_snapshots",
        python_callable=run_emr_step,
        op_kwargs={"script_name": "maintenance.py", "script_args": ["--compact", "--expire-days", "7"]},
        execution_timeout=timedelta(hours=2),
    )
    terminate_maintenance = PythonOperator(
        task_id="terminate_emr_cluster",
        python_callable=terminate_emr_cluster,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    upload_maintenance >> create_maintenance >> compact >> terminate_maintenance


with DAG(
    dag_id="fastag_emr_continuous_30m_demo",
    description="Optional 30-minute continuous Structured Streaming test; incurs EMR runtime while active",
    start_date=pendulum.datetime(2026, 11, 17, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 0},
    dagrun_timeout=timedelta(hours=2),
    tags=["fastag", "confluent", "emr", "streaming-demo", "cost-controlled"],
) as continuous_demo_dag:
    upload_continuous = PythonOperator(
        task_id="upload_spark_artifacts_to_s3",
        python_callable=upload_artifacts,
    )
    create_continuous = PythonOperator(
        task_id="create_emr_cluster",
        python_callable=create_emr_cluster,
        execution_timeout=timedelta(minutes=45),
    )
    stream_for_30m = PythonOperator(
        task_id="run_continuous_stream_for_30_minutes",
        python_callable=run_emr_step,
        op_kwargs={
            "script_name": "spark_stream.py",
            "script_args": ["--run-for-seconds", "1800"],
            "timeout_seconds": 2700,
        },
        execution_timeout=timedelta(minutes=50),
    )
    terminate_continuous = PythonOperator(
        task_id="terminate_emr_cluster",
        python_callable=terminate_emr_cluster,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    upload_continuous >> create_continuous >> stream_for_30m >> terminate_continuous
