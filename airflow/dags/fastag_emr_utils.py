"""Reusable Airflow helpers for ephemeral Amazon EMR on EC2 jobs."""
from __future__ import annotations

import os
import tempfile
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if not value:
        raise RuntimeError(f"Missing required Airflow environment variable: {name}")
    return value


def _session() -> boto3.Session:
    profile = os.getenv("AWS_PROFILE")
    region = os.getenv("AWS_REGION", "us-east-1")
    return boto3.Session(profile_name=profile or None, region_name=region)


def upload_artifacts(**context) -> str:
    """Upload the Spark entrypoints and a zip containing shared Python modules."""
    project_dir = Path(_env("FASTAG_PROJECT_DIR")).resolve()
    bucket = _env("S3_BUCKET")
    s3 = _session().client("s3")
    prefix = "jobs/fastag-lakehouse"

    with tempfile.NamedTemporaryFile(suffix=".zip") as tmp:
        with zipfile.ZipFile(tmp.name, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
            for source in (project_dir / "src").glob("*.py"):
                if source.name not in {"spark_common.py"}:
                    continue
                bundle.write(source, arcname=source.name)
        s3.upload_file(tmp.name, bucket, f"{prefix}/fastag_python_libs.zip")

    for entrypoint in ("spark_stream.py", "maintenance.py"):
        s3.upload_file(
            str(project_dir / "src" / entrypoint),
            bucket,
            f"{prefix}/{entrypoint}",
        )

    return f"s3://{bucket}/{prefix}/"


def _cluster_overrides() -> dict:
    region = os.getenv("AWS_REGION", "us-east-1")
    bucket = _env("S3_BUCKET")
    database = _env("GLUE_DATABASE")
    warehouse = _env("S3_WAREHOUSE")
    project = os.getenv("PROJECT_NAME", "fastag-lakehouse-lab")
    primary_type = os.getenv("EMR_PRIMARY_INSTANCE_TYPE", "m5.xlarge")
    core_type = os.getenv("EMR_CORE_INSTANCE_TYPE", "m5.xlarge")
    core_count = int(os.getenv("EMR_CORE_INSTANCE_COUNT", "2"))
    max_core_task_units = int(os.getenv("EMR_MAX_CORE_TASK_UNITS", "4"))

    spark_properties = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.glue_catalog": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.glue_catalog.type": "glue",
        "spark.sql.catalog.glue_catalog.warehouse": warehouse,
        "spark.sql.catalog.glue_catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.glue_catalog.glue.region": region,
        "spark.sql.defaultCatalog": "glue_catalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled": "true",
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.minExecutors": "1",
        "spark.dynamicAllocation.initialExecutors": "1",
        "spark.dynamicAllocation.maxExecutors": str(max_core_task_units),
        "spark.executor.cores": "2",
        "spark.executor.memory": "3g",
        "spark.executor.memoryOverhead": "1g",
        "spark.driver.cores": "1",
        "spark.driver.memory": "2g",
        "spark.driver.memoryOverhead": "1g",
        "spark.sql.iceberg.vectorization.enabled": "true",
    }

    return {
        "Name": f"{project}-emr-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}",
        "ReleaseLabel": os.getenv("EMR_RELEASE_LABEL", "emr-7.11.0"),
        "Applications": [{"Name": "Spark"}, {"Name": "AmazonCloudWatchAgent"}],
        "Configurations": [
            {"Classification": "iceberg-defaults", "Properties": {"iceberg.enabled": "true"}},
            {"Classification": "spark-defaults", "Properties": spark_properties},
        ],
        "Instances": {
            "Ec2SubnetId": _env("EMR_SUBNET_ID"),
            "InstanceGroups": [
                {"Name": "Primary", "Market": "ON_DEMAND", "InstanceRole": "MASTER", "InstanceType": primary_type, "InstanceCount": 1},
                {"Name": "Core", "Market": "ON_DEMAND", "InstanceRole": "CORE", "InstanceType": core_type, "InstanceCount": core_count},
            ],
            "KeepJobFlowAliveWhenNoSteps": True,
            "TerminationProtected": False,
        },
        "JobFlowRole": _env("EMR_INSTANCE_PROFILE"),
        "ServiceRole": _env("EMR_SERVICE_ROLE"),
        "AutoScalingRole": _env("EMR_AUTOSCALING_ROLE"),
        "LogUri": f"s3://{bucket}/emr-logs/",
        "EbsRootVolumeSize": 32,
        "StepConcurrencyLevel": 1,
        "AutoTerminationPolicy": {
            "IdleTimeout": int(os.getenv("EMR_IDLE_TIMEOUT_SECONDS", "900"))
        },
        "MonitoringConfiguration": {
            "CloudWatchLogConfiguration": {
                "Enabled": True,
                "LogGroupName": os.getenv("EMR_LOG_GROUP", f"/aws/emr/{project}"),
                "LogStreamNamePrefix": "fastag-lab",
                "LogTypes": {
                    "STEP_LOGS": ["STDOUT", "STDERR"],
                    "SPARK_DRIVER": ["STDOUT", "STDERR"],
                    "SPARK_EXECUTOR": ["STDOUT", "STDERR"],
                },
            }
        },
        "ManagedScalingPolicy": {
            "ComputeLimits": {
                "UnitType": "Instances",
                "MinimumCapacityUnits": core_count,
                "MaximumCapacityUnits": max_core_task_units,
                "MaximumOnDemandCapacityUnits": max_core_task_units,
                "MaximumCoreCapacityUnits": max_core_task_units,
            }
        },
        "Tags": [
            # Required by the scoped AmazonEMRServicePolicy_v2 policy attached
            # to the EMR service role.
            {"Key": "for-use-with-amazon-emr-managed-policies", "Value": "true"},
            {"Key": "Project", "Value": project},
            {"Key": "Purpose", "Value": "learning-lab"},
            {"Key": "AutoCleanup", "Value": "airflow"},
        ],
        "VisibleToAllUsers": True,
    }


def create_emr_cluster(**context) -> str:
    session = _session()
    emr = session.client("emr")
    response = emr.run_job_flow(**_cluster_overrides())
    cluster_id = response["JobFlowId"]
    context["ti"].xcom_push(key="emr_cluster_id", value=cluster_id)

    # Ensure cluster is ready before adding the Spark step.
    waiter = emr.get_waiter("cluster_running")
    waiter.wait(
        ClusterId=cluster_id,
        WaiterConfig={"Delay": 30, "MaxAttempts": 60},
    )
    return cluster_id


def run_emr_step(script_name: str, script_args: list[str] | None = None, **context) -> str:
    """Submit one bounded Spark application and wait for its EMR step to finish."""
    ti = context["ti"]
    cluster_id = ti.xcom_pull(task_ids="create_emr_cluster", key="return_value")
    bucket = _env("S3_BUCKET")
    topic = os.getenv("KAFKA_TOPIC", "fastag.transactions")
    prefix = f"s3://{bucket}/jobs/fastag-lakehouse"
    python_libs_s3 = f"{prefix}/fastag_python_libs.zip"
    spark_script_s3 = f"{prefix}/{script_name}"
    run_id = str(context.get("run_id", "manual-run")).replace("/", "_")[:180]
    SPARK_KAFKA_PACKAGE = ("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6")

    env_values = {
        "EMR_MODE": "true",
        "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
        "S3_WAREHOUSE": _env("S3_WAREHOUSE"),
        "GLUE_DATABASE": _env("GLUE_DATABASE"),
        "CONFLUENT_SECRET_ID": _env("CONFLUENT_SECRET_ID"),
        "KAFKA_TOPIC": topic,
        "KAFKA_CLUSTER_LABEL": os.getenv("KAFKA_CLUSTER_LABEL", "fastag-kafka"),
        "CHECKPOINT_DIR": _env("CHECKPOINT_DIR"),
        "MAX_OFFSETS_PER_TRIGGER": os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000"),
        "SPARK_SHUFFLE_PARTITIONS": os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"),
        "ENABLE_CLOUDWATCH_METRICS": os.getenv("ENABLE_CLOUDWATCH_METRICS", "true"),
        "CLOUDWATCH_NAMESPACE": os.getenv("CLOUDWATCH_NAMESPACE", "FASTag/LakehouseLab"),
        "PIPELINE_RUN_ID": run_id,
        "GIT_COMMIT_SHA": os.getenv("GIT_COMMIT_SHA", "working-tree"),
        "OPENLINEAGE_ENABLED": os.getenv("OPENLINEAGE_ENABLED", "false"),
        "OPENLINEAGE_URL": os.getenv("OPENLINEAGE_URL", ""),
        "OPENLINEAGE_NAMESPACE": os.getenv("OPENLINEAGE_NAMESPACE", "fastag-lakehouse-lab"),
    }

 # 1. Spark submission options
    spark_submit_options = [
        "--master", "yarn",
        "--deploy-mode", "cluster",
        "--packages", SPARK_KAFKA_PACKAGE,
        "--py-files", python_libs_s3,
    ]

    # 2. Pass all application environment configurations
    # to the YARN ApplicationMaster (Spark driver).
    for key, value in env_values.items():
        if value is None or value == "":
            continue

        spark_submit_options.extend([
            "--conf",
            f"spark.yarn.appMasterEnv.{key}={value}"
        ])

    # 3. Python application arguments
    application_args = (
        list(script_args)
        if script_args is not None
        else ["--available-now"]
    )

    # 4. Final EMR submission arguments
    emr_args = [
        "spark-submit",
        *spark_submit_options,
        spark_script_s3,
        *application_args,
    ]

    # 5. Validate argument ordering
    script_index = emr_args.index(spark_script_s3)

    assert emr_args.count("spark-submit") == 1

    assert "--conf" not in emr_args[script_index + 1:]
    assert "--packages" not in emr_args[script_index + 1:]
    assert "--py-files" not in emr_args[script_index + 1:]

    assert env_values.get("CONFLUENT_SECRET_ID")

    print("Spark submission argument validation passed")
    print(f"Spark application: {spark_script_s3}")
    print("Application environment keys:", sorted(env_values.keys()))

    emr = _session().client("emr")
    step_response = emr.add_job_flow_steps(
        JobFlowId=cluster_id,
        Steps=[{
            'Name': f'fastag-{script_name}-{run_id[:40]}',
            'ActionOnFailure': 'CONTINUE',
            'HadoopJarStep': {'Jar': 'command-runner.jar', 'Args': emr_args,}
            }]
        )
    step_id = step_response["StepIds"][0]
    ti.xcom_push(key="emr_step_id", value=step_id)

    timeout_seconds = int(context.get("timeout_seconds", os.getenv("EMR_STEP_TIMEOUT_SECONDS", "7200")))
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        step = emr.describe_step(ClusterId=cluster_id, StepId=step_id)["Step"]
        state = step["Status"]["State"]
        print(f"EMR step {step_id} state={state}")
        if state == "COMPLETED":
            return step_id
        if state in {"FAILED", "CANCELLED", "INTERRUPTED"}:
            details = step["Status"].get("FailureDetails", {})
            try:
                _session().client("cloudwatch").put_metric_data(
                    Namespace=os.getenv("CLOUDWATCH_NAMESPACE", "FASTag/LakehouseLab"),
                    MetricData=[{
                        "MetricName": "EMRStepFailure",
                        "Timestamp": datetime.now(timezone.utc),
                        "Value": 1.0,
                        "Unit": "Count",
                    }],
                )
            except Exception as metric_exc:
                print(f"Unable to publish EMR failure metric: {metric_exc}")
            raise RuntimeError(f"EMR Spark step {state}: {details}")
        time.sleep(30)
    try:
        _session().client("cloudwatch").put_metric_data(
            Namespace=os.getenv("CLOUDWATCH_NAMESPACE", "FASTag/LakehouseLab"),
            MetricData=[{
                "MetricName": "EMRStepTimeout",
                "Timestamp": datetime.now(timezone.utc),
                "Value": 1.0,
                "Unit": "Count",
            }],
        )
    except Exception as metric_exc:
        print(f"Unable to publish EMR timeout metric: {metric_exc}")
    raise TimeoutError(f"EMR step {step_id} exceeded {timeout_seconds} seconds")


def terminate_emr_cluster(**context) -> None:
    ti = context["ti"]
    cluster_id = (
        ti.xcom_pull(task_ids="create_emr_cluster", key="return_value")
        or ti.xcom_pull(task_ids="create_emr_cluster", key="emr_cluster_id")
    )
    if not cluster_id:
        print("No EMR cluster ID found; cluster creation probably failed.")
        return
    emr = _session().client("emr")
    try:
        state = emr.describe_cluster(ClusterId=cluster_id)["Cluster"]["Status"]["State"]
        if state not in {"TERMINATED", "TERMINATED_WITH_ERRORS"}:
            emr.terminate_job_flows(JobFlowIds=[cluster_id])
            print(f"Requested termination for EMR cluster {cluster_id}")
        else:
            print(f"EMR cluster {cluster_id} already terminated ({state})")
    except Exception as exc:
        # Let the 15-minute idle auto-termination policy act as a final safety net.
        print(f"Warning: explicit EMR termination failed: {exc}")
