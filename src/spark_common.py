"""Shared Spark configuration and Iceberg table bootstrap for the FASTag lab.

The same application runs locally for small tests or on Amazon EMR 7.14.
On EMR we use the Iceberg runtime bundled with the EMR release rather than
adding a second, potentially incompatible Iceberg JAR through Maven.
"""
from __future__ import annotations

import os
import random
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

SPARK_VERSION = "3.5.6"
ICEBERG_VERSION = "1.10.1"
OPENLINEAGE_SPARK_VERSION = "1.54.0"


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Required environment variable {name} is missing. "
            "Check .env locally or the EMR Spark environment configuration."
        )
    return value


def table_names() -> dict[str, str]:
    db = os.getenv("GLUE_DATABASE", "fastag_lakehouse")
    prefix = f"glue_catalog.{db}"
    return {
        "bronze": f"{prefix}.bronze_transactions",
        "silver": f"{prefix}.silver_transactions",
        "quarantine": f"{prefix}.quarantine_transactions",
        "customers": f"{prefix}.dim_customers",
        "gold_toll": f"{prefix}.gold_toll_daily",
        "quality": f"{prefix}.data_quality_results",
        "runs": f"{prefix}.pipeline_runs",
        "lineage": f"{prefix}.pipeline_lineage",
    }


def create_spark(app_name: str) -> SparkSession:
    region = os.getenv("AWS_REGION", "us-east-1")
    warehouse = required_env("S3_WAREHOUSE")
    emr_mode = os.getenv("EMR_MODE", "false").lower() == "true"

    # Spark 3.5.6 is the runtime in EMR 7.14.0. The Kafka connector is not
    # assumed to be preinstalled, so spark-submit resolves it from Maven.
    packages = [
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"
    ]
    # Local Spark needs Iceberg JARs. EMR 7.14 already bundles Iceberg 1.10.1.
    if not emr_mode:
        packages.extend([
            f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
            f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
        ])

    lineage_enabled = os.getenv("OPENLINEAGE_ENABLED", "false").lower() == "true"
    if lineage_enabled:
        packages.append(
            f"io.openlineage:openlineage-spark_2.12:{OPENLINEAGE_SPARK_VERSION}"
        )

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue_catalog.type", "glue")
        .config("spark.sql.catalog.glue_catalog.warehouse", warehouse)
        .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.glue_catalog.glue.region", region)
        .config("spark.sql.defaultCatalog", "glue_catalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")
        .config("spark.sql.iceberg.vectorization.enabled", "true")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.driver.maxResultSize", "1g")
    )

    # Do not override --master yarn on EMR. Local mode is explicit and opt-in.
    master = os.getenv("SPARK_MASTER")
    if master:
        builder = builder.master(master)

    if lineage_enabled:
        url = os.getenv("OPENLINEAGE_URL", "http://localhost:5000").rstrip("/")
        builder = (
            builder
            .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "http")
            .config("spark.openlineage.transport.url", url)
            .config("spark.openlineage.namespace", os.getenv("OPENLINEAGE_NAMESPACE", "fastag-lakehouse-lab"))
        )

    return builder.getOrCreate()


def ensure_tables(spark: SparkSession) -> None:
    db = os.getenv("GLUE_DATABASE", "fastag_lakehouse")
    names = table_names()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS glue_catalog.{db}")
    props = (
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet', "
        "'write.parquet.compression-codec'='snappy', 'write.target-file-size-bytes'='67108864')"
    )

    statements = [
        f"""CREATE TABLE IF NOT EXISTS {names['bronze']} (
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            message_key STRING,
            payload_json STRING,
            raw_payload_base64 STRING,
            ingestion_time TIMESTAMP
        ) USING iceberg PARTITIONED BY (days(kafka_timestamp)) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['silver']} (
            transaction_id STRING,
            event_id STRING,
            event_version INT,
            customer_id STRING,
            customer_segment STRING,
            customer_city STRING,
            vehicle_registration STRING,
            vehicle_class STRING,
            toll_plaza_id STRING,
            lane_id STRING,
            transaction_status STRING,
            amount DECIMAL(12,2),
            event_time TIMESTAMP,
            event_date DATE,
            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            processed_at TIMESTAMP
        ) USING iceberg PARTITIONED BY (event_date) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['quarantine']} (
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            message_key STRING,
            payload_json STRING,
            raw_payload_base64 STRING,
            rejection_reason STRING,
            rejected_at TIMESTAMP,
            rejection_date DATE
        ) USING iceberg PARTITIONED BY (rejection_date) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['customers']} (
            customer_id STRING,
            customer_segment STRING,
            customer_city STRING
        ) USING iceberg {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['gold_toll']} (
            event_date DATE,
            toll_plaza_id STRING,
            vehicle_class STRING,
            transaction_count BIGINT,
            successful_count BIGINT,
            failed_count BIGINT,
            reversed_count BIGINT,
            total_amount DECIMAL(18,2),
            refreshed_at TIMESTAMP
        ) USING iceberg PARTITIONED BY (event_date) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['quality']} (
            run_id STRING,
            batch_id BIGINT,
            rule_name STRING,
            passed_count BIGINT,
            failed_count BIGINT,
            pass_rate DOUBLE,
            evaluated_at TIMESTAMP,
            evaluated_date DATE
        ) USING iceberg PARTITIONED BY (evaluated_date) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['runs']} (
            run_id STRING,
            batch_id BIGINT,
            started_at TIMESTAMP,
            finished_at TIMESTAMP,
            input_count BIGINT,
            valid_count BIGINT,
            quarantine_count BIGINT,
            deduplicated_count BIGINT,
            min_kafka_offset BIGINT,
            max_kafka_offset BIGINT,
            status STRING,
            ingestion_date DATE
        ) USING iceberg PARTITIONED BY (ingestion_date) {props}""",
        f"""CREATE TABLE IF NOT EXISTS {names['lineage']} (
            run_id STRING,
            batch_id BIGINT,
            source_dataset STRING,
            target_dataset STRING,
            operation STRING,
            input_records BIGINT,
            output_records BIGINT,
            min_source_offset BIGINT,
            max_source_offset BIGINT,
            code_version STRING,
            recorded_at TIMESTAMP,
            event_date DATE
        ) USING iceberg PARTITIONED BY (event_date) {props}""",
    ]
    for statement in statements:
        spark.sql(statement)


def ensure_customer_dimension(spark: SparkSession, force_reload: bool = False) -> None:
    """Create a deterministic synthetic customer dimension for enrichment."""
    table = table_names()["customers"]
    if spark.catalog.tableExists(table) and not force_reload:
        return

    rng = random.Random(20261117)
    segments = ["STANDARD", "SILVER", "GOLD", "FLEET"]
    cities = ["Noida", "Delhi", "Ghaziabad", "Meerut", "Gurugram", "Jaipur"]
    rows = [
        (f"CUST-{i:04d}", rng.choice(segments), rng.choice(cities))
        for i in range(1, 1001)
    ]
    schema = StructType([
        StructField("customer_id", StringType(), False),
        StructField("customer_segment", StringType(), True),
        StructField("customer_city", StringType(), True),
    ])
    df = spark.createDataFrame(rows, schema=schema)
    df.writeTo(table).createOrReplace()
