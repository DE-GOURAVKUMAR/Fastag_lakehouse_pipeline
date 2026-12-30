"""Confluent Cloud -> Spark Structured Streaming -> Iceberg/Glue/S3."""
from __future__ import annotations

import argparse
import base64
import os
import sys
import time
import uuid
import json
import boto3
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from pyspark.sql.streaming import StreamingQueryListener

from spark_common import create_spark, ensure_tables, ensure_customer_dimension, table_names, required_env

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), True),
    T.StructField("transaction_id", T.StringType(), True),
    T.StructField("event_version", T.IntegerType(), True),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("vehicle_registration", T.StringType(), True),
    T.StructField("vehicle_class", T.StringType(), True),
    T.StructField("toll_plaza_id", T.StringType(), True),
    T.StructField("lane_id", T.StringType(), True),
    T.StructField("transaction_status", T.StringType(), True),
    T.StructField("amount", T.DoubleType(), True),
    T.StructField("event_time", T.StringType(), True),
])

ALLOWED_STATUSES = ["SUCCESS", "FAILED", "REVERSED"]
ALLOWED_VEHICLE_CLASSES = ["CAR", "LCV", "BUS", "TRUCK", "MULTI_AXLE"]


def decode_payload(batch_df: DataFrame) -> DataFrame:
    """Strip Confluent's 5-byte schema prefix, then keep JSON as UTF-8 text.

    Confluent JSON Schema messages use: 1 magic/version byte + 4-byte schema ID + JSON.
    For this learning lab, the producer uses that serializer and Spark parses the JSON body.
    """
    @F.udf(returnType=T.StringType())
    def remove_schema_prefix(payload: bytes | None) -> str | None:
        if payload is None:
            return None
        raw = bytes(payload)
        if len(raw) < 6 or raw[0] != 0:
            return None
        try:
            return raw[5:].decode("utf-8")
        except UnicodeDecodeError:
            return None
    return batch_df.withColumn("payload_json", remove_schema_prefix(F.col("value")))


def merge_bronze(spark, bronze: DataFrame, table: str) -> None:

    if bronze.isEmpty():
        print("Bronze batch is empty. Skipping Merge.")
        return

    view_name = 'bronze_batch'
    bronze.createOrReplaceTempView(view_name)
    try:
        # if not spark.catalog.tableExists(view_name):
        #     raise RuntimeError(f"Temporary view {view_name} was not registred")
        
        print(f"Temporary view registred: {view_name}")
        spark.sql(f"""
            MERGE INTO {table} AS t
            USING {view_name} AS s
            ON  t.kafka_topic = s.kafka_topic
            AND t.kafka_partition = s.kafka_partition
            AND t.kafka_offset = s.kafka_offset
            WHEN NOT MATCHED THEN INSERT (
                kafka_topic, kafka_partition, kafka_offset, kafka_timestamp,
                message_key, payload_json, raw_payload_base64, ingestion_time
            ) VALUES (
                s.kafka_topic, s.kafka_partition, s.kafka_offset, s.kafka_timestamp,
                s.message_key, s.payload_json, s.raw_payload_base64, s.ingestion_time
            )
            """)
        print(f"Bronze MERGE completed successfully: {table}")
    except Exception as e:
        print(f"The view not processed with merge query with: {e}")
    finally:
        spark.catalog.dropTempView(view_name)

def add_parse_and_quality_columns(bronze: DataFrame) -> DataFrame:
    parsed = bronze.withColumn("event", F.from_json(F.col("payload_json"), EVENT_SCHEMA))
    flat = parsed.select(
        "*",
        F.col("event.event_id").alias("event_id"),
        F.col("event.transaction_id").alias("transaction_id"),
        F.col("event.event_version").alias("event_version"),
        F.col("event.customer_id").alias("customer_id"),
        F.col("event.vehicle_registration").alias("vehicle_registration"),
        F.col("event.vehicle_class").alias("vehicle_class"),
        F.col("event.toll_plaza_id").alias("toll_plaza_id"),
        F.col("event.lane_id").alias("lane_id"),
        F.col("event.transaction_status").alias("transaction_status"),
        F.col("event.amount").alias("amount_raw"),
        F.to_timestamp(F.col("event.event_time")).alias("event_time"),
    ).drop("event")

    reason_parts = [
        F.when(F.col("payload_json").isNull(), F.lit("CONFLUENT_HEADER_OR_JSON_INVALID")),
        F.when(F.col("transaction_id").isNull() | (F.length(F.trim("transaction_id")) == 0), F.lit("TRANSACTION_ID_MISSING")),
        F.when(F.col("event_id").isNull() | (F.length(F.trim("event_id")) == 0), F.lit("EVENT_ID_MISSING")),
        F.when(F.col("event_version").isNull() | (F.col("event_version") < 1), F.lit("EVENT_VERSION_INVALID")),
        F.when(F.col("customer_id").isNull() | (F.length(F.trim("customer_id")) == 0), F.lit("CUSTOMER_ID_MISSING")),
        F.when(F.col("vehicle_class").isNull() | (~F.col("vehicle_class").isin(ALLOWED_VEHICLE_CLASSES)), F.lit("VEHICLE_CLASS_INVALID")),
        F.when(F.col("toll_plaza_id").isNull() | (F.length(F.trim("toll_plaza_id")) == 0), F.lit("TOLL_PLAZA_MISSING")),
        F.when(F.col("transaction_status").isNull() | (~F.col("transaction_status").isin(ALLOWED_STATUSES)), F.lit("TRANSACTION_STATUS_INVALID")),
        F.when(F.col("amount_raw").isNull() | (F.col("amount_raw") < 0), F.lit("AMOUNT_NEGATIVE_OR_NULL")),
        F.when(F.col("event_time").isNull(), F.lit("EVENT_TIME_INVALID")),
    ]
    return flat.withColumn("rejection_reason", F.concat_ws("|", *reason_parts))


def merge_quarantine(spark, quarantine_df: DataFrame, table: str) -> None:
    if quarantine_df.rdd.isEmpty():
        return
    quarantine_df.createOrReplaceTempView('quarantine_batch')
    spark.sql(f"""
        MERGE INTO {table} AS t
        USING quarantine_batch AS s
        ON  t.kafka_topic = s.kafka_topic
        AND t.kafka_partition = s.kafka_partition
        AND t.kafka_offset = s.kafka_offset
        WHEN NOT MATCHED THEN INSERT (
            kafka_topic, kafka_partition, kafka_offset, kafka_timestamp,
            message_key, payload_json, raw_payload_base64, rejection_reason,
            rejected_at, rejection_date
        ) VALUES (
            s.kafka_topic, s.kafka_partition, s.kafka_offset, s.kafka_timestamp,
            s.message_key, s.payload_json, s.raw_payload_base64, s.rejection_reason,
            s.rejected_at, s.rejection_date
        )
    """)


def merge_silver(spark, silver_df: DataFrame, table: str) -> None:
    silver_df.createOrReplaceTempView('silver_batch')
    columns = [
        "transaction_id", "event_id", "event_version", "customer_id",
        "customer_segment", "customer_city", "vehicle_registration",
        "vehicle_class", "toll_plaza_id", "lane_id", "transaction_status",
        "amount", "event_time", "event_date", "source_topic",
        "source_partition", "source_offset", "processed_at",
    ]
    update_set = ",\n".join([f"t.{c} = s.{c}" for c in columns if c != "transaction_id"])
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join([f"s.{c}" for c in columns])
    spark.sql(f"""
        MERGE INTO {table} AS t
        USING silver_batch AS s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED AND (
          s.event_version > t.event_version OR
          (s.event_version = t.event_version AND (
            s.event_time > t.event_time OR
            (s.event_time = t.event_time AND s.source_offset > t.source_offset)
          ))
        ) THEN UPDATE SET {update_set}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
    """)


def refresh_gold_for_dates(spark, table_set: dict[str, str], affected_dates: list[date]) -> int:
    if not affected_dates:
        return 0
    # Date literals are constructed from Spark DateType values, not from user input.
    date_literals = ", ".join(f"DATE '{d.isoformat()}'" for d in sorted(set(affected_dates)))
    spark.sql(f"DELETE FROM {table_set['gold_toll']} WHERE event_date IN ({date_literals})")
    aggregated = (
        spark.table(table_set["silver"])
        .where(F.col("event_date").isin(affected_dates))
        .groupBy("event_date", "toll_plaza_id", "vehicle_class")
        .agg(
            F.count(F.lit(1)).cast("long").alias("transaction_count"),
            F.sum(F.when(F.col("transaction_status") == "SUCCESS", 1).otherwise(0)).cast("long").alias("successful_count"),
            F.sum(F.when(F.col("transaction_status") == "FAILED", 1).otherwise(0)).cast("long").alias("failed_count"),
            F.sum(F.when(F.col("transaction_status") == "REVERSED", 1).otherwise(0)).cast("long").alias("reversed_count"),
            F.sum("amount").cast(T.DecimalType(18, 2)).alias("total_amount"),
        )
        .withColumn("refreshed_at", F.current_timestamp())
    )
    output_rows = aggregated.count()
    if output_rows:
        aggregated.writeTo(table_set["gold_toll"]).append()
    return int(output_rows)


def upsert_quality_metrics(spark, metrics: list[tuple], table: str) -> None:
    if not metrics:
        return
    schema = T.StructType([
        T.StructField("run_id", T.StringType(), False),
        T.StructField("batch_id", T.LongType(), False),
        T.StructField("rule_name", T.StringType(), False),
        T.StructField("passed_count", T.LongType(), False),
        T.StructField("failed_count", T.LongType(), False),
        T.StructField("pass_rate", T.DoubleType(), False),
        T.StructField("evaluated_at", T.TimestampType(), False),
        T.StructField("evaluated_date", T.DateType(), False),
    ])
    df = spark.createDataFrame(metrics, schema=schema)
    df.createOrReplaceTempView('quality_batch')
    spark.sql(f"""
        MERGE INTO {table} t
        USING quality_batch s
        ON t.run_id=s.run_id AND t.batch_id=s.batch_id AND t.rule_name=s.rule_name
        WHEN MATCHED THEN UPDATE SET
          t.passed_count=s.passed_count, t.failed_count=s.failed_count,
          t.pass_rate=s.pass_rate, t.evaluated_at=s.evaluated_at,
          t.evaluated_date=s.evaluated_date
        WHEN NOT MATCHED THEN INSERT *
    """)


def upsert_run_record(spark, row: tuple, table: str) -> None:
    schema = T.StructType([
        T.StructField("run_id", T.StringType(), False),
        T.StructField("batch_id", T.LongType(), False),
        T.StructField("started_at", T.TimestampType(), False),
        T.StructField("finished_at", T.TimestampType(), False),
        T.StructField("input_count", T.LongType(), False),
        T.StructField("valid_count", T.LongType(), False),
        T.StructField("quarantine_count", T.LongType(), False),
        T.StructField("deduplicated_count", T.LongType(), False),
        T.StructField("min_kafka_offset", T.LongType(), True),
        T.StructField("max_kafka_offset", T.LongType(), True),
        T.StructField("status", T.StringType(), False),
        T.StructField("ingestion_date", T.DateType(), False),
    ])
    df = spark.createDataFrame([row], schema=schema)
    df.createOrReplaceTempView('run_batch')
    spark.sql(f"""
        MERGE INTO {table} t USING run_batch s
        ON t.run_id=s.run_id AND t.batch_id=s.batch_id
        WHEN MATCHED THEN UPDATE SET
          t.finished_at=s.finished_at, t.input_count=s.input_count,
          t.valid_count=s.valid_count, t.quarantine_count=s.quarantine_count,
          t.deduplicated_count=s.deduplicated_count,
          t.min_kafka_offset=s.min_kafka_offset, t.max_kafka_offset=s.max_kafka_offset,
          t.status=s.status, t.ingestion_date=s.ingestion_date
        WHEN NOT MATCHED THEN INSERT *
    """)


def upsert_lineage_records(spark, rows: list[tuple], table: str) -> None:
    """Persist dataset-level lineage edges for every committed micro-batch."""
    if not rows:
        return
    schema = T.StructType([
        T.StructField("run_id", T.StringType(), False),
        T.StructField("batch_id", T.LongType(), False),
        T.StructField("source_dataset", T.StringType(), False),
        T.StructField("target_dataset", T.StringType(), False),
        T.StructField("operation", T.StringType(), False),
        T.StructField("input_records", T.LongType(), False),
        T.StructField("output_records", T.LongType(), False),
        T.StructField("min_source_offset", T.LongType(), True),
        T.StructField("max_source_offset", T.LongType(), True),
        T.StructField("code_version", T.StringType(), True),
        T.StructField("recorded_at", T.TimestampType(), False),
        T.StructField("event_date", T.DateType(), False),
    ])
    df = spark.createDataFrame(rows, schema=schema)
    df.createOrReplaceTempView('lineage_batch')
    spark.sql(f"""
        MERGE INTO {table} t USING lineage_batch s
        ON t.run_id=s.run_id AND t.batch_id=s.batch_id
           AND t.source_dataset=s.source_dataset
           AND t.target_dataset=s.target_dataset
           AND t.operation=s.operation
        WHEN MATCHED THEN UPDATE SET
          t.input_records=s.input_records, t.output_records=s.output_records,
          t.min_source_offset=s.min_source_offset, t.max_source_offset=s.max_source_offset,
          t.code_version=s.code_version, t.recorded_at=s.recorded_at, t.event_date=s.event_date
        WHEN NOT MATCHED THEN INSERT *
    """)


def publish_cloudwatch_metrics(input_count: int, valid_count: int, quarantine_count: int, deduplicated_count: int, duration_ms: float) -> None:
    """Send optional low-cardinality custom metrics to CloudWatch."""
    if os.getenv("ENABLE_CLOUDWATCH_METRICS", "false").lower() != "true":
        return
    try:
        client = boto3.client("cloudwatch", region_name=os.getenv("AWS_REGION", "us-east-1"))
        namespace = os.getenv("CLOUDWATCH_NAMESPACE", "FASTag/LakehouseLab")
        now = datetime.now(timezone.utc)
        metrics = [
            ("InputRecords", input_count, "Count"),
            ("ValidRecords", valid_count, "Count"),
            ("QuarantinedRecords", quarantine_count, "Count"),
            ("DeduplicatedRecords", deduplicated_count, "Count"),
            ("BatchDuration", duration_ms, "Milliseconds"),
        ]
        client.put_metric_data(
            Namespace=namespace,
            MetricData=[{"MetricName": name, "Timestamp": now, "Value": float(value), "Unit": unit} for name, value, unit in metrics],
        )
    except Exception as exc:  # Observability must not make the data commit fail.
        print(f"CloudWatch metric publishing warning: {exc}")


class CloudWatchStreamingListener(StreamingQueryListener):
    """Publish Spark Kafka source progress and offset-lag metrics to CloudWatch."""

    def __init__(self) -> None:
        super().__init__()
        self.enabled = os.getenv("ENABLE_CLOUDWATCH_METRICS", "false").lower() == "true"
        self.namespace = os.getenv("CLOUDWATCH_NAMESPACE", "FASTag/LakehouseLab")
        self.region = os.getenv("AWS_REGION", "us-east-1")

    def onQueryStarted(self, event) -> None:
        print(f"Streaming query started: {event.id}")

    def onQueryProgress(self, event) -> None:
        if not self.enabled:
            return
        progress = event.progress
        now = datetime.now(timezone.utc)
        metric_data = []

        def add_metric(name: str, value, unit: str) -> None:
            try:
                numeric = float(value)
                if numeric == numeric and abs(numeric) != float("inf"):
                    metric_data.append({
                        "MetricName": name,
                        "Timestamp": now,
                        "Value": numeric,
                        "Unit": unit,
                    })
            except (TypeError, ValueError):
                return

        add_metric("StreamInputRows", getattr(progress, "numInputRows", 0), "Count")
        add_metric("StreamInputRowsPerSecond", getattr(progress, "inputRowsPerSecond", 0), "Count/Second")
        add_metric("StreamProcessedRowsPerSecond", getattr(progress, "processedRowsPerSecond", 0), "Count/Second")
        add_metric("StreamBatchDuration", getattr(progress, "batchDuration", 0), "Milliseconds")

        for source in getattr(progress, "sources", []) or []:
            source_metrics = getattr(source, "metrics", {}) or {}
            # Spark's Kafka source may publish backlog metrics directly.
            avg_lag = source_metrics.get("avgOffsetsBehindLatest")
            max_lag = source_metrics.get("maxOffsetsBehindLatest")

            # Fallback: compare latestOffset and endOffset per topic/partition.
            # These are Spark source offsets, not committed Kafka consumer-group offsets.
            if avg_lag is None or max_lag is None:
                try:
                    latest = json.loads(getattr(source, "latestOffset", "{}") or "{}")
                    ended = json.loads(getattr(source, "endOffset", "{}") or "{}")
                    lag_values = []
                    for topic_name, latest_partitions in latest.items():
                        end_partitions = ended.get(topic_name, {})
                        if isinstance(latest_partitions, dict) and isinstance(end_partitions, dict):
                            for partition_id, latest_value in latest_partitions.items():
                                end_value = end_partitions.get(partition_id)
                                if isinstance(latest_value, int) and isinstance(end_value, int):
                                    lag_values.append(max(latest_value - end_value, 0))
                    if lag_values:
                        avg_lag = sum(lag_values) / len(lag_values)
                        max_lag = max(lag_values)
                except (TypeError, ValueError, json.JSONDecodeError):
                    pass

            add_metric("KafkaAvgOffsetsBehindLatest", avg_lag, "Count")
            add_metric("KafkaMaxOffsetsBehindLatest", max_lag, "Count")
            add_metric("KafkaEstimatedBytesBehindLatest", source_metrics.get("estimatedTotalBytesBehindLatest"), "Bytes")

        if metric_data:
            try:
                boto3.client("cloudwatch", region_name=self.region).put_metric_data(
                    Namespace=self.namespace, MetricData=metric_data[:20]
                )
            except Exception as exc:
                print(f"CloudWatch streaming progress metric warning: {exc}")

    def onQueryTerminated(self, event) -> None:
        print(f"Streaming query terminated: {event.id}; exception={getattr(event, 'exception', None)}")


def topic_for_lineage() -> str:
    """Stable logical identifier; do not expose Kafka credentials in lineage."""
    return os.getenv("KAFKA_CLUSTER_LABEL", "confluent-cloud")


def process_batch(batch_df: DataFrame, batch_id: int, spark, run_id: str, table_set: dict[str, str]) -> None:
    if batch_df.rdd.isEmpty():
        return
    started_aware = datetime.now(timezone.utc)
    started = started_aware.replace(tzinfo=None)
    batch_df = batch_df.persist()
    decoded = decode_payload(batch_df)
    bronze = decoded.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("message_key"),
        F.col("payload_json"),
        F.base64(F.col("value")).alias("raw_payload_base64"),
        F.current_timestamp().alias("ingestion_time"),
    ).persist()


    try:
        input_count = bronze.count()
        if input_count == 0:
            return
        merge_bronze(spark, bronze, table_set['bronze'])

        flat = add_parse_and_quality_columns(bronze).persist()
        try:
            initial_invalid = flat.where(F.length(F.col("rejection_reason")) > 0)
            initial_valid = flat.where(F.length(F.col("rejection_reason")) == 0)

            customer_dim = spark.table(table_set['customers'])
            semantic_valid_count = initial_valid.count()
            enriched_candidates = initial_valid.join(customer_dim, on="customer_id", how="left")
            missing_customer = enriched_candidates.where(F.col("customer_segment").isNull())
            missing_customer_count = missing_customer.count()
            customer_invalid = missing_customer.withColumn("rejection_reason", F.lit("CUSTOMER_NOT_FOUND"))
            valid_enriched = enriched_candidates.where(F.col("customer_segment").isNotNull())

            invalid = initial_invalid.unionByName(customer_invalid, allowMissingColumns=True)
            quarantine_count = invalid.count()
            valid_count = valid_enriched.count()
            merge_quarantine(
                spark,
                invalid.select(
                    "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
                    "message_key", "payload_json", "raw_payload_base64", "rejection_reason",
                    F.current_timestamp().alias("rejected_at"),
                    F.current_date().alias("rejection_date"),
                ),
                table_set['quarantine'],
            )

            # Rule-level counts are stored for each micro-batch. A rule failure quarantines
            # the row; it does not silently discard it.
            rule_conditions = [
                ("json_payload_decodable", F.col("payload_json").isNotNull()),
                ("transaction_id_present", F.col("transaction_id").isNotNull() & (F.length(F.trim("transaction_id")) > 0)),
                ("event_version_positive", F.col("event_version").isNotNull() & (F.col("event_version") >= 1)),
                ("customer_id_present", F.col("customer_id").isNotNull()),
                ("vehicle_class_allowed", F.col("vehicle_class").isin(ALLOWED_VEHICLE_CLASSES)),
                ("toll_plaza_present", F.col("toll_plaza_id").isNotNull()),
                ("status_allowed", F.col("transaction_status").isin(ALLOWED_STATUSES)),
                ("amount_nonnegative", F.col("amount_raw").isNotNull() & (F.col("amount_raw") >= 0)),
                ("event_time_valid", F.col("event_time").isNotNull()),
            ]
            metrics = []
            evaluated_at = datetime.now(timezone.utc).replace(tzinfo=None)
            evaluated_date = evaluated_at.date()
            for rule_name, condition in rule_conditions:
                passed = flat.where(F.coalesce(condition, F.lit(False))).count()
                failed = input_count - passed
                metrics.append((run_id, int(batch_id), rule_name, int(passed), int(failed), float(passed / input_count if input_count else 1.0), evaluated_at, evaluated_date))
            metrics.append((run_id, int(batch_id), "customer_reference_exists_for_semantic_valid_rows", int(valid_count), int(missing_customer_count), float(valid_count / semantic_valid_count if semantic_valid_count else 1.0), evaluated_at, evaluated_date))

            dedup_window = Window.partitionBy("transaction_id").orderBy(
                F.col("event_version").desc(), F.col("event_time").desc(), F.col("kafka_offset").desc()
            )
            deduped = (
                valid_enriched
                .withColumn("row_num", F.row_number().over(dedup_window))
                .where(F.col("row_num") == 1)
                .drop("row_num")
            )
            deduplicated_count = deduped.count()
            duplicate_transaction_rows = max(valid_count - deduplicated_count, 0)
            metrics.append((run_id, int(batch_id), "duplicate_transaction_rows_removed", int(deduplicated_count), int(duplicate_transaction_rows), float(deduplicated_count / valid_count if valid_count else 1.0), evaluated_at, evaluated_date))

            if deduplicated_count:
                # Include old as well as new dates when an event version changes its event date.
                transaction_ids = [r[0] for r in deduped.select("transaction_id").distinct().collect()]
                old_dates = []
                if transaction_ids:
                    old_dates = [r[0] for r in spark.table(table_set['silver']).where(F.col("transaction_id").isin(transaction_ids)).select("event_date").distinct().collect()]
                silver = deduped.select(
                    "transaction_id", "event_id", "event_version", "customer_id",
                    "customer_segment", "customer_city", "vehicle_registration",
                    "vehicle_class", "toll_plaza_id", "lane_id", "transaction_status",
                    F.col("amount_raw").cast(T.DecimalType(12, 2)).alias("amount"),
                    "event_time", F.to_date("event_time").alias("event_date"),
                    F.col("kafka_topic").alias("source_topic"),
                    F.col("kafka_partition").alias("source_partition"),
                    F.col("kafka_offset").alias("source_offset"),
                    F.current_timestamp().alias("processed_at"),
                ).dropDuplicates(["transaction_id"])
                new_dates = [r[0] for r in silver.select("event_date").distinct().collect()]
                merge_silver(spark, silver, table_set['silver'])
                gold_output_count = refresh_gold_for_dates(
                    spark, table_set, [d for d in old_dates + new_dates if d is not None]
                )
            else:
                gold_output_count = 0

            upsert_quality_metrics(spark, metrics, table_set['quality'])
            offsets = bronze.agg(F.min("kafka_offset"), F.max("kafka_offset")).first()
            finished = datetime.now(timezone.utc).replace(tzinfo=None)
            upsert_run_record(
                spark,
                (run_id, int(batch_id), started, finished, int(input_count), int(valid_count), int(quarantine_count), int(deduplicated_count), offsets[0], offsets[1], "SUCCESS", finished.date()),
                table_set['runs'],
            )
            code_version = os.getenv("GIT_COMMIT_SHA", "working-tree")
            source_name = f"confluent://{topic_for_lineage()}/{os.getenv('KAFKA_TOPIC', 'fastag.transactions')}"
            lineage_rows = [
                (run_id, int(batch_id), source_name, table_set['bronze'], "kafka_to_bronze", int(input_count), int(input_count), offsets[0], offsets[1], code_version, finished, finished.date()),
                (run_id, int(batch_id), table_set['bronze'], table_set['quarantine'], "quality_quarantine", int(input_count), int(quarantine_count), offsets[0], offsets[1], code_version, finished, finished.date()),
                (run_id, int(batch_id), table_set['bronze'], table_set['silver'], "validate_deduplicate_enrich", int(input_count), int(deduplicated_count), offsets[0], offsets[1], code_version, finished, finished.date()),
                (run_id, int(batch_id), table_set['silver'], table_set['gold_toll'], "aggregate_toll_daily", int(deduplicated_count), int(gold_output_count), offsets[0], offsets[1], code_version, finished, finished.date()),
            ]
            upsert_lineage_records(spark, lineage_rows, table_set['lineage'])
            duration_ms = (datetime.now(timezone.utc) - started_aware).total_seconds() * 1000.0
            publish_cloudwatch_metrics(input_count, valid_count, quarantine_count, deduplicated_count, duration_ms)
            print(
                f"batch={batch_id} input={input_count} valid={valid_count} "
                f"quarantined={quarantine_count} silver_rows={deduplicated_count}"
            )
        finally:
            flat.unpersist()
    finally:
        bronze.unpersist()
        batch_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--available-now", action="store_true", help="Process currently available Kafka data and exit")
    parser.add_argument("--once", action="store_true", help="Alias for --available-now")
    parser.add_argument(
        "--run-for-seconds", type=int, default=0,
        help="Run a 10-second-trigger stream for this duration, then stop cleanly (cost-controlled live demo)",
    )
    args = parser.parse_args()
    if args.run_for_seconds < 0 or (args.run_for_seconds and (args.available_now or args.once)):
        parser.error("--run-for-seconds must be positive and cannot be combined with --available-now")

    # EMR reads Confluent credentials from Secrets Manager. Local producer/Spark
    # tests may use .env; secrets are never passed as command-line arguments.
    secret_id = os.getenv("CONFLUENT_SECRET_ID")
    secret_values: dict[str, str] = {}
    if secret_id:
        secrets_client = boto3.client("secretsmanager", region_name=os.getenv("AWS_REGION", "us-east-1"))
        secret_response = secrets_client.get_secret_value(SecretId=secret_id)
        secret_values = json.loads(secret_response["SecretString"])

    def config_value(name: str, required: bool = True, default: str | None = None) -> str | None:
        value = os.getenv(name) or secret_values.get(name) or default
        if required and not value:
            raise RuntimeError(f"Missing {name}; set it locally or store it in Secrets Manager")
        return value

    bootstrap = config_value("KAFKA_BOOTSTRAP_SERVERS")
    api_key = config_value("KAFKA_API_KEY")
    api_secret = config_value("KAFKA_API_SECRET")
    topic = config_value("KAFKA_TOPIC", required=False, default="fastag.transactions")
    checkpoint = config_value("CHECKPOINT_DIR", required=False, default="./checkpoints/fastag-transactions")
    if checkpoint.startswith(("s3://", "s3a://")):
        # S3 checkpoints must be persistent across EMR cluster replacement.
        pass
    else:
        checkpoint = os.path.abspath(checkpoint)
        os.makedirs(checkpoint, exist_ok=True)
    max_offsets = config_value("MAX_OFFSETS_PER_TRIGGER", required=False, default="5000")

    spark = create_spark("fastag-confluent-to-iceberg")
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    # Listener emits row rates, batch durations, and Kafka offset-behind-latest metrics.
    spark.streams.addListener(CloudWatchStreamingListener())
    ensure_tables(spark)
    ensure_customer_dimension(spark)
    table_set = table_names()
    run_id = os.getenv("PIPELINE_RUN_ID", str(uuid.uuid4()))

    jaas = (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    )
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "true")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas)
        .option("kafka.request.timeout.ms", "60000")
        .option("kafka.session.timeout.ms", "45000")
        .load()
    )

    writer = (
        stream.writeStream
        .queryName("fastag_transactions_to_iceberg")
        .foreachBatch(lambda df, batch_id: process_batch(df, batch_id, spark, run_id, table_set))
        .option("checkpointLocation", checkpoint)
    )
    if args.available_now or args.once:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime="10 seconds").start()

    print(f"Started FASTag stream. topic={topic}; checkpoint={checkpoint}; run_id={run_id}; emr_mode={os.getenv('EMR_MODE', 'false')}")
    try:
        if args.run_for_seconds > 0:
            finished_in_window = query.awaitTermination(timeout=args.run_for_seconds)
            if not finished_in_window and query.isActive:
                print(f"Configured streaming demo window ({args.run_for_seconds}s) elapsed; stopping query")
                query.stop()
                query.awaitTermination(timeout=60)
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        print("Shutdown requested; stopping Spark query gracefully")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
