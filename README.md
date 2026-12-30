<div align="center">

# 🚗 FASTag Event-Driven Lakehouse Platform

**A streaming data engineering project using Confluent Kafka, PySpark Structured Streaming, Amazon EMR, Apache Iceberg, Amazon S3 and AWS Glue.**

*Ingest FASTag toll events, validate and enrich them, quarantine bad records, and publish analytics-ready lakehouse tables.*

</div>

![FASTag lakehouse architecture](docs/images/fastag-architecture.svg)

## 📌 Project overview

The **FASTag Event-Driven Lakehouse Platform** is a portfolio data engineering project that demonstrates an end-to-end streaming lakehouse for toll transaction events.

A Python producer publishes transaction events to **Confluent Cloud Kafka**. **Apache Spark Structured Streaming**, running on an **Amazon EMR** cluster, consumes the events and processes them in micro-batches. The pipeline preserves raw source data in a Bronze layer, applies schema and business validation, sends invalid events to a quarantine table, enriches valid events with a customer dimension, deduplicates transaction versions, and maintains Silver and Gold Apache Iceberg tables on **Amazon S3**. **AWS Glue Data Catalog** provides table metadata, while **Amazon CloudWatch** receives pipeline metrics and monitoring signals. **Apache Airflow** orchestrates cluster and EMR Step execution; **Starburst Trino** is the SQL analytics layer.

> **Workload target:** The design is intended to be scalable toward approximately 3–3.5 million FASTag events per day. Actual throughput and latency must be demonstrated with repeatable load tests and documented EMR sizing; this README does not claim a measured production benchmark.

## ✨ What this project demonstrates

- Kafka-based event ingestion with Confluent Cloud and Schema Registry.
- Distributed stream processing using PySpark Structured Streaming on Amazon EMR.
- Bronze / Silver / Gold lakehouse organization using Apache Iceberg on Amazon S3.
- JSON decoding and data quality checks for business-critical transaction fields.
- Quarantine / DLQ handling with rejection reasons and source metadata.
- Customer-dimension enrichment and transaction-version-aware deduplication.
- Replay-safe `MERGE` patterns for retryable micro-batch processing.
- S3 checkpointing for Structured Streaming recovery.
- Airflow orchestration using EMR Steps and `spark-submit`.
- CloudWatch custom metrics, streaming progress metrics, and operational monitoring.
- Glue Catalog metadata, SQL analytics with Trino, and lineage / run-audit tables.

## 🧰 Technology stack

| Layer | Technology | Responsibility |
|---|---|---|
| Event producer | Python | Generates synthetic FASTag transaction events. |
| Event broker | Confluent Cloud Kafka | Receives and distributes transaction events by topic partition. |
| Schema governance | Confluent Schema Registry | Manages event schema and serializer compatibility. |
| Orchestration | Apache Airflow | Creates / identifies the EMR cluster, submits steps, and monitors completion. |
| Distributed compute | Amazon EMR, YARN, Apache Spark | Runs the PySpark application across cluster resources. |
| Streaming | Spark Structured Streaming | Reads Kafka records and processes micro-batches. |
| Lake storage | Amazon S3 | Stores Iceberg data files, checkpoint data, and application artifacts. |
| Table format | Apache Iceberg | Provides table metadata, snapshots, and `MERGE` / update operations. |
| Catalog | AWS Glue Data Catalog | Stores catalog metadata for Iceberg tables. |
| Monitoring | Amazon CloudWatch | Receives custom metrics; EMR log publishing must also be configured. |
| Secrets | AWS Secrets Manager + IAM | Supplies Kafka credentials to the EMR application securely. |
| SQL analytics | Starburst Trino | Queries curated Iceberg tables. |
| Infrastructure / CI | Terraform, GitHub Actions | Supporting infrastructure-as-code and CI/CD tooling where configured in the repository. |

### AWS service visuals

The following simplified service illustrations show the AWS services used by the design. They are original project visuals, not official AWS logo artwork. The official AWS architecture icon library is available at [AWS Architecture Icons](https://aws.amazon.com/architecture/icons/).

![AWS services used in the project](docs/images/aws-service-visuals.svg)

## 🏗️ Architecture

### End-to-end architecture

The diagram below shows the relationship between the event source, orchestration, Spark processing, lakehouse storage, analytics, and operational controls.

![Detailed FASTag architecture](docs/images/fastag-architecture.svg)

### Processing flow — step by step

![Step-by-step execution flow](docs/images/execution-flow.svg)

1. **Produce events:** A Python producer creates FASTag transaction events and publishes them to the `fastag.transactions` Kafka topic.
2. **Orchestrate:** Airflow creates or identifies the EMR cluster and submits an EMR Step through the EMR API.
3. **Launch Spark:** `command-runner.jar` invokes `spark-submit`. The Spark driver runs in YARN cluster deploy mode; executors perform distributed tasks.
4. **Connect securely:** The Spark application retrieves the Confluent bootstrap address and API credentials from AWS Secrets Manager using the EMR instance profile.
5. **Read Kafka:** Structured Streaming subscribes to the topic, discovers partitions, and reads records using the configured starting offsets and checkpoint.
6. **Decode and preserve:** The application strips the Confluent 5-byte wire-format prefix used by the producer, decodes the JSON body, and preserves the original Kafka metadata and Base64 payload. In the uploaded `decode_payload()` implementation, the prefix is removed locally; the function does not call Schema Registry to resolve the schema ID.
7. **Validate and quarantine:** Required-field, event-version, vehicle-class, status, amount, timestamp, and customer-reference checks separate valid and rejected records. Rejections are written to the quarantine Iceberg table with a reason.
8. **Enrich and deduplicate:** Valid records are enriched with the customer dimension and deduplicated by transaction identity and event version / time ordering.
9. **Publish curated data:** Version-aware Silver `MERGE` operations maintain transaction records. Gold aggregations summarize event date, toll plaza, and vehicle class.
10. **Observe and recover:** The application writes run, quality, and lineage metadata; sends custom metrics to CloudWatch; and stores streaming progress in the S3 checkpoint.

### Runtime flow (Mermaid)

GitHub renders Mermaid diagrams directly. This editable view complements the SVG architecture image.

```mermaid
flowchart TD
    A[Python FASTag Producer] --> B[Confluent Kafka: fastag.transactions]
    SR[Confluent Schema Registry] -. schema governance .-> B
    B --> C[Airflow-triggered Spark job on Amazon EMR]
    C --> D[Kafka ReadStream / micro-batch]
    D --> E[Decode Confluent prefix and parse JSON]
    E --> F[Bronze Iceberg on S3]
    F --> G{Data quality and customer checks}
    G -->|Rejected| H[Quarantine Iceberg table]
    G -->|Valid| I[Deduplicate and enrich]
    I --> J[Silver Iceberg table]
    J --> K[Gold aggregations]
    F -. metadata .-> GL[AWS Glue Data Catalog]
    J -. metadata .-> GL
    K -. metadata .-> GL
    GL --> T[Starburst Trino / SQL analytics]
    D -. checkpoint .-> CP[S3 checkpoint]
    C -. application metrics .-> CW[Amazon CloudWatch]
    H -. rejection metrics .-> CW
    J -. write metrics .-> CW
```

## 🥉🥈🥇 Lakehouse layers

| Layer | Contents | Processing / use |
|---|---|---|
| **Bronze** | Raw Kafka topic, partition, offset, timestamp, key, decoded JSON, Base64 original payload, ingestion time. | Auditability and replay foundation; deduplicate source events by Kafka coordinates. |
| **Quarantine** | Rejected payload and source metadata, `rejection_reason`, rejected timestamp and date. | Investigation and controlled reprocessing of invalid events. |
| **Silver** | Validated FASTag transactions enriched with customer attributes and source lineage. | Transaction-level curated data; version-aware `MERGE` by transaction ID. |
| **Gold** | Aggregates by event date, toll plaza and vehicle class. | Analytical metrics: transaction count, successful / failed / reversed counts, and total amount. |

## ✅ Data quality rules

The current Spark application defines these allowed values and validations:

| Rule | Validation / rejection reason |
|---|---|
| Payload decode | Payload must contain the expected Confluent header and valid JSON (`CONFLUENT_HEADER_OR_JSON_INVALID`). |
| Transaction ID | Must be present and non-empty (`TRANSACTION_ID_MISSING`). |
| Event ID | Must be present and non-empty (`EVENT_ID_MISSING`). |
| Event version | Must be at least 1 (`EVENT_VERSION_INVALID`). |
| Customer ID | Must be present and non-empty (`CUSTOMER_ID_MISSING`). |
| Vehicle class | Must be one of `CAR`, `LCV`, `BUS`, `TRUCK`, `MULTI_AXLE`. |
| Toll plaza | Must be present (`TOLL_PLAZA_MISSING`). |
| Transaction status | Must be one of `SUCCESS`, `FAILED`, `REVERSED`. |
| Amount | Must be non-null and non-negative (`AMOUNT_NEGATIVE_OR_NULL`). |
| Event time | Must be parseable as a timestamp (`EVENT_TIME_INVALID`). |
| Customer reference | Customer must exist in the customer dimension (`CUSTOMER_NOT_FOUND`). |

Multiple applicable rejection reasons are concatenated into `rejection_reason`. Invalid records are routed to the quarantine table rather than silently discarded.

## ♻️ Deduplication, idempotency, and recovery

### Bronze source-event identity

The uploaded application currently identifies a Kafka source record using:

```sql
ON  t.kafka_topic = s.kafka_topic
AND t.kafka_partition = s.kafka_partition
AND t.kafka_offset = s.kafka_offset
```

This makes repeated processing of the same Kafka source coordinates idempotent within one topic history. **Important cluster-recreation caveat:** deleting and recreating a Kafka topic can reuse the same topic name, partition numbers, and offset values. If the Iceberg tables retain records from the old cluster, those coordinates can collide with records from the new cluster.

**Recommended hardening:** add a stable `kafka_source_id` / source-generation column to Bronze and Quarantine, and include it in their `MERGE` keys. Change that identifier only when the Kafka cluster/topic history is intentionally replaced; keep it stable across normal Airflow runs.

### Silver transaction versioning

Silver records are matched using `transaction_id`. An incoming record can update the target when its `event_version` is newer, or when the version is equal and event-time / source-offset ordering indicates a later record.

### Checkpoint strategy

Use one persistent checkpoint directory for each logical streaming query, not a new path for every Airflow run. The checkpoint holds Spark source offsets, commit progress, and state-store data where applicable.

Example:

```text
s3://<bucket>/checkpoints/confluent/fastag-transactions-v2/
```

When a Kafka cluster or topic history is deleted and recreated, do **not** reuse the old checkpoint as though it represented the new source. Archive the old checkpoint, choose a new checkpoint generation, and deliberately choose `startingOffsets` (`earliest` for retained backlog or `latest` to skip it) for the new query. `startingOffsets` applies when a new checkpoint is initialized; an existing checkpoint controls recovery.

### `foreachBatch` retry semantics

`foreachBatch` is at-least-once by default. Bronze, Quarantine, Silver, Gold, quality, run, and lineage writes are separate operations; a later operation can fail after an earlier table has committed. Every sink must therefore be replay-safe. Propagate write exceptions so Spark does not mark an incomplete micro-batch as successful.

## ⚙️ EMR execution and dependency management

### What runs where?

| Component | Role |
|---|---|
| Airflow task | Calls AWS APIs, submits an EMR Step, records the Step ID, and monitors status. |
| EMR primary node / YARN | Coordinates cluster resource allocation and Spark application launch. |
| Spark driver | Creates the execution plan and coordinates jobs / stages / tasks. |
| Spark executors | Process partitions and perform distributed transformations and writes. |
| EMR Step | Runs the `spark-submit` command through `command-runner.jar`. |

### Example S3 job artifacts

```text
s3://<bucket>/jobs/fastag-lakehouse/
├── spark_stream.py
└── fastag_python_libs.zip
```

`fastag_python_libs.zip` should contain the reusable project Python modules imported by the main script (for example `spark_common.py` and any packaged helper modules). It is not a replacement for installing third-party Python dependencies. Do not package EMR-provided Spark / Hadoop libraries inside the Python ZIP.

### Example EMR Step command

The Airflow task constructs an argument list conceptually similar to:

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
  --py-files s3://<bucket>/jobs/fastag-lakehouse/fastag_python_libs.zip \
  --conf spark.yarn.appMasterEnv.KAFKA_TOPIC=fastag.transactions \
  --conf spark.yarn.appMasterEnv.CHECKPOINT_DIR=s3://<bucket>/checkpoints/confluent/fastag-transactions-v2/ \
  s3://<bucket>/jobs/fastag-lakehouse/spark_stream.py \
  --available-now
```

This is an illustrative command: use a Kafka connector compatible with the Spark and Scala versions installed on the selected EMR release, and pass all required non-secret environment settings. The actual Airflow code may construct additional `--conf` arguments. Avoid putting API keys or passwords in `spark-submit` arguments.

### Python / JVM dependency notes

- Use the Spark and Hadoop versions provided by the selected EMR release.
- The Spark Kafka connector is a JVM dependency; align its Spark and Scala suffix with the cluster runtime.
- Use `--py-files` for project `.py`, `.zip`, or `.egg` modules.
- Use bootstrap actions or a packaged Python environment for third-party Python packages not installed on EMR.
- Use `--jars` / `--packages` for compatible JVM dependencies.
- Keep dependency versions pinned and test the package on the target EMR release.

## 📈 Monitoring and observability

The uploaded application publishes custom metrics to the `FASTag/LakehouseLab` CloudWatch namespace (configurable with `CLOUDWATCH_NAMESPACE`). It also uses a `StreamingQueryListener` to publish progress metrics when enabled.

| Metric | Meaning |
|---|---|
| `InputRecords` | Records entering a micro-batch. |
| `ValidRecords` | Records passing validation and enrichment. |
| `QuarantinedRecords` | Rejected records routed to quarantine. |
| `DeduplicatedRecords` | Valid rows retained after transaction deduplication. |
| `BatchDuration` | Micro-batch processing duration in milliseconds. |
| `StreamInputRows` | Spark streaming input rows. |
| `StreamInputRowsPerSecond` | Input row rate. |
| `StreamProcessedRowsPerSecond` | Processing row rate. |
| `StreamBatchDuration` | Streaming batch duration. |
| `KafkaAvgOffsetsBehindLatest` | Estimated average source-offset distance from latest offsets. |
| `KafkaMaxOffsetsBehindLatest` | Estimated maximum source-offset distance from latest offsets. |
| `KafkaEstimatedBytesBehindLatest` | Spark Kafka source's estimated bytes behind latest, when available. |

**Logs vs metrics:** the application uses Python `print` messages and exception tracebacks, while custom numerical measurements are sent using `boto3` `PutMetricData`. Configure EMR log publishing / the CloudWatch Agent and IAM permissions separately if you want driver and executor logs delivered to CloudWatch Logs. A metric publishing call does not automatically publish application logs.

Suggested alarms include sustained batch failures, increasing quarantine counts, high batch duration, and growing Kafka offset lag. Set thresholds from observed baseline behaviour rather than copying arbitrary example values.

## 🔐 Security and configuration

The application reads these key settings from environment variables and / or AWS Secrets Manager:

| Variable | Purpose |
|---|---|
| `AWS_REGION` | AWS region used by AWS SDK clients. |
| `CONFLUENT_SECRET_ID` | Secrets Manager secret identifier. |
| `KAFKA_BOOTSTRAP_SERVERS` | Confluent Kafka broker endpoint. |
| `KAFKA_API_KEY` | Kafka API key (secret value; never commit). |
| `KAFKA_API_SECRET` | Kafka API secret (never commit). |
| `KAFKA_TOPIC` | Topic to consume; default in code is `fastag.transactions`. |
| `CHECKPOINT_DIR` | Persistent S3 checkpoint directory. |
| `S3_WAREHOUSE` | Iceberg warehouse location. |
| `GLUE_DATABASE` | Glue Catalog database. |
| `MAX_OFFSETS_PER_TRIGGER` | Upper bound for Kafka records read per micro-batch. |
| `SPARK_SHUFFLE_PARTITIONS` | Intended Spark SQL shuffle partition setting; application code must apply it to Spark configuration. |
| `ENABLE_CLOUDWATCH_METRICS` | Enables or disables custom metrics. |
| `CLOUDWATCH_NAMESPACE` | CloudWatch metric namespace. |
| `PIPELINE_RUN_ID` | Airflow execution identifier passed to the application. |
| `GIT_COMMIT_SHA` | Optional code version used in lineage records. |

Security practices:

- Store Confluent API credentials in AWS Secrets Manager; never commit them to Git or pass them as command-line arguments.
- Give the Airflow execution identity only the permissions needed to create / describe / submit / cancel EMR resources.
- Give the EMR EC2 instance profile access to the required S3 prefixes, Glue catalog, Secrets Manager secret, and CloudWatch metrics / logs.
- Restrict Kafka service-account ACLs to the required topic and consumer operations.
- Keep `.env` and `.env.docker` files out of source control; commit a redacted `.env.example` instead.

## 🚀 Deployment walkthrough

1. **Provision AWS resources:** Create the S3 bucket / prefixes, Glue database, EMR roles, EC2 instance profile, networking, and CloudWatch permissions. Terraform can manage repeatable infrastructure where configured.
2. **Configure Confluent Cloud:** Create the Kafka cluster and `fastag.transactions` topic, define the event schema, create a service account and cluster-scoped API key, and grant required topic permissions.
3. **Store credentials:** Put the bootstrap server, API key, and API secret in AWS Secrets Manager. Verify the EMR role can read the secret.
4. **Prepare application artifacts:** Ensure `spark_stream.py`, `spark_common.py`, and all imported project modules are included at the paths expected by the application. Build `fastag_python_libs.zip` with package paths at the ZIP root.
5. **Upload to S3:** Upload the main script and Python ZIP to `jobs/fastag-lakehouse/`.
6. **Configure Airflow:** Set the required environment variables, configure AWS authentication for the Airflow worker, and define the DAG dependency so cluster creation precedes EMR Step submission.
7. **Submit the EMR Step:** Use `command-runner.jar` to execute `spark-submit` in YARN cluster mode. Airflow records the Step ID and monitors its terminal state.
8. **Run a bounded test:** Use `--available-now` to process currently available data and terminate after catching up. Alternatively, the application supports a 10-second processing-time trigger; `--run-for-seconds` can bound a live demo window.
9. **Validate outputs:** Check Bronze, Quarantine, Silver, Gold, quality, run, and lineage tables through Spark SQL or Trino. Verify checkpoint progress and CloudWatch metrics.

## 🗂️ Suggested repository layout

Adapt this layout to the files present in your actual repository:

```text
fastag-emr-lakehouse-lab/
├── dags/
│   └── fastag_lakehouse_dag.py
├── scripts/
│   └── spark_stream.py
├── src/                         # Optional reusable Python package
│   └── fastag/
├── spark_common.py              # If kept beside the main script
├── requirements.txt
├── .env.example                 # Redacted placeholders only
├── terraform/                   # If infrastructure code is in this repo
├── docs/
│   └── images/
│       ├── fastag-architecture.svg
│       ├── execution-flow.svg
│       └── aws-service-visuals.svg
└── README.md
```

## 🛠️ Implementation hardening notes

The uploaded `spark_stream.py` is the basis for this README. Before describing the pipeline as production-ready, review these items in the deployed code:

- The uploaded `merge_bronze()` catches an exception and only prints it. Re-raise write failures so `foreachBatch` fails and Spark can retry the micro-batch instead of continuing as if Bronze committed.
- Use the DataFrame's associated `df.sparkSession` consistently for temporary-view registration, SQL execution, and cleanup; local temporary views are session-scoped.
- Add `try/finally` cleanup for temporary views in Quarantine, Silver, quality, run-audit, and lineage writes.
- Give Bronze and Quarantine a stable Kafka source-generation identity if the Kafka cluster/topic can be recreated; topic + partition + offset can collide across separate topic histories.
- Confirm Gold refresh operations are retry-safe. The current pattern deletes affected dates and then appends recomputed aggregates.
- Prevent overlapping Airflow runs from launching concurrent writers against the same logical checkpoint.

These are hardening recommendations, not claims that every item is already implemented in the uploaded file.

## 🧪 Validation and operational checklist

- [ ] EMR Spark version and Kafka connector / Scala versions are compatible.
- [ ] EMR can resolve and reach the Confluent bootstrap endpoint on the required port.
- [ ] Kafka credentials belong to the active cluster and have the necessary topic permissions.
- [ ] Airflow and EMR use the correct AWS identities and regions.
- [ ] S3 script and Python ZIP paths exist and contain the deployed version.
- [ ] Checkpoint path is persistent and unique to this logical query / source generation.
- [ ] Only one active query writes to a given checkpoint directory.
- [ ] Bronze and Quarantine merge keys distinguish source generations if Kafka topics can be recreated.
- [ ] All write failures propagate; do not swallow exceptions from Bronze / Quarantine / Silver writes.
- [ ] Replaying a micro-batch does not duplicate Bronze, Quarantine, or Silver records.
- [ ] CloudWatch metrics and (separately configured) EMR application logs are visible.
- [ ] Gold recomputation is safe to retry if a batch fails part-way through its multi-table writes.

## 🧠 Key concepts for interview / revision

- **EMR Cluster:** Managed compute infrastructure for running Spark.
- **EMR Step:** A command submitted to an EMR cluster; in this design it invokes `spark-submit` through `command-runner.jar`.
- **Spark Driver:** Coordinates execution plans, jobs, stages, and tasks.
- **Spark Executors:** Execute distributed tasks on worker nodes.
- **Kafka partition / offset:** Partitioning enables parallel consumption; offsets identify positions within each partition.
- **`foreachBatch`:** Runs custom batch logic for each streaming micro-batch; by default, sink writes are at-least-once and must be idempotent.
- **Checkpoint:** Durable Spark query progress and recovery metadata; not the Kafka consumer-group offset store.
- **DLQ / Quarantine:** Preserves rejected events with a reason so they can be investigated and replayed.
- **Iceberg `MERGE`:** Supports insert / update logic on lakehouse tables and enables replay-safe sink patterns when keys are designed correctly.
- **CloudWatch:** Observability for metrics, alarms, and logs when log delivery is configured.

## 📚 Useful documentation

- [Apache Spark 3.5.6 Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)
- [Spark Kafka Integration](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)
- [Amazon EMR — Submit Spark applications](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-submit-step.html)
- [AWS Glue Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/catalog-and-crawler.html)
- [Amazon CloudWatch — PutMetricData](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_PutMetricData.html)
- [AWS Architecture Icons](https://aws.amazon.com/architecture/icons/)
- [Apache Iceberg — Spark Writes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Confluent Cloud — Kafka client configuration](https://docs.confluent.io/cloud/current/client-apps/config-client.html)

## 📝 Project description (portfolio / resume)

**FASTag Event-Driven Lakehouse Platform** — Built a Kafka-to-lakehouse streaming pipeline using Confluent Cloud, PySpark Structured Streaming on Amazon EMR, and Apache Iceberg on Amazon S3. Implemented Bronze/Silver/Gold data layers, schema and business-rule validation, quarantine handling, customer enrichment, version-aware deduplication and MERGE-based writes. Orchestrated Spark applications using Airflow EMR Steps and added S3 checkpoint recovery, AWS Glue catalog integration, CloudWatch metrics, data-quality audits and dataset lineage. Starburst Trino provides SQL access to curated tables.

---

<div align="center">

**Built as a hands-on Data Engineering portfolio project.**

</div>
