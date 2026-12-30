# FASTag EMR Lakehouse — Code Walkthrough and Docker Desktop Airflow

This guide explains the supplied source tree and adds a Docker Desktop deployment for local Airflow. It is written against the actual project files in this repository.

## 1. Runtime architecture: which machine executes each program?

```text
LINUX HOST (your 16 CPU / 16 GB RAM machine)
  ├── .venv: producer.py
  │      └── sends synthetic events over TLS to Confluent Cloud
  │
  ├── Docker Desktop / Docker Compose
  │    ├── airflow-apiserver     -> UI/API on localhost:8080
  │    ├── airflow-scheduler     -> schedules tasks; LocalExecutor runs PythonOperator tasks here
  │    ├── airflow-dag-processor-> imports and parses DAG files
  │    ├── airflow-triggerer     -> handles deferrable operators (kept for normal Airflow shape)
  │    └── postgres              -> Airflow metadata DB (not FASTag data)
  │          |
  │          | boto3 over HTTPS; host AWS SSO profile is mounted read/write
  │          v
  │       AWS APIs: S3 upload, EMR create/step/status/terminate
  │
  └── Terraform + AWS CLI (run on host)

AWS CLOUD
  ├── Confluent Cloud Kafka + Schema Registry
  │
  ├── Short-lived Amazon EMR on EC2
  │    └── Spark driver/executors on YARN
  │          ├── Kafka source (SASL_SSL)
  │          ├── Bronze/Silver/Quarantine/Gold transformations
  │          ├── Iceberg commits and Glue metadata updates
  │          └── CloudWatch metrics
  │
  ├── S3: Iceberg warehouse + durable Spark checkpoint + EMR logs + uploaded job code
  ├── Glue Data Catalog: Iceberg databases/tables
  ├── Secrets Manager: Confluent bootstrap/key/secret for EMR
  └── CloudWatch: EMR logs, metrics and alarms

READ-ONLY QUERY CLIENTS
  ├── Starburst Galaxy (Trino)
  └── Amazon Athena
       Both read S3 Iceberg data using Glue metadata.
```

**Critical distinction:** Airflow does not run the Spark transformations. The Airflow Python task uses `boto3` to ask AWS to create an EMR cluster, upload the job code to S3, submit a Spark step and monitor it. Spark runs remotely on EMR. The Airflow Docker containers do not need Java, PySpark, the Kafka producer library or Iceberg JARs.

The project ZIP originally contained `scripts/start_airflow.sh`, which starts Airflow with `airflow standalone` in a local Python environment. It did not contain Docker Compose files. The added `docker-compose.yaml` and `Dockerfile.airflow` below provide the Docker Desktop path. Do not run the old standalone script at the same time as the Compose deployment; that would create a second Airflow instance and possibly a second metadata database.

## 2. Docker Desktop files added for Airflow

- `Dockerfile.airflow`: extends the official Airflow 3.4.0 Python 3.11 image and installs the project's Airflow requirements using the matching Airflow constraints file.
- `docker-compose.yaml`: runs PostgreSQL, API server, scheduler, DAG processor, triggerer and a one-shot database-init service. It uses `LocalExecutor`, so it does not need Redis or Celery workers for this single-machine learning lab.
- `.env.airflow.example`: non-secret AWS/EMR settings passed to Airflow containers. It deliberately does not contain Kafka API secrets.
- `.env.docker.example`: Docker Compose interpolation values (UID, Fernet key and JWT secret).
- `airflow/docker-runtime/`: host-mounted Airflow home/log location and generated SimpleAuthManager password file.

### Why LocalExecutor?

The DAGs use ordinary synchronous `PythonOperator` tasks and only need a small amount of local orchestration capacity. `LocalExecutor` starts task processes from the scheduler container. It avoids Redis and separate Celery worker containers, conserving memory on a 16 GB workstation. This is a local development setup, not an HA production Airflow deployment.

### Docker Desktop setup commands

From the repository root:

```bash
cp .env.airflow.example .env.airflow
cp .env.docker.example .env.docker
mkdir -p airflow/docker-runtime

# Set the current Linux UID so files written into bind mounts are owned correctly.
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env.docker

# Generate the Fernet key and API JWT secret; paste the values into .env.docker.
python3 -c 'import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())'
openssl rand -hex 32
```

Edit `.env.airflow` and set the Terraform outputs: `S3_BUCKET`, `S3_WAREHOUSE`, `GLUE_DATABASE`, `EMR_SUBNET_ID`, the three EMR roles/profile, and `CONFLUENT_SECRET_ID`. These are configuration identifiers, not Kafka passwords.

Edit `.env.docker` and replace both random-secret placeholders. Do not commit `.env.airflow` or `.env.docker`.

Login to AWS SSO on the Linux host before starting Airflow:

```bash
aws sso login --profile fastag-lab
aws sts get-caller-identity --profile fastag-lab
```

Docker Compose bind-mounts `~/.aws` into `/home/airflow/.aws`, so the task process in the scheduler container can use the same named SSO profile and token cache. The mount is read/write because the AWS SSO token provider can refresh its local cache. Keep the host `.aws` directory private and run this only on a trusted workstation. After SSO credentials expire or need re-authentication, run `aws sso login` on the host again.

Build and initialize once:

```bash
docker compose --env-file .env.docker -f docker-compose.yaml build
docker compose --env-file .env.docker -f docker-compose.yaml up airflow-init
```

Start Airflow:

```bash
docker compose --env-file .env.docker -f docker-compose.yaml up -d

docker compose --env-file .env.docker -f docker-compose.yaml ps
docker compose --env-file .env.docker -f docker-compose.yaml logs -f airflow-apiserver
```

Open `http://localhost:8080`. Airflow 3's SimpleAuthManager generates the `admin` password and prints it in the API server logs on first startup. It also persists the password file under `airflow/docker-runtime/`. Read that file if you need the password again:

```bash
cat airflow/docker-runtime/simple_auth_manager_passwords.json.generated
```

Verify that the scheduler container can use AWS SSO:

```bash
docker compose --env-file .env.docker -f docker-compose.yaml exec airflow-scheduler \
  python -c "import boto3; print(boto3.Session(profile_name='fastag-lab', region_name='ap-south-1').client('sts').get_caller_identity())"
```

Stop containers without deleting the PostgreSQL metadata volume:

```bash
docker compose --env-file .env.docker -f docker-compose.yaml down
```

Do not use `down --volumes` unless you intentionally want to delete the local Airflow metadata database. That database stores DAG/task run history, not FASTag Bronze/Silver/Gold data.

### Docker resource sizing

On a 16 GB machine, allocate approximately 5–6 GB RAM and 3–4 CPUs to Docker Desktop for the Airflow stack, leaving memory for Linux and the local producer. The EMR Spark compute runs in AWS, not in Docker. Airflow's official Docker quick start recommends at least 4 GB available to Docker and describes the Compose topology as a learning/development setup, not a production deployment.

## 3. Configuration files and dependencies

### `.env.example`

This is the developer-side settings file used by `scripts/run_producer.sh` and optional local Spark testing. It contains the Confluent Kafka and Schema Registry API credentials for the producer. Keep it local and untracked.

### `.env.airflow`

A separate, smaller environment file used by Compose. It has AWS region/profile, S3/Glue identifiers, EMR configuration, checkpoint URI, CloudWatch settings and the Secrets Manager ARN. It does not need the Kafka API key/secret: EMR retrieves those at runtime from Secrets Manager using its EC2 instance profile.

### `requirements.txt` vs `requirements-airflow.txt`

- `requirements.txt`: host producer dependencies (`confluent-kafka`, `python-dotenv`), boto3 and optional local PySpark smoke testing.
- `requirements-airflow.txt`: Airflow core plus standard and Amazon providers. The Dockerfile installs these inside the Airflow image.
- EMR has its own Spark runtime and EMR-provided Iceberg runtime; do not install another Iceberg runtime JAR into EMR.

## 4. Event contract: `schema/fastag_transaction.json`

This JSON Schema defines the event contract. `required` means a property must appear in the JSON object. Some fields allow a JSON `null` value because their type is `["string", "null"]` or `["number", "null"]`; that makes the message structurally valid but it can still fail a business rule in Spark. For example, `toll_plaza_id: null` passes the declared type union but fails the Spark toll-plaza check.

`additionalProperties: false` rejects unknown properties. This is useful for strict contracts, but it means a producer adding a new property must first register a compatible schema and coordinate the Spark parser/schema update.

## 5. Producer code: `src/producer.py`

The producer runs on the Linux host, not in Airflow and not on EMR.

1. `load_dotenv(ROOT / ".env")` loads local producer settings.
2. `required_env()` fails early if a Kafka or Schema Registry credential is missing.
3. `build_event()` creates a synthetic FASTag payload: IDs, customer, vehicle class/registration, plaza/lane, status, amount and event time. Event times are randomly distributed over the previous 72 hours, which helps exercise late-arriving data.
4. The `bad` branch deliberately introduces semantic defects: negative amount, unknown status, missing plaza or missing event time. These values are allowed by parts of the JSON Schema, so they can reach Spark and be quarantined.
5. CLI options control test volume: `--count`, `--rate`, `--bad-rate` and `--duplicate-rate`.
6. Kafka producer configuration uses `SASL_SSL` + `PLAIN`, `acks=all`, idempotent producer mode, Zstandard compression and a short linger. Idempotent producer mode protects producer retries; it does not provide end-to-end exactly-once semantics across Iceberg writes.
7. `SchemaRegistryClient` and `JSONSerializer` validate the event and register the value schema automatically for this lab.
8. `producer.produce()` is asynchronous. `poll(0)` runs delivery callbacks while the loop is active; `flush(60)` waits for queued messages and delivery callbacks before the program exits.
9. The Kafka record key is `transaction_id`. Same-key events are routed to the same Kafka partition under normal keyed partitioning, preserving order within that partition.
10. A generated duplicate copies an earlier event, preserves its `transaction_id`, and changes its `event_id`. This simulates repeated business transactions for Silver deduplication.

Example:

```bash
./scripts/run_producer.sh --count 1000 --rate 50 --bad-rate 0.02 --duplicate-rate 0.03
```

## 6. Spark common utilities: `src/spark_common.py`

### `required_env(name)`

Reads an environment variable and raises a clear error if a required setting is missing. It prevents obscure failures later in Spark startup.

### `table_names()`

Builds fully qualified names under `glue_catalog.<GLUE_DATABASE>`. The mapping centralizes table identifiers so the streaming job and maintenance job do not hard-code different names.

### `create_spark(app_name)`

Creates the `SparkSession` and configures:

- Kafka Structured Streaming connector for Spark 3.5.8.
- Iceberg Spark extensions for `MERGE`, `DELETE` and Iceberg procedures.
- `glue_catalog` as an Iceberg `SparkCatalog` backed by AWS Glue.
- `S3FileIO` and the S3 warehouse URI.
- UTC timestamp behavior.
- AQE, skew-join handling and dynamic partition pruning.
- Optional OpenLineage Spark listener.

Local smoke tests need Iceberg JARs downloaded as Maven packages. EMR 7.14 already supplies the compatible Iceberg runtime, so `EMR_MODE=true` prevents the application from downloading a duplicate Iceberg runtime. The Kafka Spark connector is still requested by the job.

### `ensure_tables(spark)`

Creates the Glue namespace and the eight Iceberg tables if they do not exist:

- `bronze_transactions`: raw serialized payload, topic/partition/offset and ingestion time.
- `silver_transactions`: validated current transaction state, customer enrichment and source coordinates.
- `quarantine_transactions`: rejected payload and reason.
- `dim_customers`: synthetic customer lookup/dimension.
- `gold_toll_daily`: daily plaza/vehicle-class aggregates.
- `data_quality_results`: rule-level pass/fail counts.
- `pipeline_runs`: per-run/per-microbatch counts and status.
- `pipeline_lineage`: source-to-target dataset edges and offset ranges.

The default Iceberg table properties set format version 2, Parquet, Snappy and a 64 MiB target file size. These are targets/settings, not guarantees that every file will be exactly 64 MiB.

### `ensure_customer_dimension(spark)`

Creates 1,000 synthetic customer profiles with a fixed random seed. The same seed generates the same reference dimension each time. The streaming job calls it automatically if the table is absent. `src/bootstrap_customers.py` is a separate convenience script to build/reload the dimension manually.

## 7. Streaming application: `src/spark_stream.py`

### 7.1 `EVENT_SCHEMA`

A Spark `StructType` describing the JSON body expected from the producer. It is the schema used by `from_json()`. It is a static Spark parser schema; the code does not dynamically fetch the schema version for every record from Schema Registry.

### 7.2 `decode_payload(batch_df)`

Confluent's serializer puts a five-byte envelope before the JSON data: one magic byte followed by a four-byte schema ID. The UDF checks that the first byte is the expected magic byte and decodes the bytes after position 5 as UTF-8 JSON. It keeps the original full Kafka value separately as Base64 in Bronze.

The schema ID is not resolved against Schema Registry by this function. Schema Registry validates producer writes; Spark currently parses the payload with the local `EVENT_SCHEMA`. This is adequate for the fixed learning contract but should be upgraded for dynamic schema evolution.

### 7.3 `add_parse_and_quality_columns(bronze)`

Uses `from_json(payload_json, EVENT_SCHEMA)` to turn JSON text into a nested `event` struct, then flattens event fields into columns. It converts `event_time` to Spark timestamp and creates `rejection_reason` using multiple `when()` expressions. `concat_ws("|", ...)` joins all applicable reasons so one row can report more than one failure.

### 7.4 Bronze and quarantine merges

`merge_bronze()` and `merge_quarantine()` use the Kafka source identity `(topic, partition, offset)` as the merge key. If a Spark microbatch is retried, a source Kafka record is not inserted a second time into those tables.

### 7.5 `merge_silver()`

Uses `transaction_id` as the business key. It updates an existing row only if the source event is newer: higher `event_version`, or the same version with a later event timestamp, or the same timestamp with a higher Kafka offset. This avoids an older replay overwriting a newer current state.

### 7.6 `process_batch(batch_df, batch_id, ...)`

This function is passed to `foreachBatch`. Spark calls it once for each microbatch. Its main sequence is:

1. Ignore an empty batch.
2. Persist the batch so repeated count/write actions do not recompute the Kafka source multiple times.
3. Decode the Confluent envelope and assemble the Bronze columns, including original raw bytes in Base64.
4. Count input rows and merge them into Bronze.
5. Parse JSON and split initial business-valid vs invalid records.
6. Left-join semantic-valid rows to the customer dimension; missing customer references are sent to quarantine.
7. Write quarantine rows using source coordinates as an idempotency key.
8. Evaluate quality rules and persist rule-level results.
9. Deduplicate within the current batch by transaction ID, sorting by event version, event time and Kafka offset descending.
10. Find prior Silver event dates for the affected transactions, construct Silver rows and merge them into Silver.
11. Rebuild Gold aggregates for affected old/new event dates to account for late events and updates.
12. Upsert pipeline run metrics and dataset lineage records.
13. Publish CloudWatch counters and release persisted DataFrames.

`valid_count` is the count of valid enriched input rows before duplicate removal. `deduplicated_count` is the number of unique transaction rows selected for the Silver merge. They are expected to differ when the input contains duplicates.

The code currently computes some quality counts using separate Spark actions, which is understandable for learning but creates extra scans. A production optimization is to calculate all rule counts in one aggregation.

**Reliability caveat:** Bronze, quarantine, Silver, Gold and operations tables are separate Iceberg commits; there is no single distributed transaction across all of them. The source checkpoint advances only after `foreachBatch` completes. The merges are intended to make retrying safe. However, Gold refresh is currently a `DELETE` followed by an `APPEND`, not an atomic replace-partition operation. A crash between those statements can temporarily leave a Gold date empty, and a replay must be explicitly tested. For stronger production recovery, replace this with an atomic Iceberg `MERGE`/replace-partition strategy and persist the prior and new affected-date set as part of batch state.

### 7.7 `refresh_gold_for_dates()`

For each affected event date, deletes existing Gold rows for that date, aggregates Silver by date/plaza/vehicle class, then appends the rebuilt aggregate rows. Rebuilding only affected dates avoids recomputing the entire history. Do not run two writers for the same Gold table/date concurrently.

### 7.8 Operations tables and CloudWatch

`upsert_quality_metrics()`, `upsert_run_record()` and `upsert_lineage_records()` use Iceberg `MERGE` so a retried batch updates the existing run/batch/rule record rather than adding another copy. `publish_cloudwatch_metrics()` sends counts and duration. `CloudWatchStreamingListener` sends Spark progress rates/durations and source offset-behind-latest estimates. These source offset metrics are not the same as a separately queried Kafka consumer-group lag metric.

### 7.9 `main()` and Spark trigger modes

1. Parse CLI mode: `--available-now` or `--run-for-seconds N`.
2. On EMR, read `CONFLUENT_SECRET_ID` from Secrets Manager and parse the JSON secret for Kafka bootstrap/API values.
3. Create the Spark session, listener, Glue/Iceberg tables and customer dimension.
4. Configure Kafka SASL_SSL/PLAIN and subscribe to the configured topic.
5. Read the source with `maxOffsetsPerTrigger` and `failOnDataLoss=true`.
6. Set the durable `checkpointLocation` in S3.
7. Run `foreachBatch(process_batch)`.
8. `availableNow=True` processes currently available records (possibly many microbatches) and exits. Without that flag, the code uses a 10-second processing-time trigger. The continuous-demo option stops after the configured duration.

`startingOffsets=earliest` applies when a new checkpoint is created. When a checkpoint already exists, Spark resumes from its recorded offsets; changing `startingOffsets` does not rewind an established checkpoint. Do not delete or casually change the S3 checkpoint path.

## 8. Airflow DAG code

### `airflow/dags/fastag_emr_lakehouse.py`

The file defines three manually triggered DAGs:

- `fastag_emr_ingestion`: upload job code -> create EMR -> submit `spark_stream.py --available-now` -> terminate EMR.
- `fastag_emr_iceberg_maintenance`: upload code -> create EMR -> run `maintenance.py --compact --expire-days 7` -> terminate EMR. Run only when ingestion is paused and retention is understood.
- `fastag_emr_continuous_30m_demo`: upload code -> create EMR -> run Spark with `--run-for-seconds 1800` -> terminate EMR.

`PythonOperator` means the callable is ordinary Python running in the scheduler's execution environment. `>>` defines task order. `TriggerRule.ALL_DONE` means the termination task is eligible after the upstream Spark task succeeds, fails or is skipped, which is important for avoiding forgotten clusters. A 15-minute EMR idle termination policy is a second safety net.

All DAGs use `max_active_runs=1` so two copies of the same DAG do not create overlapping EMR jobs. The `schedule=None` value means manual-only; no automatic schedule is active yet.

### `airflow/dags/fastag_emr_utils.py`

- `_env()`: reads mandatory Airflow container environment values.
- `_session()`: creates a boto3 session using the named AWS profile and region. With Docker Compose, the host AWS config and SSO cache are mounted into the container.
- `upload_artifacts()`: builds a ZIP containing `spark_common.py`, then uploads it and the Spark entrypoints to `s3://<bucket>/jobs/fastag-lakehouse/`. `producer.py` is not uploaded because it runs on the host. `spark_common.py` is shipped using Spark's `--py-files` option so the entrypoint can import it on EMR.
- `_cluster_overrides()`: constructs the `RunJobFlow` request: EMR release, Spark/Iceberg configuration, primary/core instance groups, IAM role/profile, logging, managed scaling, idle termination and tags.
- `create_emr_cluster()`: calls `run_job_flow`, pushes the cluster ID to Airflow XCom, and waits until the cluster is ready.
- `run_emr_step()`: constructs the `spark-submit --master yarn --deploy-mode cluster` command, passes non-secret environment settings to the Spark driver, submits `command-runner.jar` as an EMR step, stores the step ID in XCom and polls until it completes or fails. Kafka credentials are not included in the command; the EMR application gets them from Secrets Manager.
- `terminate_emr_cluster()`: reads the cluster ID from XCom and requests cluster termination. If this task cannot terminate the cluster, EMR idle auto-termination is the fallback.

### Why Airflow needs AWS credentials but EMR has a different identity

Airflow's local Docker scheduler needs AWS control-plane permissions to upload application code and call EMR APIs. It uses your local AWS SSO profile. Once EMR starts, the Spark code uses the EMR EC2 instance profile to read/write S3, Glue, Secrets Manager and CloudWatch. Do not copy AWS access keys into the DAG or pass them as Spark command-line arguments.

## 9. Terraform files

- `infra/versions.tf`: pins Terraform and AWS/random provider version ranges.
- `infra/variables.tf`: exposes region, project prefix, Glue database, Athena scan cutoff and VPC CIDRs.
- `infra/main.tf`: creates the encrypted/private S3 lakehouse bucket, Glue database, Athena workgroup, VPC/subnet/Internet Gateway/S3 gateway endpoint, EMR service role, EMR EC2 role/instance profile, managed-scaling role, Secrets Manager secret, CloudWatch log group and alarms.
- `infra/outputs.tf`: prints S3 warehouse, Glue database, subnet, IAM role/profile, secret ARN and CloudWatch identifiers for configuration files.
- `infra/terraform.tfvars.example`: example input values; copy it to `terraform.tfvars` and review `terraform plan` before applying.

Terraform creates a Secrets Manager secret container but deliberately does not store the Confluent secret value in Terraform state. You add the secret value separately. EMR reads the secret at runtime.

The VPC uses a public subnet and Internet Gateway to avoid the cost of an always-on NAT Gateway in this learning lab. This is not a production private-network design. The security groups and public IP exposure must be reviewed before adapting it for real workloads.

## 10. Maintenance code: `src/maintenance.py`

The script creates a Spark session and ensures the Glue/Iceberg tables exist. With `--compact`, it calls Iceberg `rewrite_data_files` with a 64 MiB target file size. It also calls `expire_snapshots` using the configured retention window. The DAG supplies both `--compact` and `--expire-days 7`.

Run maintenance only after pausing ingestion. Snapshot expiration can reduce time-travel/rollback history. The script does not run an explicit orphan-file cleanup, which is safer for a learning example; never remove Iceberg data/metadata using a broad S3 lifecycle rule.

## 11. The rest of the project

- `src/bootstrap_customers.py`: creates/reloads the deterministic synthetic customer dimension; normally the streaming app creates it automatically if absent.
- `scripts/run_producer.sh`: sources local `.env` and runs the host virtualenv producer.
- `scripts/run_spark.sh`: optional local Spark smoke-test launcher; production-style Spark runs use EMR via Airflow.
- `scripts/start_airflow.sh`: legacy local virtualenv/standalone launcher; do not use it when running Docker Compose Airflow.
- `sql/athena_examples.sql`: example Athena queries against the same Glue/Iceberg tables that Starburst can query.
- `docs/data_dictionary.md`: business and technical table/column definitions.
- `docs/budget-checklist.md`: cost hygiene reminders.
- `.github/workflows/ci.yml`: basic automated code/test validation on GitHub.

## 12. Recommended code-learning order

1. Read the JSON Schema and `producer.py`; publish 100 events and inspect Confluent.
2. Read `spark_common.py`; understand the Glue catalog name and eight Iceberg tables.
3. Read `spark_stream.py` in this order: `decode_payload` -> `add_parse_and_quality_columns` -> three MERGE helpers -> `process_batch` -> `main`.
4. Read `fastag_emr_utils.py`; understand `upload_artifacts` -> `_cluster_overrides` -> `create_emr_cluster` -> `run_emr_step` -> `terminate_emr_cluster`.
5. Read the DAG; connect the Python callables with the `>>` dependencies.
6. Run one manual Airflow ingestion DAG with 1,000 test events, then query Bronze/Silver/Gold using Athena or Starburst.
7. Only after successful restart testing, try the continuous 30-minute DAG and maintenance DAG.

## 13. Operational warnings / boundaries

- This is a production-style learning environment, not a production HA system.
- Local Airflow and its PostgreSQL metadata DB are single-machine services. Back them up if you care about local DAG history.
- Airflow task code runs in the scheduler container with LocalExecutor. It is not executed inside the API-server or DAG-processor container.
- SSO sessions expire. Re-run `aws sso login --profile fastag-lab` on the host and then rerun/clear failed Airflow tasks if necessary.
- The S3 Spark checkpoint is state. Preserve it across EMR cluster replacement.
- `availableNow` is bounded micro-batch streaming, not a 24/7 stream. The 30-minute DAG is a controlled continuous demonstration.
- Use one EMR writer at a time for these Iceberg tables. Athena and Starburst should be read-only initially.
- Do not commit `.env`, `.env.airflow`, `.env.docker`, `terraform.tfvars`, credentials, AWS SSO caches or generated runtime files.
