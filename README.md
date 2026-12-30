# FASTag Event-Driven Lakehouse Lab — Confluent Cloud + EMR + Iceberg

A production-style learning project using synthetic FASTag transactions. The pipeline sends events to Confluent Cloud, processes them on short-lived Amazon EMR on EC2 clusters, and stores Bronze/Silver/Gold Apache Iceberg tables in Amazon S3 with AWS Glue as the catalog. Docker Desktop-hosted Apache Airflow orchestrates EMR; Starburst Galaxy and Athena query the lakehouse.

> **Cost posture:** AWS budget assumed USD 160. Confluent trial credit assumed USD 400. Starburst's public trial page advertises USD 500 usage credits. Credits have conditions/expiry; do not treat any trial as a permanent free tier. AWS Budget alerts are not spending caps.

## 1. Architecture

```text
Python synthetic producer (Linux)
          |
          v
Confluent Cloud Kafka + Schema Registry
          |
          | SASL_SSL / Kafka protocol
          v
Apache Airflow on Docker Desktop (Linux host, LocalExecutor)
  |  uploads code to S3; calls EMR APIs; monitors steps
  v
Ephemeral Amazon EMR on EC2 (EMR 7.14.0)
  |-- Spark 3.5.8 / YARN / Iceberg 1.10.1
  |-- Spark Structured Streaming availableNow micro-batches
  |-- Kafka source offsets + durable S3 checkpoint
  |-- MERGE / validation / enrichment / aggregates
  v
Amazon S3 lakehouse + AWS Glue Data Catalog
  |-- Bronze: raw payload + topic/partition/offset
  |-- Silver: validated, deduplicated, enriched transactions
  |-- Quarantine: rejected records + reason
  |-- Gold: daily toll/vehicle-class aggregates
  |-- Operations: pipeline_runs, data_quality_results, pipeline_lineage
  |
  +--> Starburst Galaxy (Trino SQL; AWS Glue + Iceberg catalog)
  +--> Amazon Athena (optional SQL fallback)
  +--> CloudWatch (EMR logs and custom counters)
```

### Why this design

- **Confluent Cloud:** managed Kafka and Schema Registry; no local broker to maintain.
- **EMR on EC2:** real EMR cluster, YARN, Spark, executor sizing and managed scaling practice.
- **Airflow local:** avoids MWAA charges. Airflow calls AWS APIs from your Linux host.
- **Short-lived EMR:** each Airflow run creates a 3-node cluster, processes the current Kafka backlog with `availableNow`, then terminates. The checkpoint remains in S3.
- **AWS S3 + Glue:** durable storage and shared table metadata.
- **Starburst Galaxy:** a separate Trino-based query service; its trial access/usage credits should be checked in the account before running large queries.

This is production-like, not production-equivalent: the local Airflow host is a single point of failure, the example cluster is small, and there is no private multi-account network or HA control plane.


## Docker Desktop Airflow (recommended for this workstation)

The original `scripts/start_airflow.sh` is a local virtualenv/`airflow standalone` option. For Docker Desktop, use the added `Dockerfile.airflow`, `docker-compose.yaml`, `.env.airflow.example` and `.env.docker.example` instead. See [the detailed code walkthrough and Docker instructions](docs/CODE_WALKTHROUGH_DOCKER_AIRFLOW.md).

The Compose stack uses Airflow 3.4.0 + Python 3.11, PostgreSQL and `LocalExecutor` (no Redis/Celery worker). It mounts only `airflow/dags`, `src`, the local Airflow runtime directory and `~/.aws`. The scheduler container runs the `PythonOperator` callables and uses the mounted AWS SSO profile to call AWS APIs. Spark itself executes on EMR.

## 2. Version matrix

| Component | Version / choice |
|---|---|
| Python | 3.11 |
| Java on local host | OpenJDK 17 |
| Airflow | 3.4.0 (separate virtualenv) |
| EMR | `emr-7.14.0` |
| Spark on EMR | 3.5.8 |
| Iceberg on EMR | 1.10.1-amzn-1 (EMR-provided) |
| Scala | 2.12 |
| Confluent producer client | `confluent-kafka` Python package |
| AWS catalog | Glue Data Catalog |
| Query | Starburst Galaxy / Athena |

The Spark and Iceberg versions are deliberately matched to EMR 7.14. On EMR, the job does **not** download a second Iceberg runtime JAR. Locally, the script uses matching Maven artifacts for smoke tests.

## 3. Resource sizing

Initial EMR configuration:

| Role | Count | Instance | Why |
|---|---:|---|---|
| Primary | 1 | `m7g.large` | EMR/YARN coordination and Spark driver |
| Core | 2 | `m7g.large` | Initial executor capacity and HDFS/YARN core services |
| Managed scaling | 2–4 core/task units | same family | Allows bounded expansion while observing YARN/Spark |

`m7g.large` is a small Graviton/ARM-based node. It is adequate for a controlled learning dataset, not a production FASTag load claim. Confirm the selected instance is available in your chosen Availability Zone and inspect exact Mumbai rates in AWS Pricing Calculator. The primary node cannot be scaled by EMR managed scaling; the min/max settings apply to core/task capacity. Spark dynamic allocation controls executors inside the available cluster; EMR managed scaling changes the EC2 core/task capacity. Both are enabled and bounded in this starter.

Your Linux machine runs Airflow and the producer, not Spark's heavy distributed compute. Keep local Spark at `local[4]` for optional small smoke tests. Avoid running Marquez/Docker and other memory-heavy services concurrently on 16 GB unless needed.

## 4. Cost guardrails

Example allocation of the USD 160 AWS budget (planning caps, not quoted prices):

| Service | Planning cap |
|---|---:|
| EMR + EC2 + EBS | $70 |
| S3, requests and transfer | $15 |
| Athena | $10 |
| CloudWatch | $8 |
| Secrets Manager, public IPv4 and miscellaneous | $7 |
| Unallocated buffer | $50 |
| **Total** | **$160** |

EMR on EC2 costs the EMR service charge **plus** EC2 and EBS. The price changes by region, instance type and storage, and is billed per second with a one-minute minimum. Use the [AWS EMR pricing page](https://aws.amazon.com/emr/pricing/) and [AWS Pricing Calculator](https://calculator.aws/) for the actual `ap-south-1` estimate. The Terraform stack intentionally avoids NAT Gateway and MWAA. It creates a public subnet so ephemeral EMR nodes can reach Confluent Cloud/Maven and an S3 Gateway endpoint for S3 traffic. EMR creates its managed security groups; review the generated rules, do not attach a key pair for this no-SSH learning flow, and do not use this public-subnet pattern as a production security design. Public IPv4 and data transfer can still cost money.

Suggested cost controls:

1. AWS monthly budget USD 160; alerts at $80, $120 and $144. Alerts do not shut resources down.
2. Start with 10–20 total EMR cluster-hours in the first test period; review Cost Explorer before adding hours.
3. One cluster at a time; Airflow `max_active_runs=1`.
4. EMR idle timeout 900 seconds; Airflow always runs a termination task with `ALL_DONE`.
5. Keep CloudWatch logs for 7 days.
6. Athena workgroup has a 10 GB per-query scan cutoff.
7. No MWAA, no NAT Gateway, no always-on EMR.
8. Check Confluent's Billing/Usage page daily. The typical $400 trial expires 30 days after receipt or when credits are consumed, whichever happens first.
9. Starburst's free-trial page currently advertises $500 usage credits; validate trial terms and remaining credits in your Galaxy account.

See `docs/budget-checklist.md` before and after every test.

## 5. Prerequisites on Linux

Use Ubuntu/Debian-like commands below. Install Python 3.11, Java 17, AWS CLI v2, Terraform >=1.6, Git and curl. Keep Airflow in its own venv to avoid dependency collisions.

```bash
sudo apt update
sudo apt install -y git curl unzip build-essential openjdk-17-jdk
java -version
python3.11 --version
aws --version
terraform version
```

Install AWS CLI v2 and Terraform with their official installation guides if they are not already installed.

## 6. Confluent Cloud setup

1. Create a Confluent Cloud environment, e.g. `fastag-lab`.
2. Create a Basic Kafka cluster in AWS Mumbai (`ap-south-1`). Confluent's current region matrix lists Basic clusters and Schema Registry for Mumbai; confirm the cluster type and capacity available to your trial account.
3. Use Essentials governance / Schema Registry. Do not activate Advanced governance or extra paid connectors for this lab.
4. Create topic `fastag.transactions`, 3 partitions, replication as managed by Confluent, and a retention window long enough for the interval between lab runs. 24 hours is okay only if you run daily; for a weekend gap, select a longer permitted retention.
5. Create a Kafka API key scoped to the cluster and a Schema Registry API key.
6. Register the JSON Schema in `schema/fastag_transaction.json`. The producer has `auto.register.schemas=true` for the lab and subject naming defaults to `fastag.transactions-value`.
7. Copy the bootstrap endpoint, API key/secret, Schema Registry URL and credentials into `.env` (never commit it).

The producer uses SASL_SSL/PLAIN with idempotent producer mode and JSON Schema serialization. Synthetic events intentionally include optional business-rule defects and transaction duplicates. No real vehicle/customer/payment data is used.

## 7. AWS bootstrap with Terraform

### 7.1 AWS identity

Use AWS IAM Identity Center/SSO or a dedicated least-privilege role. Do not use root credentials.

```bash
aws configure sso --profile fastag-lab
aws sso login --profile fastag-lab
aws sts get-caller-identity --profile fastag-lab
```

The identity used by local Airflow needs permission to create/describe/add steps to/terminate the project EMR cluster, upload code to the project's S3 prefix, publish failure metrics, and `iam:PassRole` for the three project EMR roles with service-specific conditions. An example policy scaffold is `docs/airflow-execution-policy.example.json`; replace account and bucket placeholders, then tighten it to the resource ARNs returned by Terraform. Do not attach it unreviewed to a general-purpose identity.

### 7.2 Deploy resources

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars
export AWS_PROFILE=fastag-lab
terraform init
terraform fmt -check
terraform validate
terraform plan
terraform apply
```

This creates:

- private encrypted S3 lakehouse bucket (no public access; force-destroy disabled);
- Glue database;
- Athena workgroup with a per-query scan cutoff;
- dedicated VPC/public subnet/internet gateway and S3 Gateway endpoint;
- EMR service role, EC2 instance profile, managed-scaling role and scoped data/Glue/Secrets Manager permissions; the EMR cluster includes the tag required by the scoped EMR service-role policy.
- Secrets Manager secret shell (the secret value is added separately);
- 7-day CloudWatch log group.

Read outputs:

```bash
terraform output
```

Copy the values for bucket, warehouse URI, database, subnet ID, EMR service role, instance profile, secret ARN and log group into `.env`.

### 7.3 Configure the Confluent secret in AWS Secrets Manager

Create `confluent-secret.json` locally, chmod it to `600`, and keep it out of Git:

```json
{
  "KAFKA_BOOTSTRAP_SERVERS": "YOUR_BOOTSTRAP_SERVER:9092",
  "KAFKA_API_KEY": "YOUR_KAFKA_API_KEY",
  "KAFKA_API_SECRET": "YOUR_KAFKA_API_SECRET"
}
```

Then upload it to the Terraform-created secret:

```bash
chmod 600 confluent-secret.json
aws secretsmanager put-secret-value \
  --profile fastag-lab \
  --secret-id "$(terraform -chdir=infra output -raw confluent_secret_arn)" \
  --secret-string file://confluent-secret.json
```

Do not store credentials in the Terraform state, DAG source, command-line arguments, or Git. The EMR EC2 instance profile can read only this project secret.

## 8. Configure the project

```bash
cd ..
cp .env.example .env
chmod 600 .env
```

Populate all `replace-*` values in `.env`. Ensure:

- `S3_BUCKET` and `S3_WAREHOUSE` match Terraform outputs;
- `EMR_SUBNET_ID`, `EMR_SERVICE_ROLE`, `EMR_AUTOSCALING_ROLE`, and `EMR_INSTANCE_PROFILE` match Terraform outputs;
- `CONFLUENT_SECRET_ID` is the secret ARN;
- `CHECKPOINT_DIR` is an S3 URI under the project bucket;
- local producer fields and Schema Registry key are set;
- `FASTAG_PROJECT_DIR` is the absolute path to this repository.

Use a durable checkpoint path. Do not change or delete it casually: Spark uses it to resume its Kafka source offsets and streaming progress when a new ephemeral EMR cluster starts.

## 9. Install Python dependencies

### Producer and optional local Spark smoke tests

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip wheel
pip install -r requirements.txt
```

`requirements.txt` installs PySpark 3.5.8 for optional local smoke tests. The production-like test path in this project is EMR. If you run a small local Spark check against the Glue/S3 catalog, use a local checkpoint so the local Hadoop runtime does not need EMRFS:

```bash
SPARK_LOCAL_CHECKPOINT_DIR=/tmp/fastag-local-checkpoint ./scripts/run_spark.sh src/spark_stream.py --available-now
```

The EMR job uses the EMR-installed Spark/Iceberg versions, not the locally installed PySpark runtime.

### Airflow in Docker Desktop (recommended)

Use the Docker Compose instructions in `docs/CODE_WALKTHROUGH_DOCKER_AIRFLOW.md`. The Dockerfile builds a dedicated Airflow image with the `requirements-airflow.txt` providers. Do not create a `.venv-airflow` when using the Compose route. Airflow uses PostgreSQL for its metadata database and LocalExecutor for this single-machine lab.

The DAG uses boto3 to call EMR APIs; it does not run Spark on the Airflow machine. For optional Airflow task lineage, add the OpenLineage provider using the same Airflow constraints and point it to a reachable backend. The persistent `pipeline_lineage` Iceberg table works without this optional provider.

The old `scripts/start_airflow.sh` remains available only as a non-Docker local standalone alternative. Do not start it while the Docker Compose Airflow stack is running.

## 10. First test: publish and inspect Kafka events

Start with 1,000 synthetic events:

```bash
source .venv/bin/activate
./scripts/run_producer.sh --count 1000 --rate 50 --bad-rate 0 --duplicate-rate 0
```

Then test quality and deduplication later:

```bash
./scripts/run_producer.sh --count 10000 --rate 100 --bad-rate 0.10 --duplicate-rate 0.20
```

Inspect topic offsets and consumer lag from Confluent Cloud UI. Do not enable continuous high-volume production until the small run works.

## 11. Understand the Spark pipeline

The EMR Spark entrypoint is `src/spark_stream.py`.

### 11.1 Kafka source

Spark reads `fastag.transactions` with SASL_SSL/PLAIN, `maxOffsetsPerTrigger`, and `failOnDataLoss=true`. The Kafka record key is the transaction ID. The producer's Confluent JSON Schema serializer prepends the Confluent five-byte schema envelope (magic byte + schema ID); the starter strips this prefix before parsing the JSON body. It also records Kafka topic, partition, offset, timestamp and original bytes.

### 11.2 Bronze

`bronze_transactions` stores raw JSON plus source identity:

- `kafka_topic`, `kafka_partition`, `kafka_offset`;
- Kafka timestamp and message key;
- decoded JSON and base64-encoded original payload;
- ingestion timestamp.

The Bronze `MERGE` key is `(topic, partition, offset)`. If Spark retries a micro-batch after a partial write, the same source record does not create another Bronze row.

### 11.3 Validation and quarantine

Spark checks transaction/event ID, positive version, customer ID, approved vehicle class/status, toll plaza, non-negative amount and parseable event timestamp. Business-invalid events are written to `quarantine_transactions` with one or more rejection reason strings. Schema-registry/serialization errors at the producer are rejected before the record is published; they are not the same as business-rule quarantine.

### 11.4 Enrichment and Silver

`dim_customers` is a deterministic synthetic customer dimension with 1,000 rows. Silver joins valid events to it. A transaction-level window deduplicates by transaction ID, preferring the greatest event version, event time and Kafka offset. The Silver Iceberg `MERGE` only updates if the incoming event version is newer, or if a deterministic tie-breaker is newer. Silver stores source topic/partition/offset so a business record can be traced to its Kafka record.

### 11.5 Gold

`gold_toll_daily` groups Silver by event date, toll plaza and vehicle class. For affected dates, the job deletes and rebuilds only those aggregate partitions. This makes a retry safe and handles late-arriving records or corrected events that move a transaction to a different event date.

### 11.6 Operations tables

- `pipeline_runs`: run/batch status, counts and offset range.
- `data_quality_results`: rule-level pass/fail counts and pass percentage.
- `pipeline_lineage`: source -> target dataset edges, operation, row counts, source offset range and code revision.

The operations tables are stored in Iceberg via Glue, so Starburst/Athena can query them like other datasets.

## 12. Run Airflow and trigger EMR

The DAGs are:

- `fastag_emr_ingestion` – uploads the Spark code to S3, creates EMR, runs `spark_stream.py --available-now`, then terminates EMR.
- `fastag_emr_iceberg_maintenance` – starts a separate short-lived EMR cluster to compact tables and expire snapshots. Run only after pausing ingestion.
- `fastag_emr_continuous_30m_demo` – optional manual 30-minute real-time streaming window (10-second trigger) for learning; it starts EMR and terminates it after the demo.

Start Docker Desktop Airflow after completing the one-time image build and database initialization described in `docs/CODE_WALKTHROUGH_DOCKER_AIRFLOW.md`:

```bash
aws sso login --profile fastag-lab
docker compose --env-file .env.docker -f docker-compose.yaml up -d
```

Open `http://localhost:8080`, locate `fastag_emr_ingestion`, and trigger it manually. Watch the task log for cluster ID, EMR step ID and step status. The DAG uses `ALL_DONE` cleanup and EMR's 15-minute idle timeout as a second safety net. The continuous demo uses `--run-for-seconds 1800`; it is deliberately bounded so the EMR cluster cannot run indefinitely from that DAG.

After confirming several successful runs, set the DAG `schedule` to a moderate interval such as `"0 */2 * * *"` (every two hours). Start with manual execution; do not schedule until AWS credentials and termination behaviour have been tested.

### Bounded `availableNow` vs continuous streaming

The Airflow DAG uses `trigger(availableNow=True)`: it processes all Kafka records currently available, possibly in multiple micro-batches constrained by `MAX_OFFSETS_PER_TRIGGER`, then stops. This is excellent for cost-controlled ephemeral EMR. It is a Structured Streaming application, but it is **not a 24/7 continuously running consumer**.

For a continuous demonstration, trigger `fastag_emr_continuous_30m_demo`. It uses a 10-second trigger and `--run-for-seconds 1800`, then stops the query cleanly and lets Airflow terminate EMR. Extend the window only after reviewing actual AWS cost; continuous uptime multiplies EC2/EMR charges.

## 13. Metadata, data quality and lineage

### Metadata layers

| System | Owns |
|---|---|
| Confluent Schema Registry | Event schema contracts and schema compatibility |
| Git repository | Schema definitions, data dictionary, quality rules and code versions |
| AWS Glue Catalog | Databases, Iceberg table names, columns and locations |
| Iceberg metadata | Snapshots, manifests, schema evolution and table commit history |
| `pipeline_runs` | Runtime execution metadata |
| `data_quality_results` | Quality rule results |
| `pipeline_lineage` | Durable dataset dependency edges for each Spark batch |

Use `docs/data_dictionary.md` as the business glossary. For each column, document name, type, definition, nullable rule, sensitivity, owner and source. The local Airflow IAM policy scaffold is `docs/airflow-execution-policy.example.json`; the AWS deploy identity for Terraform also needs separate reviewed infrastructure permissions. Treat Glue/Iceberg as technical metadata; keep business meaning in version-controlled docs or extend a catalog tool later.

### Data quality rules

Run examples from `sql/athena_examples.sql`:

```sql
SELECT * FROM fastag_lakehouse.data_quality_results
ORDER BY evaluated_at DESC;

SELECT rejection_reason, COUNT(*)
FROM fastag_lakehouse.quarantine_transactions
GROUP BY rejection_reason;
```

For production hardening, add rule owner, severity, threshold, rule version, and alert policy. The sample implementation counts rules separately; optimize aggregations into fewer Spark actions before benchmarking millions of rows.

### Lineage

`pipeline_lineage` is the durable baseline: every micro-batch records source/target datasets, operation, record counts, offsets and code version. This is queryable immediately and does not require an external lineage UI.

For a full OpenLineage backend, install the Airflow OpenLineage provider and run Spark's OpenLineage listener. These are separate integrations. The EMR driver must be able to reach a real endpoint; `localhost:5000` on your laptop is **not reachable from EMR**. Use an authenticated internet-reachable backend or a controlled private endpoint. The Airflow provider can track DAG/task runs; the Spark listener tracks the actual Spark job/datasets. This starter uses custom boto3 Airflow tasks, so the provider will not automatically inject the Spark parent-run context as it can with `EmrAddStepsOperator`; use the shared Airflow run ID/code version in the operations lineage table or add explicit OpenLineage parent context as an advanced improvement.

## 14. Starburst Galaxy setup

1. Sign up for Starburst Galaxy and inspect your trial credits and any trial expiry in the account.
2. Create an AWS cross-account IAM role in the AWS account. In Starburst, open Admin -> Cloud Settings -> AWS and configure the cross-account role. Starburst provides the Starburst AWS account ID and external ID; use those exact values in the IAM trust policy. Do not guess them.
3. Use `docs/starburst-trust-policy.template.json` for the trust relationship, replacing the Starburst AWS account ID and external ID with the exact values shown in your Galaxy console. Use `docs/starburst-readonly-policy.template.json` as the S3/Glue read-policy scaffold, replacing your bucket and AWS account ID. Grant that role read-only S3 access to the lakehouse bucket and read-only Glue catalog access to the `fastag_lakehouse` database/tables. Do not grant S3 delete/write for the query engine in the first phase.
4. In Galaxy, create an object-storage catalog: Amazon S3, cross-account role, AWS Glue metadata service, Iceberg table format, region `ap-south-1`.
5. Add the catalog to a Galaxy cluster and test the `SHOW SCHEMAS`/`SHOW TABLES` commands.

Example SQL after replacing the catalog name:

```sql
SHOW SCHEMAS FROM fastag;
SHOW TABLES FROM fastag.fastag_lakehouse;
SELECT event_date, SUM(transaction_count), SUM(total_amount)
FROM fastag.fastag_lakehouse.gold_toll_daily
GROUP BY event_date
ORDER BY event_date DESC;
```

Starburst's catalog creation guide documents S3 plus AWS Glue, including cross-account IAM role authentication and Iceberg as the default table format.

## 15. Athena queries

Terraform creates a workgroup with a 10 GB cutoff per query. Use the same Glue database:

```sql
SHOW TABLES IN fastag_lakehouse;

SELECT event_date, toll_plaza_id, vehicle_class,
       transaction_count, successful_count, total_amount
FROM fastag_lakehouse.gold_toll_daily
WHERE event_date >= current_date - INTERVAL '7' DAY
ORDER BY event_date DESC;
```

Use date predicates to reduce scanned bytes. Do not run `SELECT *` against the entire lakehouse repeatedly.

## 16. Iceberg maintenance

The maintenance DAG invokes `src/maintenance.py` with compaction and snapshot expiration. Run only when ingestion is paused and after confirming retention expectations:

```bash
# Airflow UI: trigger fastag_emr_iceberg_maintenance manually
```

The script rewrites small files toward a 64 MB target and expires snapshots older than the configured number of days. Before allowing snapshot expiry in any non-disposable environment, decide how long rollback/time-travel and delayed readers must remain possible. Do not add ordinary S3 lifecycle expiration to Iceberg metadata or data prefixes.

## 17. Production-style test plan

| Test | Command/action | Expected outcome |
|---|---|---|
| Baseline | 1,000 events, no bad/duplicate rate | Bronze/Silver/Gold counts reconcile |
| Quality | 10,000 events, bad-rate 0.10 | Rejections appear in quarantine with reason |
| Duplicates | duplicate-rate 0.20 | Silver retains one current row per transaction ID |
| Restart | stop/re-trigger with same S3 checkpoint | Consumed Kafka records do not create duplicate sink rows |
| Event update | replay same transaction with higher version | Silver updates and affected Gold date is rebuilt |
| Scaling | temporarily raise workload | Spark executor use and EMR core capacity are observable |
| Failure | make Kafka secret invalid | EMR step fails; Airflow cleanup terminates cluster |
| Late event | send old event_time after a newer date | Gold recalculates affected event date |
| Compaction | trigger maintenance while ingestion paused | file count/size and Iceberg snapshots are inspected |

The user-stated FASTag average of 3–3.5 million/day is approximately 35–41 transactions/second averaged over 24 hours. A lab run at this average proves only a functional flow; it does not prove peak production capacity. Benchmark bursts, key skew, event size, retention and consumer lag separately.

## 18. Reliability semantics and known limitations

This project aims for **replay-safe, idempotent sink writes**, not a magical exactly-once transaction spanning Confluent, Spark checkpoints, S3 and Glue. Bronze, quarantine, Silver, operations and lineage use stable merge keys; Gold is rebuilt for affected dates. A crash between commits is handled by retrying the same micro-batch. Validate this by stopping Spark and rerunning with the same checkpoint.

Known constraints:

- If Confluent retention deletes unconsumed offsets before the next EMR run, `failOnDataLoss=true` fails instead of silently skipping. Set retention for your operating cadence and test recovery.
- Checkpoints in S3 must remain stable and should not be manually edited/deleted.
- This starter's one primary/two core EMR cluster is not HA and is intentionally small.
- The local Airflow host is a single point of failure and AWS SSO credentials expire; refresh SSO before scheduled runs or use a controlled long-lived workload identity where policy allows.
- CloudWatch logging is enabled for EMR logs. Spark's streaming query listener emits input/processed rates, batch duration and Kafka offsets-behind-latest metrics when exposed by the Kafka source; the Airflow helper emits an EMR step-failure/timeout metric. Terraform creates alarms for EMR step failures and high Kafka offset lag. Custom metrics are best-effort and should be verified in CloudWatch after the first run.
- `pipeline_lineage` supplies useful dataset lineage even when no external Marquez/OpenLineage server is running.

## 19. Cleanup

1. Stop producer and local Airflow.
2. Check EMR console: no clusters remain active.
3. Stop/delete Confluent cluster/API keys after the trial exercise if unused.
4. Remove Starburst catalog/cluster when no longer needed.
5. Back up S3 data if desired.
6. In `infra/`, run `terraform plan -destroy`, inspect carefully, then `terraform destroy`.
7. Because S3 bucket `force_destroy=false`, empty or archive the bucket intentionally before destroying the bucket resource. Do not blindly delete Iceberg files if you want to retain the lakehouse.

## 20. Suggested learning order

1. Confluent producer -> inspect topic and Schema Registry.
2. Terraform -> create bucket, Glue, roles, network and secret.
3. One manual EMR run -> Bronze/Silver/Gold.
4. Athena -> verify tables and business queries.
5. Starburst Galaxy -> configure Glue/S3 catalog and Trino SQL.
6. Airflow -> retries, failure paths and cluster cleanup.
7. Metadata, DQ dashboards and dataset lineage.
8. Iceberg compaction, Spark AQE and managed scaling experiments.
9. GitHub Actions and controlled environment promotion.

This order exposes errors early and avoids paying for an EMR cluster while the producer or credentials are still broken.
