# FASTag Lakehouse Data Dictionary (Synthetic Data)

## Event contract: `fastag.transactions`

| Field | Type | Meaning | Quality rule |
|---|---|---|---|
| event_id | string | Unique identifier for this emitted event | Not null |
| transaction_id | string | Business identifier for one toll transaction | Not null; business merge key in Silver |
| event_version | integer | Monotonic update version for a transaction | Positive; older versions cannot overwrite newer rows |
| customer_id | string | Synthetic customer key | Must exist in `dim_customers` |
| vehicle_registration | string | Synthetic vehicle registration | Required; fictional values only |
| vehicle_class | string | Toll vehicle category | CAR, LCV, BUS, TRUCK, MULTI_AXLE |
| toll_plaza_id | string | Synthetic toll plaza identifier | Not null |
| lane_id | string | Lane where the transaction occurred | Optional in future schema versions; required by current generator |
| transaction_status | string | Transaction lifecycle status | SUCCESS, FAILED, REVERSED |
| amount | number | Synthetic amount in INR | Non-null and non-negative |
| event_time | date-time string | Business event time in UTC | Must parse to a timestamp |

## Iceberg tables

| Table | Grain | Primary/replay key | Partition |
|---|---|---|---|
| `bronze_transactions` | One Kafka record | topic + partition + offset | day(kafka_timestamp) |
| `silver_transactions` | One current row per transaction | transaction_id; event_version + event_time + offset decide update | event_date |
| `quarantine_transactions` | One rejected Kafka record | topic + partition + offset | rejection_date |
| `dim_customers` | One synthetic customer | customer_id | none |
| `gold_toll_daily` | One event_date + toll plaza + vehicle class | composite aggregate grain | event_date |
| `data_quality_results` | One run + batch + rule | run_id + batch_id + rule_name | evaluated_date |
| `pipeline_runs` | One run + batch | run_id + batch_id | ingestion_date |
| `pipeline_lineage` | One run + batch + source + target + operation | composite edge key | event_date |

## Metadata ownership

- Event contract: `schema/fastag_transaction.json`; schema changes require a pull request and Schema Registry compatibility review.
- Table schema and Iceberg snapshots: Iceberg + AWS Glue Data Catalog.
- Business definitions, ownership, sensitivity and rule documentation: this dictionary and version-controlled project docs.
- Quality rule implementation: `src/spark_stream.py`; rule outcomes: `data_quality_results`.
- Batch execution, counts and offset range: `pipeline_runs`.
- Dataset lineage edges, counts, offsets and code version: `pipeline_lineage`.
- Optional external lineage: Airflow OpenLineage provider plus Spark OpenLineage listener and a remotely reachable backend. These are separate emitters; the operational Iceberg table works independently.

## Operational expectations

- Never store real FASTag customer, vehicle, or payment data in the lab.
- Keep the S3 checkpoint path stable between EMR runs.
- Use the Kafka source identity `(topic, partition, offset)` for replay diagnostics.
- Keep `transaction_id` as the business key in Silver, with monotonic `event_version` semantics.
- Record quality failures in quarantine; do not silently drop them.
- Do not use ordinary S3 lifecycle expiry on Iceberg warehouse metadata/data prefixes.
