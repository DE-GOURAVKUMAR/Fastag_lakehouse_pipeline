# FASTag EMR lab cost-control checklist

The stated AWS budget is assumed to be **USD 160**. This is a planning guardrail, not a guaranteed bill estimate. A Budget alert does not stop resources. Confirm exact Mumbai prices in AWS Pricing Calculator and Cost Explorer before each test.

## Suggested $160 allocation (planning only)

| Cost area | Planning cap | Guardrail |
|---|---:|---|
| EMR + EC2 + EBS | $70 | Three-node m7g.large cluster; start with 10–20 total cluster-hours; increase only after checking cost |
| S3 storage/requests/data transfer | $15 | Synthetic data, Parquet/Iceberg; no NAT Gateway |
| Athena | $10 | 10 GB per-query scan cutoff; use partition filters |
| CloudWatch logs/metrics | $8 | 7-day retention; custom metrics optional |
| Secrets Manager, public IPv4 and misc. | $7 | One secret; short-lived nodes; check public IPv4 charges |
| Contingency | $50 | Do not pre-allocate this without reviewing actual spend |
| **Total** | **$160** | **Not a price quote** |

EMR on EC2 is charged on top of the underlying EC2 and EBS cost, with per-second billing and a one-minute minimum. The exact price depends on instance type and region. See [Amazon EMR pricing](https://aws.amazon.com/emr/pricing/) and AWS Pricing Calculator.

## Before creating cloud resources

- [ ] Create an AWS monthly cost budget of USD 160.
- [ ] Add actual and forecast alerts at $80, $120, and $144.
- [ ] Remember budgets are alerts, not hard spending caps.
- [ ] Confirm `ap-south-1` and instance availability/price in AWS Pricing Calculator.
- [ ] Confirm Confluent trial expiry/credits in Billing; the usual $400 trial credit expires after 30 days or when used.
- [ ] Create one Confluent Basic cluster and Essentials governance only.
- [ ] Set an EMR runtime cap in your own runbook; start with 10–20 cluster-hours for the first tests.
- [ ] Do not create MWAA, NAT Gateway, always-on EC2, or an always-on EMR cluster.

## During the test

- [ ] Keep Airflow ingestion DAG manual-triggered initially.
- [ ] Use one primary and two core `m7g.large` instances; managed scaling cap is four core/task units.
- [ ] Set 15-minute EMR idle termination and always terminate in Airflow's `ALL_DONE` cleanup task.
- [ ] Start with 1,000 events and a small `MAX_OFFSETS_PER_TRIGGER`.
- [ ] Keep the Kafka topic retention long enough for the gap between scheduled runs; if retention expires before Spark catches up, `failOnDataLoss=true` fails visibly.
- [ ] Use Athena workgroup scan cutoff and partition filters.
- [ ] Check Cost Explorer and Confluent Usage daily.

## Before finishing

- [ ] Stop Airflow and local producer.
- [ ] Verify no EMR clusters remain in `STARTING`, `WAITING`, or `RUNNING`.
- [ ] Delete trial Kafka API keys or terminate the cluster if it is no longer needed.
- [ ] Retain the S3 lakehouse only if you want to keep the data.
- [ ] Review `terraform plan -destroy`; the bucket is intentionally not force-destroyed. Empty it only after backing up anything you want to keep.
