import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_json_schema_requires_idempotency_and_business_fields():
    schema = json.loads((ROOT / "schema" / "fastag_transaction.json").read_text())
    required = set(schema["required"])
    assert {"event_id", "transaction_id", "event_version", "customer_id", "amount", "event_time"}.issubset(required)


def test_env_example_does_not_contain_real_credentials():
    env_text = (ROOT / ".env.example").read_text()
    assert "replace-me" in env_text
    assert "confluent.cloud" in env_text
