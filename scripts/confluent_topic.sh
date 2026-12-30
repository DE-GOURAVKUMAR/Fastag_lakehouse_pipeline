#!/usr/bin/env bash
set -euo pipefail

# setting up the root directory and the script dir 
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
[[ -f "$SCRIPT_DIR/.env" ]] && ROOT_DIR="$SCRIPT_DIR"

ENV_FILE="$ROOT_DIR/.env"

# Validating the env file is present or not 
if [[ ! -f "$ENV_FILE" ]]; then
	echo "Error: .env file not found at $ENV_FILE" >&2
	exit 1
fi

set -a
# Shellcheck disable=SC1090
source "$ENV_FILE"
set +a

#validate required variables
# :"${CONFLUENT_KAFKA_CLUSTER_ID:?CONFLUENT_KAFKA_CLUSTER_ID is required in .env}"
# :"${KAFKA_TOPIC:?KAFKA_TOPIC_NAME is required in .env}"

PARTITIONS="$KAFKA_TOPIC_PARTITIONS"

# Ensure Confluent CLI and jq is installed
command -v confluent >/dev/null 2>&1 || { echo "Error: 'confluent' CLI is not installed." >&2; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "Error: 'jq' is not installed." >&2; exit 1; }

# set the active kafka environment and kafka cluser 

if [[ -n "${CONFLUENT_KAFKA_ENV_ID:-}" ]]; then
	confluent environment use "$CONFLUENT_KAFKA_ENV_ID"
fi

confluent kafka cluster use "$CONFLUENT_KAFKA_CLUSTER_ID"

# creating kafka topic
sleep 5
echo "Creating kafka topic '$KAFKA_TOPIC' ON CLUSTER '$CONFLUENT_KAFKA_CLUSTER_ID'..."

confluent kafka topic create "$KAFKA_TOPIC" --cluster "$CONFLUENT_KAFKA_CLUSTER_ID" --partitions "$PARTITIONS" --if-not-exists

sleep 15

# creating teh api key for the kafka cluster

echo "Creating api key for the cluster '$CONFLUENT_KAFKA_CLUSTER_ID'"

API_KEY_JSON=$(confluent api-key create --resource "$CONFLUENT_KAFKA_CLUSTER_ID" --description "api generated for $KAFKA_TOPIC" --output json)

KAFKA_API_KEY=$(echo "$API_KEY_JSON" | jq -r '.api_key')
KAFKA_API_SECRET=$(echo "$API_KEY_JSON" | jq -r '.api_secret')


echo "------------------------------------------"
echo "Topic Created : $KAFKA_TOPIC"
echo "API KEY : $KAFKA_API_KEY"
echo "API SECRET : $KAFKA_API_SECRET"
echo "------------------------------------------"


BOOTSTRAP_SERVERS=$(confluent kafka cluster describe "$CONFLUENT_KAFKA_CLUSTER_ID" --output json \
  | jq -r '.endpoint' \
  | sed 's|^SASL_SSL://||')

# Append generated api key to .env file (removing old if present)
sed -i.bak '/^KAFKA_API_KEY=/d;/^KAFKA_API_SECRET=/d;/^KAFKA_BOOTSTRAP_SERVERS=/d' "$ENV_FILE" && rm -f "${ENV_FILE}.bak"
{

	echo "KAFKA_BOOTSTRAP_SERVERS=$BOOTSTRAP_SERVERS"
	echo "KAFKA_API_KEY=$KAFKA_API_KEY"
	echo "KAFKA_API_SECRET=$KAFKA_API_SECRET"

} >> "$ENV_FILE"

echo "Saved KAFKA_API_KEY and KAFKA_API_SECRET to $ENV_FILE"

AWS_SECRET="$ROOT_DIR/confluent-secret.json"

if [[ ! -f "$AWS_SECRET" ]]; then
	echo "Confluent secret file for aws not found" >&2
	exit 1
fi

TMP_JSON=$(mktemp)
jq \
	--arg key "$KAFKA_API_KEY" \
	--arg secret "$KAFKA_API_SECRET" \
	--arg server "$BOOTSTRAP_SERVERS" \
	'del(.KAFKA_API_KEY, .KAFKA_API_SECRET, .KAFKA_BOOTSTRAP_SERVERS) |  .KAFKA_API_KEY = $key | .KAFKA_API_SECRET = $secret | .KAFKA_BOOTSTRAP_SERVERS = $server' \
	"$AWS_SECRET" > "$TMP_JSON" && mv "$TMP_JSON" "$AWS_SECRET"
