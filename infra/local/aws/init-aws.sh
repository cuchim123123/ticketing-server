#!/bin/sh
set -eu

AWS_ENDPOINT="${LOCALSTACK_ENDPOINT:-http://localstack:4566}"
DYNAMO_ENDPOINT="${DYNAMODB_ENDPOINT:-http://dynamodb-local:8000}"
REGION="${AWS_DEFAULT_REGION:-ap-southeast-1}"

export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-local}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-local}"
export AWS_DEFAULT_REGION="$REGION"

create_fifo_queue_no_dlq() {
  name="$1"
  aws --endpoint-url="$AWS_ENDPOINT" sqs create-queue \
    --queue-name "$name" \
    --attributes '{"FifoQueue":"true","ContentBasedDeduplication":"false","VisibilityTimeout":"60","MessageRetentionPeriod":"1209600"}' >/dev/null
  echo "Provisioned SQS FIFO (no automatic DLQ per ADR-01): $name"
}

create_fifo_queue_with_dlq() {
  name="$1"
  base="${name%.fifo}"
  dlq="${base}-dlq.fifo"
  dlq_url="$(aws --endpoint-url="$AWS_ENDPOINT" sqs create-queue \
    --queue-name "$dlq" \
    --attributes '{"FifoQueue":"true","ContentBasedDeduplication":"false","MessageRetentionPeriod":"1209600"}' \
    --query QueueUrl --output text)"
  dlq_arn="$(aws --endpoint-url="$AWS_ENDPOINT" sqs get-queue-attributes \
    --queue-url "$dlq_url" --attribute-names QueueArn --query Attributes.QueueArn --output text)"
  attrs="{\"FifoQueue\":\"true\",\"ContentBasedDeduplication\":\"false\",\"VisibilityTimeout\":\"60\",\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"$dlq_arn\\\",\\\"maxReceiveCount\\\":\\\"1000\\\"}\"}"
  aws --endpoint-url="$AWS_ENDPOINT" sqs create-queue \
    --queue-name "$name" \
    --attributes "$attrs" >/dev/null
  echo "Provisioned SQS FIFO + DLQ: $name -> $dlq"
}

# ADR-01: inventory-persistence.fifo MUST NOT use automatic DLQ removal.
create_fifo_queue_no_dlq "inventory-persistence.fifo"

for q in \
  inventory-commands.fifo \
  inventory-recovery.fifo \
  admission-commands.fifo \
  catalog-commands.fifo \
  campaign-commands.fifo \
  booking-commands.fifo \
  payment-commands.fifo \
  payment-resolution.fifo \
  refund-commands.fifo \
  ticketing-commands.fifo \
  booking-replies.fifo \
  catalog-replies.fifo \
  campaign-replies.fifo \
  admission-replies.fifo
do
  create_fifo_queue_with_dlq "$q"
done

# S3 buckets: separate public snapshot origin, private catalog media, and certified inventory snapshots
for bucket in ticketing-public-snapshots ticketing-catalog-media ticketing-inventory-snapshots; do
  aws --endpoint-url="$AWS_ENDPOINT" s3api create-bucket \
    --bucket "$bucket" \
    --create-bucket-configuration LocationConstraint="$REGION" >/dev/null 2>&1 || true
  echo "Provisioned S3 bucket: $bucket"
done

# Wait for DynamoDB Local readiness
attempt=0
until aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb list-tables >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 30 ]; then
    echo "Timed out waiting for DynamoDB Local at $DYNAMO_ENDPOINT" >&2
    exit 1
  fi
  sleep 1
done

# DynamoDB tables for inventory-reservation-service (ADR-01 / ADR-02)
create_ddb() {
  table="$1"
  pk="$2"
  sk="$3"
  if aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb describe-table --table-name "$table" >/dev/null 2>&1; then
    echo "DynamoDB table exists: $table"
    return
  fi
  if [ -n "$sk" ]; then
    aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb create-table \
      --table-name "$table" \
      --attribute-definitions "AttributeName=$pk,AttributeType=S" "AttributeName=$sk,AttributeType=S" \
      --key-schema "AttributeName=$pk,KeyType=HASH" "AttributeName=$sk,KeyType=RANGE" \
      --billing-mode PAY_PER_REQUEST >/dev/null
  else
    aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb create-table \
      --table-name "$table" \
      --attribute-definitions "AttributeName=$pk,AttributeType=S" \
      --key-schema "AttributeName=$pk,KeyType=HASH" \
      --billing-mode PAY_PER_REQUEST >/dev/null
  fi
  echo "Provisioned DynamoDB table: $table"
}

create_ddb "inventory_lane_control" "lane_key" ""
create_ddb "inventory_lane_journal" "lane_key" "epoch_seq"
create_ddb "inventory_operations" "operation_key" ""
create_ddb "inventory_poison_staging" "lane_key" "staged_key"

if ! aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb describe-table --table-name "inventory_reservations" >/dev/null 2>&1; then
  aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb create-table \
    --table-name "inventory_reservations" \
    --attribute-definitions \
      "AttributeName=reservation_id,AttributeType=S" \
      "AttributeName=item_key,AttributeType=S" \
      "AttributeName=performance_id,AttributeType=S" \
    --key-schema "AttributeName=reservation_id,KeyType=HASH" "AttributeName=item_key,KeyType=RANGE" \
    --global-secondary-indexes '[{"IndexName":"gsi_performance_reservations","KeySchema":[{"AttributeName":"performance_id","KeyType":"HASH"},{"AttributeName":"reservation_id","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' \
    --billing-mode PAY_PER_REQUEST >/dev/null
  echo "Provisioned DynamoDB table with GSI: inventory_reservations"
fi

if ! aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb describe-table --table-name "inventory_outbox" >/dev/null 2>&1; then
  aws --endpoint-url="$DYNAMO_ENDPOINT" dynamodb create-table \
    --table-name "inventory_outbox" \
    --attribute-definitions \
      "AttributeName=outbox_id,AttributeType=S" \
      "AttributeName=published_flag,AttributeType=S" \
      "AttributeName=occurred_at,AttributeType=S" \
    --key-schema "AttributeName=outbox_id,KeyType=HASH" \
    --global-secondary-indexes '[{"IndexName":"gsi_unpublished_outbox","KeySchema":[{"AttributeName":"published_flag","KeyType":"HASH"},{"AttributeName":"occurred_at","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' \
    --billing-mode PAY_PER_REQUEST >/dev/null
  echo "Provisioned DynamoDB table with GSI: inventory_outbox"
fi

echo "AWS Local SQS FIFO, S3, and DynamoDB bootstrap complete."
