variable "name_prefix" { type = string }
variable "kms_key_arn" { type = string }

# ADR-01 critical queue: NO redrive_policy (NO automatic DLQ)!
# Unprocessable / malformed batches are durably routed to DynamoDB inventory_poison_staging
# so FIFO MessageGroupId ordering is never silently broken by automatic removal.
resource "aws_sqs_queue" "inventory_persistence" {
  name                        = "${var.name_prefix}-inventory-persistence.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  deduplication_scope         = "messageGroup"
  fifo_throughput_limit       = "perMessageGroupId"
  message_retention_seconds   = 1209600 # 14 days maximum retention horizon
  visibility_timeout_seconds  = 60
  kms_master_key_id           = var.kms_key_arn
}

# Workflow SQS FIFO queues with explicit DLQ protection
locals {
  workflow_queues = [
    "catalog-lifecycle",
    "campaign-lifecycle",
    "booking-commands",
    "payment-commands",
    "ticketing-commands",
    "admission-commands",
  ]
}

resource "aws_sqs_queue" "workflow_dlq" {
  for_each                    = toset(local.workflow_queues)
  name                        = "${var.name_prefix}-${each.key}-dlq.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  message_retention_seconds   = 1209600
  kms_master_key_id           = var.kms_key_arn
}

resource "aws_sqs_queue" "workflow" {
  for_each                    = toset(local.workflow_queues)
  name                        = "${var.name_prefix}-${each.key}.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  deduplication_scope         = "messageGroup"
  fifo_throughput_limit       = "perMessageGroupId"
  message_retention_seconds   = 345600 # 4 days
  visibility_timeout_seconds  = 60
  kms_master_key_id           = var.kms_key_arn

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.workflow_dlq[each.key].arn
    maxReceiveCount     = 5
  })
}

# ADR-01 / ADR-02 DynamoDB authoritative durability tables
resource "aws_dynamodb_table" "inventory_ledger" {
  name         = "${var.name_prefix}-inventory-ledger"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_pk"
  range_key    = "seq_sk"

  attribute {
    name = "lane_pk"
    type = "S"
  }
  attribute {
    name = "seq_sk"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_lane_meta" {
  name         = "${var.name_prefix}-inventory-lane-meta"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_pk"

  attribute {
    name = "lane_pk"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_poison_staging" {
  name         = "${var.name_prefix}-inventory-poison-staging"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_pk"
  range_key    = "poison_sk"

  attribute {
    name = "lane_pk"
    type = "S"
  }
  attribute {
    name = "poison_sk"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_outbox" {
  name         = "${var.name_prefix}-inventory-outbox"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "event_id"

  attribute {
    name = "event_id"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

output "inventory_persistence_queue_url" { value = aws_sqs_queue.inventory_persistence.url }
