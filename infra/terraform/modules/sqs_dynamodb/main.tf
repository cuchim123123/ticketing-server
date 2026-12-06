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

# All 14 workflow & reply SQS FIFO queues with explicit DLQ protection (1:1 parity with infra/local/aws/init-aws.sh & Java adapters)
locals {
  workflow_queues = [
    "inventory-commands",
    "inventory-recovery",
    "admission-commands",
    "catalog-commands",
    "campaign-commands",
    "booking-commands",
    "payment-commands",
    "payment-resolution",
    "refund-commands",
    "ticketing-commands",
    "booking-replies",
    "catalog-replies",
    "campaign-replies",
    "admission-replies",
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

# ADR-01 / ADR-02 DynamoDB authoritative durability tables (1:1 parity with Java DynamoDB adapters & init-aws.sh)
resource "aws_dynamodb_table" "inventory_lane_control" {
  name         = "${var.name_prefix}-inventory_lane_control"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_key"

  attribute {
    name = "lane_key"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_lane_journal" {
  name         = "${var.name_prefix}-inventory_lane_journal"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_key"
  range_key    = "epoch_seq"

  attribute {
    name = "lane_key"
    type = "S"
  }
  attribute {
    name = "epoch_seq"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_operations" {
  name         = "${var.name_prefix}-inventory_operations"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "operation_key"

  attribute {
    name = "operation_key"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_poison_staging" {
  name         = "${var.name_prefix}-inventory_poison_staging"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "lane_key"
  range_key    = "staged_key"

  attribute {
    name = "lane_key"
    type = "S"
  }
  attribute {
    name = "staged_key"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_reservations" {
  name         = "${var.name_prefix}-inventory_reservations"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "reservation_id"
  range_key    = "item_key"

  attribute {
    name = "reservation_id"
    type = "S"
  }
  attribute {
    name = "item_key"
    type = "S"
  }
  attribute {
    name = "performance_id"
    type = "S"
  }

  global_secondary_index {
    name            = "gsi_performance_reservations"
    hash_key        = "performance_id"
    range_key       = "reservation_id"
    projection_type = "ALL"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

resource "aws_dynamodb_table" "inventory_outbox" {
  name         = "${var.name_prefix}-inventory_outbox"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "outbox_id"

  attribute {
    name = "outbox_id"
    type = "S"
  }
  attribute {
    name = "published_flag"
    type = "S"
  }
  attribute {
    name = "occurred_at"
    type = "S"
  }

  global_secondary_index {
    name            = "gsi_unpublished_outbox"
    hash_key        = "published_flag"
    range_key       = "occurred_at"
    projection_type = "ALL"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption {
    enabled     = true
    kms_key_arn = var.kms_key_arn
  }
}

output "inventory_persistence_queue_url" { value = aws_sqs_queue.inventory_persistence.url }
output "inventory_persistence_queue_arn" { value = aws_sqs_queue.inventory_persistence.arn }
output "workflow_queue_arns" { value = { for k, q in aws_sqs_queue.workflow : k => q.arn } }
output "dynamodb_table_arns" {
  value = [
    aws_dynamodb_table.inventory_lane_control.arn,
    aws_dynamodb_table.inventory_lane_journal.arn,
    aws_dynamodb_table.inventory_operations.arn,
    aws_dynamodb_table.inventory_poison_staging.arn,
    aws_dynamodb_table.inventory_reservations.arn,
    "${aws_dynamodb_table.inventory_reservations.arn}/index/*",
    aws_dynamodb_table.inventory_outbox.arn,
    "${aws_dynamodb_table.inventory_outbox.arn}/index/*",
  ]
}
