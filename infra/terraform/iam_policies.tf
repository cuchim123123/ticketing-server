# Least-privilege per-service AWS resource policies (DAG-ordered after data stores & edge buckets)

locals {
  all_sqs_queue_arns = concat(
    [module.sqs_dynamodb.inventory_persistence_queue_arn],
    values(module.sqs_dynamodb.workflow_queue_arns)
  )
  sqs_enabled_services = toset([
    "inventory-reservation-service",
    "inventory-persistence-worker",
    "event-catalog-service",
    "sales-campaign-service",
    "admission-service",
    "admission-scheduler-worker",
    "booking-service",
    "payment-integration-service",
    "payment-reconciler-worker",
    "ticketing-service",
  ])
}

resource "aws_iam_role_policy" "inventory_dynamodb" {
  for_each = toset(["inventory-reservation-service", "inventory-persistence-worker"])
  name     = "${local.name_prefix}-${each.key}-dynamodb"
  role     = module.security_iam_secrets.service_task_role_ids[each.key]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:Query",
        "dynamodb:Scan",
        "dynamodb:TransactWriteItems",
        "dynamodb:BatchGetItem"
      ]
      Resource = module.sqs_dynamodb.dynamodb_table_arns
    }]
  })
}

resource "aws_iam_role_policy" "service_sqs" {
  for_each = local.sqs_enabled_services
  name     = "${local.name_prefix}-${each.key}-sqs"
  role     = module.security_iam_secrets.service_task_role_ids[each.key]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sqs:GetQueueUrl",
        "sqs:SendMessage",
        "sqs:SendMessageBatch",
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:ChangeMessageVisibility"
      ]
      Resource = local.all_sqs_queue_arns
    }]
  })
}

resource "aws_iam_role_policy" "projection_s3" {
  for_each = toset(["read-projection-service", "projection-consumer-worker"])
  name     = "${local.name_prefix}-${each.key}-s3-snapshots"
  role     = module.security_iam_secrets.service_task_role_ids[each.key]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = ["${module.edge_cloudfront_waf.public_snapshot_bucket_arn}/*"]
    }]
  })
}

resource "aws_iam_role_policy" "catalog_s3" {
  name = "${local.name_prefix}-event-catalog-s3-media"
  role = module.security_iam_secrets.service_task_role_ids["event-catalog-service"]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = ["${module.edge_cloudfront_waf.catalog_media_bucket_arn}/*"]
    }]
  })
}
