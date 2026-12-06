variable "name_prefix" { type = string }
variable "service_names" { type = list(string) }

data "aws_caller_identity" "current" {}

resource "aws_kms_key" "data" {
  description             = "${var.name_prefix} data-at-rest CMK (RDS, ElastiCache, SQS, DynamoDB, MSK, DocumentDB, S3, Secrets)"
  deletion_window_in_days = 30
  enable_key_rotation     = true

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "EnableAccountRootAdministration"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action    = "kms:*"
        Resource  = "*"
      },
      {
        Sid       = "AllowCloudFrontOacDecryptForPublicSnapshots"
        Effect    = "Allow"
        Principal = { Service = "cloudfront.amazonaws.com" }
        Action    = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*"]
        Resource  = "*"
        Condition = {
          StringEquals = {
            "AWS:SourceAccount" = data.aws_caller_identity.current.account_id
          }
        }
      }
    ]
  })
}

resource "aws_iam_role" "ecs_execution" {
  name = "${var.name_prefix}-ecs-execution-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution_managed" {
  role       = aws_iam_role.ecs_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "service_task" {
  for_each = toset(var.service_names)
  name     = "${var.name_prefix}-${each.key}-task-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# Asymmetric signing keys & provider credential placeholders (populated out-of-band; never in source)
resource "aws_secretsmanager_secret" "identity_rs256_private_key" {
  name                    = "${var.name_prefix}/identity/rs256-signing-key"
  kms_key_id              = aws_kms_key.data.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret" "admission_es256_private_key" {
  name                    = "${var.name_prefix}/admission/es256-permit-signing-key"
  kms_key_id              = aws_kms_key.data.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret" "ticketing_es256_private_key" {
  name                    = "${var.name_prefix}/ticketing/es256-qr-signing-key"
  kms_key_id              = aws_kms_key.data.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret" "payment_provider_credentials" {
  name                    = "${var.name_prefix}/payment/provider-credentials"
  kms_key_id              = aws_kms_key.data.arn
  recovery_window_in_days = 30
}

# Least-privilege KMS decrypt/data-key grant for all service task roles
resource "aws_iam_role_policy" "service_kms" {
  for_each = aws_iam_role.service_task
  name     = "${var.name_prefix}-${each.key}-kms"
  role     = each.value.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["kms:Decrypt", "kms:GenerateDataKey*"]
      Resource = [aws_kms_key.data.arn]
    }]
  })
}

# Scoped Secrets Manager access per owning service
locals {
  service_secrets = {
    "identity-service"            = [aws_secretsmanager_secret.identity_rs256_private_key.arn]
    "admission-service"           = [aws_secretsmanager_secret.admission_es256_private_key.arn]
    "admission-scheduler-worker"  = [aws_secretsmanager_secret.admission_es256_private_key.arn]
    "ticketing-service"           = [aws_secretsmanager_secret.ticketing_es256_private_key.arn]
    "payment-integration-service" = [aws_secretsmanager_secret.payment_provider_credentials.arn]
    "payment-reconciler-worker"   = [aws_secretsmanager_secret.payment_provider_credentials.arn]
  }
}

resource "aws_iam_role_policy" "service_secrets" {
  for_each = local.service_secrets
  name     = "${var.name_prefix}-${each.key}-secrets"
  role     = aws_iam_role.service_task[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = each.value
    }]
  })
}

output "data_kms_key_arn" { value = aws_kms_key.data.arn }
output "ecs_execution_role_arn" { value = aws_iam_role.ecs_execution.arn }
output "service_task_role_arns" {
  value = { for k, r in aws_iam_role.service_task : k => r.arn }
}
output "service_task_role_ids" {
  value = { for k, r in aws_iam_role.service_task : k => r.id }
}
