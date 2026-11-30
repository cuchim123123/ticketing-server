variable "name_prefix" { type = string }
variable "service_names" { type = list(string) }

resource "aws_kms_key" "data" {
  description             = "${var.name_prefix} data-at-rest CMK (RDS, ElastiCache, SQS, DynamoDB, MSK, Secrets)"
  deletion_window_in_days = 30
  enable_key_rotation     = true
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

output "data_kms_key_arn" { value = aws_kms_key.data.arn }
output "ecs_execution_role_arn" { value = aws_iam_role.ecs_execution.arn }
output "service_task_role_arns" {
  value = { for k, r in aws_iam_role.service_task : k => r.arn }
}
