variable "name_prefix" { type = string }
variable "data_subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "kms_key_arn" { type = string }
variable "rds_instance_class" { type = string }
variable "logical_databases" { type = list(string) }

resource "aws_db_subnet_group" "this" {
  name       = "${var.name_prefix}-pg-subnets"
  subnet_ids = var.data_subnet_ids
}

resource "aws_db_parameter_group" "pg17_logical" {
  name   = "${var.name_prefix}-pg17-logical"
  family = "postgres17"

  # Required for Debezium explicit transactional outbox CDC
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }
}

resource "aws_db_instance" "primary" {
  identifier                  = "${var.name_prefix}-postgres"
  engine                      = "postgres"
  engine_version              = "17.2"
  instance_class              = var.rds_instance_class
  allocated_storage           = 100
  max_allocated_storage       = 1000
  storage_type                = "gp3"
  storage_encrypted           = true
  kms_key_id                  = var.kms_key_arn
  multi_az                    = true
  db_subnet_group_name        = aws_db_subnet_group.this.name
  vpc_security_group_ids      = [var.security_group_id]
  parameter_group_name        = aws_db_parameter_group.pg17_logical.name
  username                    = "ticketing_rds_admin"
  manage_master_user_password = true
  backup_retention_period     = 14
  deletion_protection         = true
  skip_final_snapshot         = false
  final_snapshot_identifier   = "${var.name_prefix}-postgres-final"

  tags = {
    LogicalDatabases = join(",", var.logical_databases)
  }
}

output "endpoint" { value = aws_db_instance.primary.endpoint }
