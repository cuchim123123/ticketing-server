variable "name_prefix" { type = string }
variable "data_subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "kms_key_arn" { type = string }
variable "docdb_instance_class" { type = string }

resource "aws_docdb_subnet_group" "this" {
  name       = "${var.name_prefix}-docdb-subnets"
  subnet_ids = var.data_subnet_ids
}

resource "aws_docdb_cluster_parameter_group" "this" {
  family      = "docdb5.0"
  name        = "${var.name_prefix}-docdb5-tls"
  description = "Require TLS in transit for read-projection-service DocumentDB"

  parameter {
    name  = "tls"
    value = "enabled"
  }
}

resource "aws_secretsmanager_secret" "docdb_master_password" {
  name                    = "${var.name_prefix}/projection/docdb-master-password"
  kms_key_id              = var.kms_key_arn
  recovery_window_in_days = 30
}

resource "aws_docdb_cluster" "projection" {
  cluster_identifier              = "${var.name_prefix}-projection-docdb"
  engine                          = "docdb"
  engine_version                  = "5.0.0"
  master_username                 = "projection_admin"
  master_password                 = aws_secretsmanager_secret.docdb_master_password.arn
  db_subnet_group_name            = aws_docdb_subnet_group.this.name
  db_cluster_parameter_group_name = aws_docdb_cluster_parameter_group.this.name
  vpc_security_group_ids          = [var.security_group_id]
  storage_encrypted               = true
  kms_key_id                      = var.kms_key_arn
  backup_retention_period         = 14
  deletion_protection             = true
  skip_final_snapshot             = false
  final_snapshot_identifier       = "${var.name_prefix}-projection-docdb-final"

  lifecycle {
    ignore_changes = [master_password]
  }
}

resource "aws_docdb_cluster_instance" "projection" {
  count              = 3
  identifier         = "${var.name_prefix}-projection-docdb-${count.index}"
  cluster_identifier = aws_docdb_cluster.projection.id
  instance_class     = var.docdb_instance_class
}

output "endpoint" { value = aws_docdb_cluster.projection.endpoint }
output "reader_endpoint" { value = aws_docdb_cluster.projection.reader_endpoint }
