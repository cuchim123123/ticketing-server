variable "name_prefix" { type = string }
variable "data_subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "kms_key_arn" { type = string }
variable "inventory_redis_node_type" { type = string }
variable "aux_redis_node_type" { type = string }

resource "aws_elasticache_subnet_group" "this" {
  name       = "${var.name_prefix}-redis-subnets"
  subnet_ids = var.data_subnet_ids
}

# Cluster-Mode-Enabled parameter group strictly for ADR-01 Inventory Redis Cluster
resource "aws_elasticache_parameter_group" "inventory_cluster_noeviction" {
  name   = "${var.name_prefix}-redis7-inv-cluster"
  family = "redis7"

  parameter {
    name  = "cluster-enabled"
    value = "yes"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "noeviction"
  }
}

# Cluster-Mode-Disabled parameter group for isolated Admission Redis (noeviction)
resource "aws_elasticache_parameter_group" "admission_noeviction" {
  name   = "${var.name_prefix}-redis7-adm-noevict"
  family = "redis7"

  parameter {
    name  = "cluster-enabled"
    value = "no"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "noeviction"
  }
}

# Cluster-Mode-Disabled parameter group for isolated Projection / SSE PubSub Redis (allkeys-lru)
resource "aws_elasticache_parameter_group" "projection_lru" {
  name   = "${var.name_prefix}-redis7-proj-lru"
  family = "redis7"

  parameter {
    name  = "cluster-enabled"
    value = "no"
  }

  parameter {
    name  = "maxmemory-policy"
    value = "allkeys-lru"
  }
}

# 1. Inventory Redis Cluster (ADR-01: 3 shards x 2 nodes, controlled promotion — no blind automatic failover)
resource "aws_elasticache_replication_group" "inventory" {
  replication_group_id       = "${var.name_prefix}-inventory"
  description                = "ADR-01 Inventory escrow hot-path Redis Cluster (controlled promotion, noeviction)"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = var.inventory_redis_node_type
  num_node_groups            = 3
  replicas_per_node_group    = 1
  parameter_group_name       = aws_elasticache_parameter_group.inventory_cluster_noeviction.name
  subnet_group_name          = aws_elasticache_subnet_group.this.name
  security_group_ids         = [var.security_group_id]
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  automatic_failover_enabled = false
  multi_az_enabled           = false
}

# 2. Admission Redis (isolated from Inventory; cluster mode disabled)
resource "aws_elasticache_replication_group" "admission" {
  replication_group_id       = "${var.name_prefix}-admission"
  description                = "ADR-03 Admission waiting-room hot index (noeviction, rebuildable from admission_db)"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = var.aux_redis_node_type
  num_cache_clusters         = 2
  parameter_group_name       = aws_elasticache_parameter_group.admission_noeviction.name
  subnet_group_name          = aws_elasticache_subnet_group.this.name
  security_group_ids         = [var.security_group_id]
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  automatic_failover_enabled = true
  multi_az_enabled           = true
}

# 3. Projection / SSE PubSub Redis (isolated cache tier; cluster mode disabled)
resource "aws_elasticache_replication_group" "projection" {
  replication_group_id       = "${var.name_prefix}-projection"
  description                = "ADR-08 Read Projection cache & SSE PubSub (allkeys-lru)"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = var.aux_redis_node_type
  num_cache_clusters         = 2
  parameter_group_name       = aws_elasticache_parameter_group.projection_lru.name
  subnet_group_name          = aws_elasticache_subnet_group.this.name
  security_group_ids         = [var.security_group_id]
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  kms_key_id                 = var.kms_key_arn
  automatic_failover_enabled = true
  multi_az_enabled           = true
}

output "inventory_configuration_endpoint" { value = aws_elasticache_replication_group.inventory.configuration_endpoint_address }
output "admission_primary_endpoint" { value = aws_elasticache_replication_group.admission.primary_endpoint_address }
output "projection_primary_endpoint" { value = aws_elasticache_replication_group.projection.primary_endpoint_address }
