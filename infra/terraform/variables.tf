variable "environment" {
  description = "Deployment environment identifier (staging or prod). Local runs use infra/local/compose.yaml."
  type        = string
  validation {
    condition     = contains(["staging", "prod"], var.environment)
    error_message = "Environment must be 'staging' or 'prod'."
  }
}

variable "aws_region" {
  description = "Primary single AWS region for multi-AZ deployment."
  type        = string
  default     = "ap-southeast-1"
}

variable "vpc_cidr" {
  description = "CIDR block for the private ticketing platform VPC."
  type        = string
  default     = "10.40.0.0/16"
}

variable "availability_zones" {
  description = "Three availability zones for multi-AZ resilience."
  type        = list(string)
  default     = ["ap-southeast-1a", "ap-southeast-1b", "ap-southeast-1c"]
}

variable "container_image_registry" {
  description = "ECR registry URI hosting immutable signed service images."
  type        = string
}

variable "image_tag" {
  description = "Immutable release commit SHA or semantic tag deployed across services."
  type        = string
}

variable "rds_instance_class" {
  description = "RDS PostgreSQL Multi-AZ instance class."
  type        = string
  default     = "db.m7g.large"
}

variable "docdb_instance_class" {
  description = "Amazon DocumentDB (MongoDB-compatible) instance class for read-projection-service."
  type        = string
  default     = "db.r6g.large"
}

variable "inventory_redis_node_type" {
  description = "ElastiCache node type for ADR-01 Inventory Redis Cluster (3 shards x 2 nodes)."
  type        = string
  default     = "cache.r7g.large"
}

variable "aux_redis_node_type" {
  description = "ElastiCache node type for isolated Admission and Projection Redis deployments."
  type        = string
  default     = "cache.r7g.medium"
}

variable "msk_broker_instance_type" {
  description = "Amazon MSK Kafka broker instance class."
  type        = string
  default     = "kafka.m7g.large"
}

variable "prescale_multiplier" {
  description = "Pre-scale factor applied to hot-path ECS services before scheduled flash sales."
  type        = number
  default     = 1
  validation {
    condition     = var.prescale_multiplier >= 1 && var.prescale_multiplier <= 10
    error_message = "prescale_multiplier must be between 1 and 10."
  }
}

variable "allowed_payment_egress_cidrs" {
  description = "Allowlisted destination CIDRs permitted via payment-egress-gateway (e.g. Stripe API ranges)."
  type        = list(string)
  default     = []
}

variable "alb_certificate_arn" {
  description = "ACM TLS certificate ARN attached to the Gateway ALB HTTPS listener."
  type        = string
  default     = ""
}

variable "cloudfront_origin_verify_secret" {
  description = "Shared secret sent by CloudFront in X-Origin-Verify and enforced by ALB listener rules."
  type        = string
  sensitive   = true
  default     = ""
}
