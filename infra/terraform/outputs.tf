output "cloudfront_domain_name" {
  description = "CloudFront edge distribution domain for SPA, public snapshots, and dynamic API/SSE routing."
  value       = module.edge_cloudfront_waf.cloudfront_domain_name
}

output "public_snapshot_bucket_name" {
  description = "Private S3 bucket backing generation-fenced public catalog/availability snapshots via CloudFront OAC."
  value       = module.edge_cloudfront_waf.public_snapshot_bucket_name
}

output "ecs_cluster_name" {
  description = "ECS Fargate cluster running all 11 services and isolated worker pools."
  value       = module.ecs_services.cluster_name
}

output "cloudmap_namespace" {
  description = "Private DNS namespace for internal gRPC/TLS service-to-service communication."
  value       = module.ecs_services.cloudmap_namespace
}

output "inventory_persistence_queue_url" {
  description = "ADR-01 ordered SQS FIFO queue URL (explicitly configured without automatic DLQ)."
  value       = module.sqs_dynamodb.inventory_persistence_queue_url
}

output "rds_endpoint" {
  description = "Multi-AZ PostgreSQL endpoint hosting the 7 isolated logical service databases."
  value       = module.rds_postgres.endpoint
}
