# Production AWS ECS Infrastructure as Code (Target Topology — DEP-002 / LLD-008)

> **Deployment Status Notice:** These Terraform modules encode the target production AWS topology defined in `LLD-008` (`DEP-002`) and `ADR-01`–`ADR-08`. **No cloud resources have been applied or provisioned**, and no AWS expenditure is authorized without explicit `GOV-001` owner signoff.

## Topology Summary

- **Edge (`modules/edge_cloudfront_waf`):** CloudFront + WAFv2 WebACL with OAC-protected private S3 bucket for SPA and generation-fenced public catalog/availability snapshots. Dynamic API (`/api/v1/*`), SSE (`/sse/*`), and provider webhooks (`/webhooks/*`) bypass shared caching and forward over TLS to an internal-origin ALB backed by `api-gateway`.
- **Private Compute (`modules/ecs_services`):** Multi-AZ AWS ECS Fargate cluster running all 11 independent services plus isolated background worker task pools (`inventory-persistence-worker`, `admission-scheduler-worker`, `payment-reconciler-worker`, `projection-consumer-worker`) using AWS Cloud Map private DNS for internal gRPC/TLS.
- **Relational Authority (`modules/rds_postgres`):** Multi-AZ RDS PostgreSQL 17 with KMS encryption and `rds.logical_replication = 1` supporting 7 strictly isolated logical databases and dedicated least-privilege roles (`identity_db`, `catalog_db`, `campaign_db`, `admission_db`, `booking_db`, `payment_db`, `ticketing_db`).
- **Inventory Hot Path (`modules/redis_cluster` & `modules/sqs_dynamodb`):**
  - 3 isolated ElastiCache Redis deployments: Inventory Redis Cluster (`noeviction`, controlled ADR-01 promotion — automatic failover disabled so operator/fencer executes `SEAL` + rebuild), Admission Redis (`noeviction`), and Projection Redis (`allkeys-lru`).
  - SQS FIFO queues with explicit `MessageDeduplicationId` and `MessageGroupId`. **`inventory-persistence.fifo` intentionally omits an automatic SQS DLQ (`redrive_policy`)** per ADR-01; malformed or unprocessable records are durably routed to DynamoDB `inventory_poison_staging`.
  - Regional KMS-encrypted DynamoDB tables with PITR (`inventory_ledger`, `inventory_lane_meta`, `inventory_poison_staging`, `inventory_outbox`).
- **Event Streaming (`modules/msk_kafka`):** Multi-AZ Amazon MSK with TLS, IAM auth, `min.insync.replicas = 2`, 7-day retention, and isolated Debezium Connect outbox workers.
- **Security & Egress (`modules/network`, `modules/security_iam_secrets`):**
  - Multi-AZ VPC with public ingress/NAT subnets, private app subnets, isolated data subnets, and VPC endpoints for AWS services.
  - Dedicated `payment-egress-gateway` security group enforcing outbound allowlisted provider HTTPS endpoints only; zero direct egress from application databases.
  - KMS CMKs and Secrets Manager placeholders for Identity RS256 signing key, Ticketing ES256 QR signing key, DB credentials, and optional payment provider credentials.

## Local Validation Commands (No Cloud Mutation)

```bash
cd infra/terraform
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

Running `terraform plan` or `terraform apply` requires explicit cloud account credentials, remote state backend injection, and `GOV-001` cost authorization.
