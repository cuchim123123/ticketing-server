locals {
  name_prefix = "ticketing-${var.environment}"

  # All 11 independently deployable platform services matching services/*/pom.xml
  http_services = {
    "api-gateway"                   = { port = 8080, mgmt_port = 9080, grpc_port = 0, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 12, public_alb = true }
    "inventory-reservation-service" = { port = 8081, mgmt_port = 9081, grpc_port = 9181, cpu = 2048, memory = 4096, min_tasks = 3, max_tasks = 18, public_alb = false }
    "identity-service"              = { port = 8082, mgmt_port = 9082, grpc_port = 9182, cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 8, public_alb = false }
    "event-catalog-service"         = { port = 8083, mgmt_port = 9083, grpc_port = 9183, cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 6, public_alb = false }
    "sales-campaign-service"        = { port = 8084, mgmt_port = 9084, grpc_port = 9184, cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 6, public_alb = false }
    "payment-integration-service"   = { port = 8085, mgmt_port = 9085, grpc_port = 9185, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 8, public_alb = false }
    "admission-service"             = { port = 8086, mgmt_port = 9086, grpc_port = 9186, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 12, public_alb = false }
    "booking-service"               = { port = 8087, mgmt_port = 9087, grpc_port = 9187, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 10, public_alb = false }
    "ticketing-service"             = { port = 8088, mgmt_port = 9088, grpc_port = 9188, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 10, public_alb = false }
    "read-projection-service"       = { port = 8089, mgmt_port = 9089, grpc_port = 0, cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 14, public_alb = false }
    "payment-egress-gateway"        = { port = 8090, mgmt_port = 9090, grpc_port = 0, cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 6, public_alb = false }
  }

  # Isolated worker pools (DEP-002 / DEP-003 bulkhead isolation)
  worker_services = {
    "inventory-persistence-worker" = { source_service = "inventory-reservation-service", cpu = 1024, memory = 2048, min_tasks = 3, max_tasks = 12 }
    "admission-scheduler-worker"   = { source_service = "admission-service", cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 6 }
    "payment-reconciler-worker"    = { source_service = "payment-integration-service", cpu = 512, memory = 1024, min_tasks = 2, max_tasks = 6 }
    "projection-consumer-worker"   = { source_service = "read-projection-service", cpu = 1024, memory = 2048, min_tasks = 2, max_tasks = 10 }
  }
}

module "network" {
  source = "./modules/network"

  name_prefix                  = local.name_prefix
  vpc_cidr                     = var.vpc_cidr
  availability_zones           = var.availability_zones
  aws_region                   = var.aws_region
  allowed_payment_egress_cidrs = var.allowed_payment_egress_cidrs
}

module "security_iam_secrets" {
  source = "./modules/security_iam_secrets"

  name_prefix   = local.name_prefix
  service_names = concat(keys(local.http_services), keys(local.worker_services))
}

module "rds_postgres" {
  source = "./modules/rds_postgres"

  name_prefix        = local.name_prefix
  data_subnet_ids    = module.network.data_subnet_ids
  security_group_id  = module.network.postgres_security_group_id
  kms_key_arn        = module.security_iam_secrets.data_kms_key_arn
  rds_instance_class = var.rds_instance_class
  logical_databases  = ["identity_db", "catalog_db", "campaign_db", "admission_db", "booking_db", "payment_db", "ticketing_db"]
}

module "docdb_projection" {
  source = "./modules/docdb_projection"

  name_prefix          = local.name_prefix
  data_subnet_ids      = module.network.data_subnet_ids
  security_group_id    = module.network.docdb_security_group_id
  kms_key_arn          = module.security_iam_secrets.data_kms_key_arn
  docdb_instance_class = var.docdb_instance_class
}

module "redis_cluster" {
  source = "./modules/redis_cluster"

  name_prefix               = local.name_prefix
  data_subnet_ids           = module.network.data_subnet_ids
  security_group_id         = module.network.redis_security_group_id
  kms_key_arn               = module.security_iam_secrets.data_kms_key_arn
  inventory_redis_node_type = var.inventory_redis_node_type
  aux_redis_node_type       = var.aux_redis_node_type
}

module "sqs_dynamodb" {
  source = "./modules/sqs_dynamodb"

  name_prefix = local.name_prefix
  kms_key_arn = module.security_iam_secrets.data_kms_key_arn
}

module "msk_kafka" {
  source = "./modules/msk_kafka"

  name_prefix              = local.name_prefix
  data_subnet_ids          = module.network.data_subnet_ids
  security_group_id        = module.network.kafka_security_group_id
  kms_key_arn              = module.security_iam_secrets.data_kms_key_arn
  msk_broker_instance_type = var.msk_broker_instance_type
}

module "ecs_services" {
  source = "./modules/ecs_services"

  name_prefix                     = local.name_prefix
  vpc_id                          = module.network.vpc_id
  app_subnet_ids                  = module.network.app_subnet_ids
  public_subnet_ids               = module.network.public_subnet_ids
  app_security_group_id           = module.network.app_security_group_id
  egress_security_group_id        = module.network.payment_egress_security_group_id
  alb_security_group_id           = module.network.alb_security_group_id
  container_image_registry        = var.container_image_registry
  image_tag                       = var.image_tag
  prescale_multiplier             = var.prescale_multiplier
  alb_certificate_arn             = var.alb_certificate_arn
  cloudfront_origin_verify_secret = var.cloudfront_origin_verify_secret
  http_services                   = local.http_services
  worker_services                 = local.worker_services
  task_execution_role_arn         = module.security_iam_secrets.ecs_execution_role_arn
  service_task_role_arns          = module.security_iam_secrets.service_task_role_arns
}

module "edge_cloudfront_waf" {
  source = "./modules/edge_cloudfront_waf"
  providers = {
    aws           = aws
    aws.us_east_1 = aws.us_east_1
  }

  name_prefix          = local.name_prefix
  dynamic_origin_fqdn  = module.ecs_services.gateway_alb_dns_name
  kms_key_arn          = module.security_iam_secrets.data_kms_key_arn
  origin_verify_secret = var.cloudfront_origin_verify_secret
}
