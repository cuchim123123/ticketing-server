variable "name_prefix" { type = string }
variable "vpc_id" { type = string }
variable "app_subnet_ids" { type = list(string) }
variable "public_subnet_ids" { type = list(string) }
variable "app_security_group_id" { type = string }
variable "egress_security_group_id" { type = string }
variable "alb_security_group_id" { type = string }
variable "container_image_registry" { type = string }
variable "image_tag" { type = string }
variable "prescale_multiplier" { type = number }
variable "http_services" {
  type = map(object({
    port       = number
    mgmt_port  = number
    cpu        = number
    memory     = number
    min_tasks  = number
    max_tasks  = number
    public_alb = bool
  }))
}
variable "worker_services" {
  type = map(object({
    source_service = string
    cpu            = number
    memory         = number
    min_tasks      = number
    max_tasks      = number
  }))
}
variable "task_execution_role_arn" { type = string }
variable "service_task_role_arns" { type = map(string) }

resource "aws_ecs_cluster" "this" {
  name = "${var.name_prefix}-cluster"
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_service_discovery_private_dns_namespace" "internal" {
  name        = "${var.name_prefix}.internal"
  description = "Private Cloud Map service discovery for internal gRPC/TLS calls"
  vpc         = var.vpc_id
}

resource "aws_lb" "gateway" {
  name               = "${var.name_prefix}-gw-alb"
  internal           = false
  load_balancer_type = "application"
  security_groups    = [var.alb_security_group_id]
  subnets            = var.public_subnet_ids
  idle_timeout       = 300 # Supports long-lived authenticated SSE streams
}

resource "aws_service_discovery_service" "http" {
  for_each = var.http_services
  name     = each.key

  dns_config {
    namespace_id = aws_service_discovery_private_dns_namespace.internal.id
    dns_records {
      ttl  = 10
      type = "A"
    }
    routing_policy = "MULTIVALUE"
  }
}

resource "aws_ecs_task_definition" "http" {
  for_each                 = var.http_services
  family                   = "${var.name_prefix}-${each.key}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = tostring(each.value.cpu)
  memory                   = tostring(each.value.memory)
  execution_role_arn       = var.task_execution_role_arn
  task_role_arn            = var.service_task_role_arns[each.key]

  container_definitions = jsonencode([
    {
      name        = each.key
      image       = "${var.container_image_registry}/${each.key}:${var.image_tag}"
      essential   = true
      stopTimeout = 60
      portMappings = [
        { containerPort = each.value.port, protocol = "tcp" }
      ]
      environment = [
        { name = "SPRING_PROFILES_ACTIVE", value = "prod" },
        { name = "MANAGEMENT_SERVER_ADDRESS", value = "127.0.0.1" },
        { name = "MANAGEMENT_SERVER_PORT", value = tostring(each.value.mgmt_port) }
      ]
    }
  ])
}

resource "aws_ecs_service" "http" {
  for_each        = var.http_services
  name            = each.key
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.http[each.key].arn
  desired_count   = each.value.min_tasks * var.prescale_multiplier
  launch_type     = "FARGATE"

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets = var.app_subnet_ids
    security_groups = each.key == "payment-egress-gateway" ? [
      var.app_security_group_id,
      var.egress_security_group_id
    ] : [var.app_security_group_id]
    assign_public_ip = false
  }

  service_registries {
    registry_arn = aws_service_discovery_service.http[each.key].arn
  }
}

resource "aws_ecs_task_definition" "worker" {
  for_each                 = var.worker_services
  family                   = "${var.name_prefix}-${each.key}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = tostring(each.value.cpu)
  memory                   = tostring(each.value.memory)
  execution_role_arn       = var.task_execution_role_arn
  task_role_arn            = var.service_task_role_arns[each.key]

  container_definitions = jsonencode([
    {
      name        = each.key
      image       = "${var.container_image_registry}/${each.value.source_service}:${var.image_tag}"
      essential   = true
      stopTimeout = 90
      environment = [
        { name = "SPRING_PROFILES_ACTIVE", value = "prod,worker" },
        { name = "TICKETING_WORKER_ROLE", value = each.key }
      ]
    }
  ])
}

resource "aws_ecs_service" "worker" {
  for_each        = var.worker_services
  name            = each.key
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.worker[each.key].arn
  desired_count   = each.value.min_tasks
  launch_type     = "FARGATE"

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = var.app_subnet_ids
    security_groups  = [var.app_security_group_id]
    assign_public_ip = false
  }
}

output "cluster_name" { value = aws_ecs_cluster.this.name }
output "cloudmap_namespace" { value = aws_service_discovery_private_dns_namespace.internal.name }
output "gateway_alb_dns_name" { value = aws_lb.gateway.dns_name }
