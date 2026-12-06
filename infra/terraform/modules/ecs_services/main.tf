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
variable "alb_certificate_arn" {
  type    = string
  default = ""
}
variable "cloudfront_origin_verify_secret" {
  type      = string
  sensitive = true
  default   = ""
}
variable "http_services" {
  type = map(object({
    port       = number
    mgmt_port  = number
    grpc_port  = optional(number, 0)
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

resource "aws_lb_target_group" "gateway" {
  name        = "${var.name_prefix}-gw-tg"
  port        = 8080
  protocol    = "HTTP"
  target_type = "ip"
  vpc_id      = var.vpc_id

  health_check {
    enabled             = true
    path                = "/actuator/health/readiness"
    port                = "9080"
    protocol            = "HTTP"
    matcher             = "200"
    interval            = 15
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "gateway_https" {
  count             = var.alb_certificate_arn != "" ? 1 : 0
  load_balancer_arn = aws_lb.gateway.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.alb_certificate_arn

  default_action {
    type = "fixed-response"
    fixed_response {
      content_type = "application/json"
      message_body = "{\"error\":\"FORBIDDEN_DIRECT_ORIGIN\"}"
      status_code  = "403"
    }
  }
}

resource "aws_lb_listener_rule" "gateway_cloudfront_verified" {
  count        = var.alb_certificate_arn != "" ? 1 : 0
  listener_arn = aws_lb_listener.gateway_https[0].arn
  priority     = 10

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.gateway.arn
  }

  condition {
    http_header {
      http_header_name = "X-Origin-Verify"
      values           = [var.cloudfront_origin_verify_secret]
    }
  }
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
      portMappings = concat(
        [
          { containerPort = each.value.port, protocol = "tcp" },
          { containerPort = each.value.mgmt_port, protocol = "tcp" }
        ],
        each.value.grpc_port > 0 ? [{ containerPort = each.value.grpc_port, protocol = "tcp" }] : []
      )
      environment = concat(
        [
          { name = "SPRING_PROFILES_ACTIVE", value = "prod" },
          { name = "SERVER_ADDRESS", value = "0.0.0.0" },
          { name = "MANAGEMENT_ADDRESS", value = each.value.public_alb ? "0.0.0.0" : "127.0.0.1" },
          { name = "MANAGEMENT_PORT", value = tostring(each.value.mgmt_port) }
        ],
        each.value.grpc_port > 0 ? [
          { name = "GRPC_BIND_ADDRESS", value = "0.0.0.0" },
          { name = "GRPC_PORT", value = tostring(each.value.grpc_port) }
        ] : []
      )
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

  dynamic "load_balancer" {
    for_each = each.value.public_alb ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.gateway.arn
      container_name   = each.key
      container_port   = each.value.port
    }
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
