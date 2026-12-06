terraform {
  required_providers {
    aws = {
      source                = "hashicorp/aws"
      configuration_aliases = [aws.us_east_1]
    }
  }
}

variable "name_prefix" { type = string }
variable "dynamic_origin_fqdn" { type = string }
variable "kms_key_arn" { type = string }
variable "origin_verify_secret" {
  type      = string
  sensitive = true
  default   = ""
}

resource "aws_s3_bucket" "public_snapshots" {
  bucket = "${var.name_prefix}-public-snapshots"
}

resource "aws_s3_bucket_public_access_block" "public_snapshots" {
  bucket                  = aws_s3_bucket.public_snapshots.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "public_snapshots" {
  bucket = aws_s3_bucket.public_snapshots.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
  }
}

# Separate private bucket for event catalog media (ADR-05 / init-aws.sh parity)
resource "aws_s3_bucket" "catalog_media" {
  bucket = "${var.name_prefix}-catalog-media"
}

resource "aws_s3_bucket_public_access_block" "catalog_media" {
  bucket                  = aws_s3_bucket.catalog_media.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "catalog_media" {
  bucket = aws_s3_bucket.catalog_media.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
  }
}

resource "aws_cloudfront_origin_access_control" "s3_oac" {
  name                              = "${var.name_prefix}-s3-oac"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

# CLOUDFRONT-scoped WAFv2 MUST be provisioned in us-east-1.
resource "aws_wafv2_web_acl" "edge" {
  provider = aws.us_east_1
  name     = "${var.name_prefix}-edge-waf"
  scope    = "CLOUDFRONT"

  default_action {
    allow {}
  }

  rule {
    name     = "rate-limit-per-ip"
    priority = 10
    action {
      block {}
    }
    statement {
      rate_based_statement {
        limit              = 2000
        aggregate_key_type = "IP"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "${var.name_prefix}-rate-limit"
      sampled_requests_enabled   = true
    }
  }

  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "${var.name_prefix}-edge-waf"
    sampled_requests_enabled   = true
  }
}

# Managed CloudFront policies (CachingDisabled = 4135ea2d-6df8-44a3-9df3-4b5a84be39ad,
# CachingOptimized = 658327ea-f89d-4fab-a63d-7e88639e58f6, AllViewer = 216adef6-5c7f-47e4-b989-5492eafa07d3)
resource "aws_cloudfront_distribution" "edge" {
  enabled             = true
  is_ipv6_enabled     = true
  default_root_object = "index.html"
  web_acl_id          = aws_wafv2_web_acl.edge.arn

  origin {
    domain_name              = aws_s3_bucket.public_snapshots.bucket_regional_domain_name
    origin_id                = "s3-snapshots-spa"
    origin_access_control_id = aws_cloudfront_origin_access_control.s3_oac.id
  }

  origin {
    domain_name = var.dynamic_origin_fqdn
    origin_id   = "alb-api-gateway"
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
    dynamic "custom_header" {
      for_each = nonsensitive(var.origin_verify_secret != "") ? [1] : []
      content {
        name  = "X-Origin-Verify"
        value = var.origin_verify_secret
      }
    }
  }

  default_cache_behavior {
    target_origin_id       = "s3-snapshots-spa"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD", "OPTIONS"]
    cached_methods         = ["GET", "HEAD"]
    cache_policy_id        = "658327ea-f89d-4fab-a63d-7e88639e58f6"
  }

  # Dynamic authenticated APIs, SSE streams, QR credentials, and webhooks NEVER share CDN cache
  dynamic "ordered_cache_behavior" {
    for_each = toset(["/api/*", "/sse/*", "/webhooks/*"])
    content {
      path_pattern             = ordered_cache_behavior.value
      target_origin_id         = "alb-api-gateway"
      viewer_protocol_policy   = "https-only"
      allowed_methods          = ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]
      cached_methods           = ["GET", "HEAD"]
      cache_policy_id          = "4135ea2d-6df8-44a3-9df3-4b5a84be39ad"
      origin_request_policy_id = "216adef6-5c7f-47e4-b989-5492eafa07d3"
    }
  }

  restrictions {
    geo_restriction { restriction_type = "none" }
  }

  viewer_certificate {
    cloudfront_default_certificate = true
  }
}

# OAC S3 bucket policy strictly allowing ONLY this CloudFront distribution to read public snapshots
resource "aws_s3_bucket_policy" "public_snapshots_oac" {
  bucket = aws_s3_bucket.public_snapshots.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowCloudFrontServicePrincipalReadOnly"
      Effect    = "Allow"
      Principal = { Service = "cloudfront.amazonaws.com" }
      Action    = "s3:GetObject"
      Resource  = "${aws_s3_bucket.public_snapshots.arn}/*"
      Condition = {
        StringEquals = {
          "AWS:SourceArn" = aws_cloudfront_distribution.edge.arn
        }
      }
    }]
  })
}

output "cloudfront_domain_name" { value = aws_cloudfront_distribution.edge.domain_name }
output "cloudfront_distribution_arn" { value = aws_cloudfront_distribution.edge.arn }
output "public_snapshot_bucket_name" { value = aws_s3_bucket.public_snapshots.id }
output "public_snapshot_bucket_arn" { value = aws_s3_bucket.public_snapshots.arn }
output "catalog_media_bucket_name" { value = aws_s3_bucket.catalog_media.id }
output "catalog_media_bucket_arn" { value = aws_s3_bucket.catalog_media.arn }
