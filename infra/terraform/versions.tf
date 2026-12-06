terraform {
  required_version = ">= 1.9.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }

  # Production remote state backend is injected via `-backend-config` at deploy time
  # after GOV-001 cloud authorization. Never commit account IDs or bucket credentials.
  # backend "s3" {
  #   encrypt        = true
  #   dynamodb_table = "ticketing-terraform-locks"
  # }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project      = "ticketing-platform"
      Environment  = var.environment
      ManagedBy    = "terraform"
      Architecture = "v4.2-adr-closed"
    }
  }
}

# Required by AWS WAFv2 for scope = "CLOUDFRONT" resources.
provider "aws" {
  alias  = "us_east_1"
  region = "us-east-1"

  default_tags {
    tags = {
      Project      = "ticketing-platform"
      Environment  = var.environment
      ManagedBy    = "terraform"
      Architecture = "v4.2-adr-closed"
    }
  }
}
