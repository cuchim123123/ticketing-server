variable "name_prefix" { type = string }
variable "data_subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "kms_key_arn" { type = string }
variable "msk_broker_instance_type" { type = string }

resource "aws_msk_configuration" "ticketing" {
  name           = "${var.name_prefix}-msk-config"
  kafka_versions = ["3.7.x"]

  server_properties = <<-EOF
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    log.retention.hours=168
    unclean.leader.election.enable=false
  EOF
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${var.name_prefix}-kafka"
  kafka_version          = "3.7.x"
  number_of_broker_nodes = 3

  configuration_info {
    arn      = aws_msk_configuration.ticketing.arn
    revision = aws_msk_configuration.ticketing.latest_revision
  }

  broker_node_group_info {
    instance_type   = var.msk_broker_instance_type
    client_subnets  = var.data_subnet_ids
    security_groups = [var.security_group_id]
    storage_info {
      ebs_storage_info {
        volume_size = 250
      }
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = var.kms_key_arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }
}

output "bootstrap_brokers_sasl_iam" { value = aws_msk_cluster.this.bootstrap_brokers_sasl_iam }
