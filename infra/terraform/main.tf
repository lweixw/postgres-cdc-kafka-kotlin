# Example: RDS for PostgreSQL 17 configured for the outbox (logical replication).
#
# Two stages, because the postgresql provider needs the instance to exist and be reachable
# from wherever Terraform runs (VPN / bastion / CI runner inside the VPC):
#   1. terraform apply -target=aws_db_instance.main
#   2. terraform apply
#
# The replication slot is NOT created here: the postgresql provider's
# postgresql_replication_slot resource cannot set failover = true. Create it once, before the service
# accepts traffic (events emitted before the slot exists are never streamed): run publisher-worker's first
# deployment with OUTBOX_CREATE_SLOT=true, or the slot statement from infra/sql/bootstrap.sql.
#
# Secrets stay out of state: the master secret is read ephemerally and the publisher password is
# write-only. Requires Terraform >= 1.11. Pass outbox_publisher_password on every plan/apply.
# Download the RDS CA bundle next to this file for TLS verification:
#   curl -o global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem

terraform {
  required_version = ">= 1.11" # ephemeral values (1.10) and write-only password_wo (1.11)
  required_providers {
    aws        = { source = "hashicorp/aws", version = "~> 6.74" }
    postgresql = { source = "cyrilgdn/postgresql", version = "~> 1.27" }
  }
}

variable "name" {
  type    = string
  default = "orders"
}
variable "db_subnet_group_name" { type = string }
variable "vpc_security_group_ids" { type = list(string) }
variable "outbox_publisher_password" {
  type      = string
  sensitive = true
  ephemeral = true
}
variable "outbox_publisher_password_version" {
  description = "Bump to rotate the publisher password (write-only attributes are not diffed)"
  type        = string
  default     = "1"
}

locals {
  publication = "${var.name}_outbox" # must match OutboxConfig.publication
}

resource "aws_db_parameter_group" "outbox" {
  name   = "${var.name}-pg17-outbox"
  family = "postgres17"

  # Static: takes effect at instance creation, or after a reboot for an existing instance.
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
  parameter {
    name         = "max_replication_slots"
    value        = "10"
    apply_method = "pending-reboot"
  }
  parameter {
    name         = "max_wal_senders"
    value        = "15"
    apply_method = "pending-reboot"
  }
  # Dynamic. Caps WAL a stuck/abandoned slot can retain (MB). When exceeded the slot is
  # invalidated and events are lost, so alert on slot lag well before this.
  parameter {
    name         = "max_slot_wal_keep_size"
    value        = "51200"
    apply_method = "immediate"
  }

  # Only for read-replica promotion with PG17 failover slots: set to the physical slot of the
  # replica you would promote (find it on the primary:
  # SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'physical').
  # parameter {
  #   name  = "synchronized_standby_slots"
  #   value = "<physical slot name>"
  # }
}

resource "aws_db_instance" "main" {
  identifier                  = var.name
  engine                      = "postgres"
  engine_version              = "17"
  instance_class              = "db.m7g.large"
  allocated_storage           = 100
  storage_type                = "gp3"
  db_name                     = var.name
  username                    = "postgres"
  manage_master_user_password = true # password in Secrets Manager
  parameter_group_name        = aws_db_parameter_group.outbox.name
  multi_az                    = true
  db_subnet_group_name        = var.db_subnet_group_name
  vpc_security_group_ids      = var.vpc_security_group_ids
  storage_encrypted           = true
  backup_retention_period     = 7
  apply_immediately           = false
  skip_final_snapshot         = false
  final_snapshot_identifier   = "${var.name}-final"
}

# Optional: read replica whose copy of the failover slot is kept in sync (PG17).
# resource "aws_db_parameter_group" "replica" {
#   name   = "${var.name}-pg17-outbox-replica"
#   family = "postgres17"
#   parameter {
#     name         = "rds.logical_replication"
#     value        = "1"
#     apply_method = "pending-reboot"
#   }
#   parameter {
#     name  = "sync_replication_slots"
#     value = "1"
#   }
#   parameter {
#     name  = "hot_standby_feedback"
#     value = "1"
#   }
#   parameter {
#     name  = "rds.logical_slot_sync_dbname"
#     value = var.name
#   }
# }

# ---------- in-database objects (stage 2) ----------

ephemeral "aws_secretsmanager_secret_version" "master" {
  secret_id = aws_db_instance.main.master_user_secret[0].secret_arn
}

provider "postgresql" {
  host        = aws_db_instance.main.address
  port        = aws_db_instance.main.port
  database    = var.name
  username    = jsondecode(ephemeral.aws_secretsmanager_secret_version.master.secret_string)["username"]
  password    = jsondecode(ephemeral.aws_secretsmanager_secret_version.master.secret_string)["password"]
  sslmode     = "verify-full"
  sslrootcert = "${path.module}/global-bundle.pem"
  superuser   = false # the RDS master user is not a real superuser
}

# Role used by OutboxPublisher (replication connection + slot creation).
# Highly sensitive: rds_replication lets it decode every row change in the database and drop or
# advance the outbox slot. Keep it in Secrets Manager and only in publisher-worker.
resource "postgresql_role" "outbox_publisher" {
  name                = "outbox_publisher"
  login               = true
  password_wo         = var.outbox_publisher_password
  password_wo_version = var.outbox_publisher_password_version
}

# On RDS, REPLICATION is granted via membership in rds_replication.
resource "postgresql_grant_role" "outbox_publisher_replication" {
  role       = postgresql_role.outbox_publisher.name
  grant_role = "rds_replication"
}

# Empty publication: pgoutput requires one; logical decoding messages do not depend on its tables.
resource "postgresql_publication" "outbox" {
  name     = local.publication
  database = var.name
}

# The application role needs nothing extra for pg_logical_emit_message. Security note: neither does any
# other role that can connect to this database, and the publisher forwards whatever it emits with the
# outbox prefix. Restrict CONNECT on the database and limit the publisher's Kafka principal (ACLs) to
# the outbox topics. See docs/operations.md#security.
