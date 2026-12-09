# Throwaway stack for the failover validation in README.md. Not for production: no final snapshots,
# deletion protection off, one-day backups. Destroy it when done (a Multi-AZ DB cluster left running costs
# hundreds of dollars a month).
#
# Isolated: its own VPC, security groups, IAM role and bucket. The instance role can only read this stack's
# bucket, describe this stack's databases and read their master secrets. Nothing outside the stack is
# modified, and `terraform destroy` removes everything it created.
#
#   terraform apply -var region=us-east-1                            # tests 1 and 3: Multi-AZ DB instance
#   terraform apply -var region=us-east-1 -var replica=true          # test 3: add the read replica
#   terraform apply -var region=us-east-1 -var instance=false -var cluster=true   # test 2: Multi-AZ DB cluster

terraform {
  required_version = ">= 1.11" # ephemeral values and write-only attributes: passwords never in state
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 6.0" }
    random = { source = "hashicorp/random", version = "~> 3.7" }
  }
}

variable "region" { type = string }
variable "instance" {
  description = "Multi-AZ DB instance (tests 1 and 3)"
  type        = bool
  default     = true
}
variable "replica" {
  description = "Read replica of the instance, with failover-slot sync (test 3)"
  type        = bool
  default     = false
}
variable "synchronized_standby_slots" {
  description = "Physical slot of the replica on the instance (test 3): `harness standby-slot`"
  type        = string
  default     = ""
  validation {
    condition     = can(regex("^(rds_[a-z0-9_]+)?$", var.synchronized_standby_slots))
    error_message = "Expected an RDS physical slot name (rds_...)."
  }
}
variable "cluster" {
  description = "Multi-AZ DB cluster (test 2)"
  type        = bool
  default     = false
}
variable "db_instance_class" {
  type    = string
  default = "db.t4g.small"
}
variable "cluster_instance_class" {
  description = "Multi-AZ DB clusters support fewer classes than instances: no db.t*, cheapest is db.c6gd.medium"
  type        = string
  default     = "db.c6gd.medium"
}
variable "slot_lag_alarm_bytes" {
  description = "Low on purpose: the alarm test stops the workers and waits for this much WAL"
  type        = number
  default     = 5242880
}
variable "budget_email" {
  description = "Optional: email notified when this month's account spend passes 50% of $20"
  type        = string
  default     = null
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = local.name }
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
data "aws_availability_zones" "available" {
  state = "available"
  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"] # regular zones, no Local/Wavelength Zones
  }
}
# Not every Availability Zone offers t4g (e.g. use1-az3).
data "aws_ec2_instance_type_offerings" "t4g" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = ["t4g.medium"]
  }
}
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  name    = "outbox-validation" # the README commands use these identifiers
  db_name = "validation"        # harness.sh connects to this database
  family  = "postgres18"
  # A Multi-AZ DB cluster needs subnets in 3 Availability Zones.
  azs = slice(sort(setintersection(data.aws_availability_zones.available.names, data.aws_ec2_instance_type_offerings.t4g.locations)), 0, 3)
}

# ---------- network: own VPC, public subnets without NAT; the database only reachable from the harness ----------

resource "aws_vpc" "main" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}
resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}
resource "aws_route_table" "main" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}
resource "aws_subnet" "main" {
  count             = 3
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)
  availability_zone = local.azs[count.index]
}
resource "aws_route_table_association" "main" {
  count          = 3
  subnet_id      = aws_subnet.main[count.index].id
  route_table_id = aws_route_table.main.id
}

resource "aws_security_group" "harness" {
  name   = "${local.name}-harness"
  vpc_id = aws_vpc.main.id
}
resource "aws_vpc_security_group_egress_rule" "harness" {
  security_group_id = aws_security_group.harness.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_security_group" "db" {
  name   = "${local.name}-db"
  vpc_id = aws_vpc.main.id
}
resource "aws_vpc_security_group_ingress_rule" "db" {
  security_group_id            = aws_security_group.db.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.harness.id
}

resource "aws_db_subnet_group" "db" {
  name       = local.name
  subnet_ids = aws_subnet.main[*].id
}

# ---------- tests 1 and 3: Multi-AZ DB instance (+ read replica) ----------

resource "aws_db_parameter_group" "primary" {
  name   = "${local.name}-primary"
  family = local.family
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
  dynamic "parameter" {
    for_each = var.synchronized_standby_slots == "" ? [] : [var.synchronized_standby_slots]
    content {
      name  = "synchronized_standby_slots"
      value = parameter.value
    }
  }
}

# The instance's master password. RDS can't create a read replica of an instance whose password it manages
# in Secrets Manager (manage_master_user_password), so the stack keeps its own secret. The password is
# ephemeral and only written to write-only attributes: it is never in Terraform state. The instance reads
# it back from the secret, so the two can't drift apart (partial apply, instance replaced).
ephemeral "random_password" "master" {
  length  = 32
  special = false
}
resource "aws_secretsmanager_secret" "master" {
  count                   = var.instance ? 1 : 0
  name                    = "${local.name}-master" # harness.sh reads it by this name
  recovery_window_in_days = 0                      # deleted at destroy, not scheduled for deletion
}
resource "aws_secretsmanager_secret_version" "master" {
  count                    = var.instance ? 1 : 0
  secret_id                = aws_secretsmanager_secret.master[0].id
  secret_string_wo         = ephemeral.random_password.master.result
  secret_string_wo_version = 1 # written once; later applies keep the stored password
}
ephemeral "aws_secretsmanager_secret_version" "master" {
  count      = var.instance ? 1 : 0
  secret_id  = aws_secretsmanager_secret.master[0].arn
  depends_on = [aws_secretsmanager_secret_version.master] # the version's secret_id is sometimes null here on a first apply
}

resource "aws_db_instance" "main" {
  count                   = var.instance ? 1 : 0
  identifier              = local.name
  engine                  = "postgres"
  engine_version          = "18" # major only: RDS picks the minor, later applies don't upgrade it
  instance_class          = var.db_instance_class
  allocated_storage       = 20
  storage_type            = "gp3"
  db_name                 = local.db_name
  username                = "postgres"
  password_wo             = ephemeral.aws_secretsmanager_secret_version.master[0].secret_string
  password_wo_version     = 1
  parameter_group_name    = aws_db_parameter_group.primary.name
  multi_az                = true
  db_subnet_group_name    = aws_db_subnet_group.db.name
  vpc_security_group_ids  = [aws_security_group.db.id]
  storage_encrypted       = true
  backup_retention_period = 1 # a read replica needs backups on the source
  apply_immediately       = true
  skip_final_snapshot     = true
}

# The replica's copy of the failover slot is kept in sync (PostgreSQL 17+ slot synchronization).
resource "aws_db_parameter_group" "replica" {
  name   = "${local.name}-replica"
  family = local.family
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
  parameter {
    name  = "sync_replication_slots"
    value = "1"
  }
  parameter {
    name  = "hot_standby_feedback"
    value = "1"
  }
  parameter {
    name  = "rds.logical_slot_sync_dbname"
    value = local.db_name
  }
}

resource "aws_db_instance" "replica" {
  count                  = var.instance && var.replica ? 1 : 0
  identifier             = "${local.name}-replica"
  replicate_source_db    = aws_db_instance.main[0].identifier
  instance_class         = var.db_instance_class
  parameter_group_name   = aws_db_parameter_group.replica.name
  vpc_security_group_ids = [aws_security_group.db.id]
  storage_encrypted      = true # inherited from the source; unset, every later apply replaces the replica
  apply_immediately      = true
  skip_final_snapshot    = true
}

# Fires when the slot is not consumed. The alarm test stops the workers to see it fire.
resource "aws_cloudwatch_metric_alarm" "slot_lag" {
  count               = var.instance ? 1 : 0
  alarm_name          = "${local.name}-slot-lag"
  namespace           = "AWS/RDS"
  metric_name         = "OldestReplicationSlotLag"
  dimensions          = { DBInstanceIdentifier = aws_db_instance.main[0].identifier }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.slot_lag_alarm_bytes
  treat_missing_data  = "notBreaching"
}

# ---------- test 2: Multi-AZ DB cluster ----------

resource "aws_rds_cluster_parameter_group" "cluster" {
  name   = "${local.name}-cluster"
  family = local.family
  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
}

resource "aws_rds_cluster" "cluster" {
  count                           = var.cluster ? 1 : 0
  cluster_identifier              = "${local.name}-cluster"
  engine                          = "postgres"
  engine_version                  = "18"
  db_cluster_instance_class       = var.cluster_instance_class
  storage_type                    = "gp3"
  allocated_storage               = 20 # gp3 below 400 GiB has fixed IOPS, so no iops (see README if AWS rejects it)
  database_name                   = local.db_name
  master_username                 = "postgres"
  manage_master_user_password     = true
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.cluster.name
  db_subnet_group_name            = aws_db_subnet_group.db.name
  vpc_security_group_ids          = [aws_security_group.db.id]
  publicly_accessible             = false # the API default is public in a VPC with an internet gateway
  storage_encrypted               = true
  backup_retention_period         = 1
  apply_immediately               = true
  skip_final_snapshot             = true
}

# ---------- harness instance: Kafka, 2 publisher-workers, writer, checker (all in Docker) ----------

resource "aws_s3_bucket" "harness" {
  bucket_prefix = "${local.name}-"
  force_destroy = true # holds only the harness build; destroy deletes it
}
resource "aws_s3_bucket_public_access_block" "harness" {
  bucket                  = aws_s3_bucket.harness.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_iam_role" "harness" {
  name = "${local.name}-harness"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}
resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.harness.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}
locals {
  rds_arn = "arn:${data.aws_partition.current.partition}:rds:${var.region}:${data.aws_caller_identity.current.account_id}"
  # Only this stack's master secrets: its own for the instance (and replica), RDS-managed for the cluster.
  master_secrets = concat(
    aws_secretsmanager_secret.master[*].arn,
    [for c in aws_rds_cluster.cluster : c.master_user_secret[0].secret_arn],
  )
}
resource "aws_iam_role_policy" "harness" {
  role = aws_iam_role.harness.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      { Effect = "Allow", Action = "s3:GetObject", Resource = "${aws_s3_bucket.harness.arn}/*" },
      { Effect = "Allow", Action = "rds:DescribeDBInstances", Resource = "${local.rds_arn}:db:${local.name}*" },
      { Effect = "Allow", Action = "rds:DescribeDBClusters", Resource = "${local.rds_arn}:cluster:${local.name}*" },
      ], length(local.master_secrets) == 0 ? [] : [
      { Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = local.master_secrets },
    ])
  })
}
resource "aws_iam_instance_profile" "harness" {
  name = "${local.name}-harness"
  role = aws_iam_role.harness.name
}

resource "aws_instance" "harness" {
  ami                         = data.aws_ssm_parameter.al2023.value
  instance_type               = "t4g.medium"
  subnet_id                   = aws_subnet.main[0].id
  vpc_security_group_ids      = [aws_security_group.harness.id]
  iam_instance_profile        = aws_iam_instance_profile.harness.name
  associate_public_ip_address = true # no NAT gateway: reaches SSM, S3, Docker Hub directly; no inbound rules
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1 # containers can't reach the instance credentials; only the host's aws CLI
  }
  root_block_device {
    volume_size = 30
    volume_type = "gp3"
    encrypted   = true
  }
  lifecycle {
    ignore_changes = [ami] # a newer AL2023 between applies must not replace the instance (Kafka, results)
  }
  depends_on = [aws_route_table_association.main] # user data needs the internet on first boot
  user_data = templatefile("${path.module}/user-data.sh", {
    region = var.region
    name   = local.name
    bucket = aws_s3_bucket.harness.bucket
  })
}

# ---------- cost guard ----------

resource "aws_budgets_budget" "guard" {
  count        = var.budget_email == null ? 0 : 1
  name         = local.name
  budget_type  = "COST"
  limit_amount = "20"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}

output "region" { value = var.region }
output "instance_id" { value = aws_instance.harness.id }
output "bucket" { value = aws_s3_bucket.harness.bucket }
