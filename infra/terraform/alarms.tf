# CloudWatch alarms for the outbox slot. All RDS metrics below are in Bytes.
#
# The slot pins WAL from its last confirmed position. If no publisher streams it (all instances or workers
# down), WAL grows until max_slot_wal_keep_size (51200 MB in main.tf), then the slot is invalidated and
# the events in that WAL are lost. Alarm well before that. See docs/operations.md.

variable "alarm_actions" {
  description = "SNS topic ARNs notified on alarm and recovery"
  type        = list(string)
  default     = []
}

variable "slot_lag_warning_bytes" {
  description = "Warn when the slot holds this much unconsumed WAL (default 10 GiB, ~20% of max_slot_wal_keep_size)"
  type        = number
  default     = 10737418240
}

variable "slot_lag_critical_bytes" {
  description = "Page when the slot holds this much unconsumed WAL (default 30 GiB, ~60% of max_slot_wal_keep_size)"
  type        = number
  default     = 32212254720
}

variable "free_storage_critical_bytes" {
  description = "Page when free storage drops below this (default 20 GiB)"
  type        = number
  default     = 21474836480
}

locals {
  rds_dimensions = { DBInstanceIdentifier = aws_db_instance.main.identifier }
}

# OldestReplicationSlotLag covers every slot on the instance (including physical replica slots), so it
# also fires on a lagging read replica. Either way WAL is piling up.
resource "aws_cloudwatch_metric_alarm" "slot_lag_warning" {
  alarm_name          = "${var.name}-outbox-slot-lag-warning"
  alarm_description   = "Outbox slot is not being consumed (publisher down or slow). WAL is accumulating."
  namespace           = "AWS/RDS"
  metric_name         = "OldestReplicationSlotLag"
  dimensions          = local.rds_dimensions
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.slot_lag_warning_bytes
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions
}

resource "aws_cloudwatch_metric_alarm" "slot_lag_critical" {
  alarm_name          = "${var.name}-outbox-slot-lag-critical"
  alarm_description   = "Outbox slot lag is approaching max_slot_wal_keep_size; past it the slot is invalidated and events are lost. Restore a publisher now."
  namespace           = "AWS/RDS"
  metric_name         = "OldestReplicationSlotLag"
  dimensions          = local.rds_dimensions
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 3
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.slot_lag_critical_bytes
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions
}

resource "aws_cloudwatch_metric_alarm" "free_storage_critical" {
  alarm_name          = "${var.name}-free-storage-critical"
  alarm_description   = "RDS free storage is low (WAL retained by slots counts against it)."
  namespace           = "AWS/RDS"
  metric_name         = "FreeStorageSpace"
  dimensions          = local.rds_dimensions
  statistic           = "Minimum"
  period              = 300
  evaluation_periods  = 1
  comparison_operator = "LessThanThreshold"
  threshold           = var.free_storage_critical_bytes
  treat_missing_data  = "breaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions
}
