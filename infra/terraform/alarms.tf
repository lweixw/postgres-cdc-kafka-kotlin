# CloudWatch alarms for the outbox slot. All RDS metrics below are in Bytes.
#
# The slot pins WAL from its last confirmed position. If no publisher streams it (all instances or workers
# down), WAL grows at up to peak_wal_mib_per_second until max_slot_wal_keep_size (main.tf), then the slot
# is invalidated and the events in that WAL are lost. The lag thresholds are set in time at the peak WAL
# rate: how long the slot has been stuck, and how long is left. See docs/operations.md.

variable "alarm_actions" {
  description = "SNS topic ARNs notified on alarm and recovery"
  type        = list(string)
  default     = []
}

variable "slot_lag_warning_minutes" {
  description = "Warn when the slot holds this many minutes of WAL at the peak rate (publisher down or slow)"
  type        = number
  default     = 15
}

variable "slot_lag_critical_minutes_left" {
  description = "Page when this many minutes remain, at the peak rate, before the slot is invalidated"
  type        = number
  default     = 60
}

variable "free_storage_critical_bytes" {
  description = "Page when free storage drops below this (default 20 GiB)"
  type        = number
  default     = 21474836480
}

locals {
  rds_dimensions          = { DBInstanceIdentifier = aws_db_instance.main.identifier }
  slot_lag_warning_bytes  = var.peak_wal_mib_per_second * var.slot_lag_warning_minutes * 60 * 1048576
  slot_lag_critical_bytes = (local.slot_wal_cap_mib - var.peak_wal_mib_per_second * var.slot_lag_critical_minutes_left * 60) * 1048576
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
  threshold           = local.slot_lag_warning_bytes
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
  threshold           = local.slot_lag_critical_bytes
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
  ok_actions          = var.alarm_actions

  lifecycle {
    precondition {
      condition     = local.slot_lag_critical_bytes > local.slot_lag_warning_bytes
      error_message = "publisher_outage_hours is too short for the slot-lag warning and critical alarms to fire in that order."
    }
  }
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
