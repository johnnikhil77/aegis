# ---- audit anchors, outside the database (S14) -------------------------------------------
resource "google_logging_project_bucket_config" "anchors" {
  project        = var.project_id
  location       = var.region
  bucket_id      = "aegis-audit-anchors"
  description    = "Heads of the AEGIS audit chain. Compare with `aegis audit verify --anchors`."
  retention_days = var.anchor_retention_days
  locked         = var.lock_anchor_bucket

  depends_on = [google_project_service.this]
}

locals {
  worker_logs = "resource.type=\"cloud_run_worker_pool\" AND resource.labels.worker_pool_name=\"aegis-workers\""
}

resource "google_logging_project_sink" "anchors" {
  name                   = "aegis-audit-anchors"
  destination            = "logging.googleapis.com/${google_logging_project_bucket_config.anchors.id}"
  filter                 = "${local.worker_logs} AND jsonPayload.event=\"audit.anchor\""
  unique_writer_identity = true
}

# ---- alerts ------------------------------------------------------------------------------
resource "google_monitoring_notification_channel" "email" {
  display_name = "AEGIS alerts"
  type         = "email"
  labels       = { email_address = var.alert_email }

  depends_on = [google_project_service.this]
}

resource "google_monitoring_alert_policy" "malformed_wakeups" {
  display_name          = "AEGIS: malformed wake-up messages"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = "Messages in the dead-letter subscription"
    condition_threshold {
      filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${google_pubsub_subscription.dead_letter.name}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }
  documentation {
    content = "Someone other than AEGIS, or a broken version, publishes to aegis-run-wakeups. Check who may publish."
  }
}

resource "google_monitoring_alert_policy" "errors" {
  display_name          = "AEGIS: errors in the log"
  combiner              = "OR"
  notification_channels = [google_monitoring_notification_channel.email.id]

  conditions {
    display_name = "severity ERROR or higher"
    condition_matched_log {
      filter = "severity>=ERROR AND ((${local.worker_logs}) OR (resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${local.api_name}\"))"
    }
  }
  alert_strategy {
    notification_rate_limit {
      period = "3600s"
    }
    auto_close = "86400s"
  }
}
