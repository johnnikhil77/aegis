resource "google_sql_database_instance" "aegis" {
  name                = "aegis"
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = var.database_deletion_protection

  settings {
    edition                     = "ENTERPRISE"
    tier                        = var.database_tier
    availability_type           = "ZONAL" # staging; REGIONAL adds a standby and doubles the price
    disk_type                   = "PD_SSD"
    disk_size                   = 10
    disk_autoresize             = true
    disk_autoresize_limit       = 20 # a runaway table must not become a runaway bill
    deletion_protection_enabled = var.database_deletion_protection

    # Public address, but no network is allowed in: the only way is Google's connector, which checks IAM.
    connector_enforcement = "REQUIRED"
    ip_configuration {
      ipv4_enabled = true
      ssl_mode     = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = "03:00"
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 3
      backup_retention_settings {
        retained_backups = 7
      }
    }
  }

  depends_on = [google_project_service.this]
}

resource "google_sql_database" "aegis" {
  name            = "aegis"
  instance        = google_sql_database_instance.aegis.name
  deletion_policy = "ABANDON"
}

# Passwords never pass through Terraform, whose state file would keep them. The runbook sets them.
resource "google_project_iam_member" "sql_client" {
  for_each = google_service_account.this
  project  = var.project_id
  role     = "roles/cloudsql.client"
  member   = each.value.member
}
