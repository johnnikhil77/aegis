# Terraform creates the empty secrets and says who may read each. A person adds the values.
locals {
  secrets = {
    "aegis-db-owner-url"    = ["admin"]
    "aegis-db-api-url"      = ["admin", "api"]
    "aegis-db-worker-url"   = ["admin", "worker"]
    "aegis-db-readonly-url" = ["admin", "worker"]
    "aegis-gemini-api-key"  = ["worker"]
  }
  secret_readers = merge([for s, who in local.secrets : { for w in who : "${s}/${w}" => { secret = s, who = w } }]...)
}

resource "google_secret_manager_secret" "this" {
  for_each  = local.secrets
  secret_id = each.key

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  depends_on = [google_project_service.this]
}

resource "google_secret_manager_secret_iam_member" "reader" {
  for_each  = local.secret_readers
  secret_id = google_secret_manager_secret.this[each.value.secret].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.this[each.value.who].member
}
