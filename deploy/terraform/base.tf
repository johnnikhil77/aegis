locals {
  services = toset([
    "artifactregistry.googleapis.com", "iap.googleapis.com", "logging.googleapis.com", "monitoring.googleapis.com",
    "pubsub.googleapis.com", "run.googleapis.com", "secretmanager.googleapis.com", "sqladmin.googleapis.com",
  ])
}

resource "google_project_service" "this" {
  for_each           = local.services
  service            = each.value
  disable_on_destroy = false
}

resource "google_artifact_registry_repository" "aegis" {
  repository_id = "aegis"
  location      = var.region
  format        = "DOCKER"

  docker_config {
    immutable_tags = true
  }

  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 5
    }
  }
  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s"
    }
  }

  depends_on = [google_project_service.this]
}

# ---- one identity per process (S12). None has a key (S13): Cloud Run provides short-lived tokens.
resource "google_service_account" "this" {
  for_each = {
    api    = "AEGIS API: submit, decide, cancel, publish"
    worker = "AEGIS workers: claim runs, call the model, publish"
    admin  = "AEGIS admin job: set up the database. Used only when someone starts the job"
  }
  account_id   = "aegis-${each.key}"
  display_name = each.value
}
