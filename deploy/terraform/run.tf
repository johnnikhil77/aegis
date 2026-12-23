locals {
  apps         = var.deploy_apps ? 1 : 0
  api_name     = "aegis-api"
  sql_instance = google_sql_database_instance.aegis.connection_name
  common_env = {
    AEGIS_CLOUD_PROJECT       = var.project_id # allows the real Pub/Sub, for this project only
    AEGIS_PUBSUB_TOPIC        = google_pubsub_topic.wakeups.id
    AEGIS_PUBSUB_SUBSCRIPTION = google_pubsub_subscription.workers.id
  }
}

# ---- workers -----------------------------------------------------------------------------
resource "google_cloud_run_v2_worker_pool" "workers" {
  count               = local.apps
  name                = "aegis-workers"
  location            = var.region
  deletion_protection = false # it holds no data

  scaling {
    manual_instance_count = var.worker_count
  }

  template {
    service_account = google_service_account.this["worker"].email

    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [local.sql_instance]
      }
    }

    containers {
      image = var.image
      # Cloud Run allows 10 seconds between SIGTERM and SIGKILL. deploy/local_check.py measures this.
      args = ["worker", "--drain-budget", "2", "--anchor-log", "--min-request-interval", tostring(var.min_request_interval)]

      resources {
        limits = { cpu = "1", memory = "1Gi" }
      }
      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }
      dynamic "env" {
        for_each = merge(local.common_env, { AEGIS_MODEL = var.model })
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = {
          AEGIS_DATABASE_URL      = "aegis-db-worker-url"
          AEGIS_DATABASE_READ_URL = "aegis-db-readonly-url"
          GOOGLE_API_KEY          = "aegis-gemini-api-key"
        }
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.this[env.value].secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.reader, google_project_iam_member.sql_client]
}

# ---- API, behind Identity-Aware Proxy ----------------------------------------------------
resource "google_cloud_run_v2_service" "api" {
  count               = local.apps
  name                = local.api_name
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL"
  iap_enabled         = true # and the API checks IAP's signature itself on every request
  deletion_protection = false

  template {
    service_account                  = google_service_account.this["api"].email
    timeout                          = "60s"
    max_instance_request_concurrency = 10 # one database connection each

    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }

    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [local.sql_instance]
      }
    }

    containers {
      image = var.image
      args  = ["serve-cloud"]

      ports {
        container_port = 8080
      }
      startup_probe {
        tcp_socket { # not HTTP: the API answers nobody without an identity, not even a probe
          port = 8080
        }
        period_seconds    = 5
        failure_threshold = 12
      }
      resources {
        limits   = { cpu = "1", memory = "1Gi" }
        cpu_idle = true
      }
      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }
      dynamic "env" {
        for_each = merge(local.common_env, {
          AEGIS_IAP_AUDIENCE  = "/projects/${data.google_project.this.number}/locations/${var.region}/services/${local.api_name}"
          AEGIS_APPROVERS     = join(",", var.approvers)
          AEGIS_SELF_APPROVAL = var.allow_self_approval ? "allow" : "refuse"
        })
        content {
          name  = env.key
          value = env.value
        }
      }
      env {
        name = "AEGIS_DATABASE_URL"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.this["aegis-db-api-url"].secret_id
            version = "latest"
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.reader, google_project_iam_member.sql_client]
}

# Only IAP may call the service; only the listed people may pass IAP.
resource "google_cloud_run_v2_service_iam_member" "iap" {
  count    = local.apps
  name     = google_cloud_run_v2_service.api[0].name
  location = var.region
  role     = "roles/run.invoker"
  member   = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-iap.iam.gserviceaccount.com"
}

resource "google_iap_web_cloud_run_service_iam_member" "user" {
  for_each               = var.deploy_apps ? toset(var.users) : toset([])
  project                = var.project_id
  location               = var.region
  cloud_run_service_name = google_cloud_run_v2_service.api[0].name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}

# ---- database set-up, started by hand ----------------------------------------------------
resource "google_cloud_run_v2_job" "admin" {
  count               = local.apps
  name                = "aegis-admin"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.this["admin"].email
      max_retries     = 0
      timeout         = "600s"

      volumes {
        name = "cloudsql"
        cloud_sql_instance {
          instances = [local.sql_instance]
        }
      }

      containers {
        image = var.image
        args = [
          "db", "init", "--roles", "--login", "api=AEGIS_API_DATABASE_URL", "--login", "worker=AEGIS_WORKER_DATABASE_URL",
          "--login", "readonly=AEGIS_READONLY_DATABASE_URL",
        ]
        resources {
          limits = { cpu = "1", memory = "1Gi" }
        }
        volume_mounts {
          name       = "cloudsql"
          mount_path = "/cloudsql"
        }
        dynamic "env" {
          for_each = {
            AEGIS_DATABASE_URL          = "aegis-db-owner-url"
            AEGIS_API_DATABASE_URL      = "aegis-db-api-url"
            AEGIS_WORKER_DATABASE_URL   = "aegis-db-worker-url"
            AEGIS_READONLY_DATABASE_URL = "aegis-db-readonly-url"
          }
          content {
            name = env.key
            value_source {
              secret_key_ref {
                secret  = google_secret_manager_secret.this[env.value].secret_id
                version = "latest"
              }
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.reader, google_project_iam_member.sql_client]
}
