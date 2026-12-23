# The same settings as aegis.distributed.pubsub.create_resources, which the tests use on the emulator.
locals {
  pubsub_agent = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_topic" "wakeups" {
  name = "aegis-run-wakeups"

  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  depends_on = [google_project_service.this]
}

resource "google_pubsub_topic" "dead_letter" {
  name = "aegis-run-wakeups-dlq"

  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  depends_on = [google_project_service.this]
}

resource "google_pubsub_subscription" "workers" {
  name                       = "aegis-workers"
  topic                      = google_pubsub_topic.wakeups.id
  ack_deadline_seconds       = 10
  message_retention_duration = "600s" # an old hint is worthless: the reaper announces a waiting run again

  expiration_policy {
    ttl = "" # never, or a quiet month would delete the subscription
  }
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = 5
  }
}

resource "google_pubsub_subscription" "dead_letter" {
  name                       = "aegis-run-wakeups-dlq"
  topic                      = google_pubsub_topic.dead_letter.id
  message_retention_duration = "604800s"

  expiration_policy {
    ttl = ""
  }
}

# Who may announce runs (S11) and who may listen.
resource "google_pubsub_topic_iam_member" "publisher" {
  for_each = toset(["api", "worker"])
  topic    = google_pubsub_topic.wakeups.id
  role     = "roles/pubsub.publisher"
  member   = google_service_account.this[each.key].member
}

resource "google_pubsub_subscription_iam_member" "worker" {
  subscription = google_pubsub_subscription.workers.id
  role         = "roles/pubsub.subscriber"
  member       = google_service_account.this["worker"].member
}

# Pub/Sub itself moves malformed messages to the dead-letter topic.
resource "google_pubsub_topic_iam_member" "dead_letter_agent" {
  topic  = google_pubsub_topic.dead_letter.id
  role   = "roles/pubsub.publisher"
  member = local.pubsub_agent
}

resource "google_pubsub_subscription_iam_member" "dead_letter_agent" {
  subscription = google_pubsub_subscription.workers.id
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_agent
}
