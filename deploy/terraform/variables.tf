variable "project_id" {
  description = "A Google Cloud project used only for AEGIS."
  type        = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "deploy_apps" {
  description = "Second step: the worker pool, API and admin job. They need the image and the secret values, which the first step makes room for."
  type        = bool
  default     = false
}

variable "image" {
  description = "Image by digest: REGION-docker.pkg.dev/PROJECT/aegis/aegis@sha256:..."
  type        = string
  default     = ""

  validation {
    condition     = var.image == "" || can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Name the image by digest (@sha256:...), so that what was tested is what runs."
  }
}

variable "worker_count" {
  description = "Worker instances. 0 stops all processing, and its cost."
  type        = number
  default     = 1

  validation {
    condition     = var.worker_count >= 0 && var.worker_count <= 2
    error_message = "0 to 2. A worker can use 16 database connections and the API 10; the default tier accepts about 50. Raise database_tier first."
  }
}

variable "model" {
  type    = string
  default = "gemini-3.5-flash-lite"
}

variable "min_request_interval" {
  description = "Seconds between model requests, across all workers (free tier: 15 a minute)."
  type        = number
  default     = 4
}

variable "users" {
  description = "Who may open the API, e.g. [\"user:ana@example.com\"]."
  type        = list(string)

  validation {
    condition     = alltrue([for u in var.users : can(regex("^(user|group):[^@]+@[^@]+$", u))])
    error_message = "Only user:EMAIL or group:EMAIL. Never allUsers or allAuthenticatedUsers."
  }
}

variable "approvers" {
  description = "Email addresses that may approve sensitive actions. Each must also be covered by users."
  type        = list(string)

  validation {
    condition     = length(var.approvers) > 0 && alltrue([for a in var.approvers : can(regex("^[^@,: ]+@[^@,: ]+$", a))])
    error_message = "Give at least one plain email address."
  }
}

variable "allow_self_approval" {
  description = "Let an approver approve a run they submitted. Only for a one-person staging project: it removes the second pair of eyes."
  type        = bool
  default     = false
}

variable "database_tier" {
  type    = string
  default = "db-g1-small"
}

variable "database_deletion_protection" {
  type    = bool
  default = true
}

variable "alert_email" {
  type = string
}

variable "anchor_retention_days" {
  description = "How long the exported audit anchors are kept."
  type        = number
  default     = 400
}

variable "lock_anchor_bucket" {
  description = "IRREVERSIBLE: afterwards nobody can shorten the retention or delete the anchors before they expire."
  type        = bool
  default     = false
}
