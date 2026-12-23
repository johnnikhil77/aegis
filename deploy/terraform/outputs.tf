output "image_repository" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.aegis.repository_id}/aegis"
}

output "database_url_ending" {
  description = "The end of each database URL: postgresql://LOGIN:PASSWORD@ followed by this."
  value       = "/${google_sql_database.aegis.name}?host=/cloudsql/${google_sql_database_instance.aegis.connection_name}"
}

output "api_url" {
  value = one(google_cloud_run_v2_service.api[*].uri)
}
