output "bucket_name" {
  description = "GCS data lake bucket name"
  value       = google_storage_bucket.data_lake.name
}

output "bucket_url" {
  description = "GCS bucket URI"
  value       = "gs://${google_storage_bucket.data_lake.name}"
}

output "raw_prefix" {
  description = "Raw data prefix used by the Airflow pipeline"
  value       = "gs://${google_storage_bucket.data_lake.name}/raw/us_retail/"
}

output "curated_prefix" {
  description = "Curated Parquet prefix used by the Airflow pipeline"
  value       = "gs://${google_storage_bucket.data_lake.name}/processed/us_retail/"
}

output "logs_prefix" {
  description = "Optional JSON log prefix"
  value       = "gs://${google_storage_bucket.data_lake.name}/logs/"
}

output "bigquery_dataset_id" {
  description = "BigQuery dataset ID"
  value       = google_bigquery_dataset.warehouse.dataset_id
}

output "bigquery_dataset_fqn" {
  description = "Fully qualified dataset reference"
  value       = "${var.project_id}.${google_bigquery_dataset.warehouse.dataset_id}"
}
