# GCP Project Configuration

variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region (used for resources like Composer, Dataproc, etc.)"
  type        = string
  default     = "us-central1"
}

variable "location" {
  description = "GCP location for BigQuery and GCS (e.g., US or EU)"
  type        = string
  default     = "US"
}


# GCS (Data Lake)
variable "bucket_name" {
  description = "Name of the GCS bucket for storing raw and processed data"
  type        = string
}

variable "raw_prefix" {
  description = "Prefix for raw data in GCS"
  type        = string
  default     = "raw/us_retail"
}

variable "curated_prefix" {
  description = "Prefix for curated (processed) data in GCS"
  type        = string
  default     = "processed/us_retail"
}

variable "logs_prefix" {
  description = "Prefix for logs stored in GCS"
  type        = string
  default     = "logs/us_retail"
}


# BigQuery (Data Warehouse)
variable "bq_dataset_id" {
  description = "BigQuery dataset ID"
  type        = string
  default     = "us_retail"
}

variable "raw_table_id" {
  description = "Name of the raw table loaded from Parquet"
  type        = string
  default     = "raw_orders"
}


# Labels (Optional but Recommended)
variable "labels" {
  description = "Common labels applied to GCP resources"
  type        = map(string)
  default = {
    project     = "us-retail-pipeline"
    environment = "dev"
    owner       = "data-engineering"
  }
}


# GCS Storage Configuration
variable "storage_class" {
  description = "Storage class for GCS bucket"
  type        = string
  default     = "STANDARD"
}

############################################
# Notes
# - These variables are populated via terraform.tfvars
# - Must align with your .env file:
#     project_id      → GCP_PROJECT_ID
#     bucket_name     → GCS_BUCKET
#     bq_dataset_id   → BQ_DATASET
#     raw_table_id    → RAW_TABLE_ID
